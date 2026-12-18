"""
Silver: typed, valid, de-duplicated positions of the WSF ferries.

``clean_positions`` types and validates any vessel's positions;
``wsf_positions`` then keeps the WSF fleet only and drops lone positions that
are impossibly far from both their neighbours.

Every cast uses ``try_cast`` / ``try_to_timestamp``: with ANSI mode on (the
default in Spark 4 and Databricks serverless) a plain ``cast`` of one bad
string fails the whole job. Here a bad value becomes NULL and the row is
then dropped by the validity filters below.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import BoundingBox
from ferry_lakehouse.transforms.geo import METRES_PER_NAUTICAL_MILE, haversine_m

# AIS "not available" sentinels (ITU-R M.1371).
HEADING_NOT_AVAILABLE = 511.0
COG_NOT_AVAILABLE = 360.0  # valid range is [0, 360)
SOG_NOT_AVAILABLE = 102.3  # knots

MMSI_MIN = 100_000_000  # MMSIs are exactly 9 digits
MMSI_MAX = 999_999_999


def _try_cast(column: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(`{column}` AS {sql_type})")


def _null_if(col: Column, condition: Column) -> Column:
    return F.when(condition, F.lit(None)).otherwise(col)


def type_positions(df: DataFrame) -> DataFrame:
    """Cast bronze strings to proper types and turn AIS sentinels into NULL."""
    sog = _try_cast("sog", "DOUBLE")
    cog = _try_cast("cog", "DOUBLE")
    heading = _try_cast("heading", "DOUBLE")
    vessel_name = F.trim(F.col("vessel_name"))

    return df.select(
        _try_cast("mmsi", "BIGINT").alias("mmsi"),
        # NOAA times are UTC but carry no zone. Without one, Spark reads them in
        # the session time zone, so mark them as UTC ('Z') before parsing.
        F.expr("try_to_timestamp(base_date_time || 'Z')").alias("base_date_time"),
        _try_cast("latitude", "DOUBLE").alias("latitude"),
        _try_cast("longitude", "DOUBLE").alias("longitude"),
        _null_if(sog, sog >= SOG_NOT_AVAILABLE).alias("sog"),
        _null_if(cog, cog >= COG_NOT_AVAILABLE).alias("cog"),
        _null_if(heading, heading == HEADING_NOT_AVAILABLE).alias("heading"),
        _null_if(vessel_name, vessel_name == "").alias("vessel_name"),
        F.col("imo"),
        F.col("call_sign"),
        _try_cast("vessel_type", "INT").alias("vessel_type"),
        _try_cast("length", "DOUBLE").alias("length"),
        _try_cast("width", "DOUBLE").alias("width"),
        _try_cast("draft", "DOUBLE").alias("draft"),
        F.col("ais_date"),
    )


def in_area(area: BoundingBox) -> Column:
    """True when (latitude, longitude) falls inside ``area``. Also rejects NOAA's 91/181 'unknown' sentinels."""
    return F.col("latitude").between(area.min_lat, area.max_lat) & F.col("longitude").between(
        area.min_lon, area.max_lon
    )


def clean_positions(bronze: DataFrame, area: BoundingBox) -> DataFrame:
    """
    Bronze AIS rows -> silver positions.

    Drops rows with an invalid MMSI, unparseable timestamp, or a position
    outside ``area``; keeps one row per (mmsi, base_date_time).
    """
    typed = type_positions(bronze)
    valid = typed.where(F.col("mmsi").between(MMSI_MIN, MMSI_MAX) & F.col("base_date_time").isNotNull() & in_area(area))
    return valid.dropDuplicates(["mmsi", "base_date_time"])


def keep_fleet(positions: DataFrame, vessels: DataFrame) -> DataFrame:
    """
    Keep the positions of the vessels in ``vessels`` (mmsi, vessel_name, vessel_class).

    The name comes from the fleet list, not from AIS, where crews type it by
    hand and it can be blank or spelled differently from one day to the next.
    """
    fleet = vessels.select("mmsi", "vessel_name", "vessel_class")
    return positions.drop("vessel_name").join(F.broadcast(fleet), "mmsi")


def drop_position_spikes(positions: DataFrame, max_knots: float) -> DataFrame:
    """
    Drop each position reached from the previous one, and left for the next
    one, faster than ``max_knots``: a lone report far off the vessel's track.

    A real move away is not a spike: the vessel stays at the new place, so the
    position after it is close. The first and last positions of a vessel have
    one neighbour only and are kept. Needs one row per (mmsi, base_date_time).
    """
    by_time = Window.partitionBy("mmsi").orderBy("base_date_time")
    seconds = F.unix_timestamp("base_date_time").cast("double")

    def knots_from(neighbour) -> Column:
        metres = haversine_m(
            F.col("latitude"), F.col("longitude"), neighbour(F.col("latitude")), neighbour(F.col("longitude"))
        )
        elapsed = F.abs(seconds - neighbour(seconds))
        return metres / METRES_PER_NAUTICAL_MILE / (elapsed / 3600.0)

    def lag(c: Column) -> Column:
        return F.lag(c).over(by_time)

    def lead(c: Column) -> Column:
        return F.lead(c).over(by_time)

    spike = (knots_from(lag) > max_knots) & (knots_from(lead) > max_knots)
    return positions.withColumn("_spike", F.coalesce(spike, F.lit(False))).where(~F.col("_spike")).drop("_spike")


def wsf_positions(bronze: DataFrame, vessels: DataFrame, area: BoundingBox, max_knots: float) -> DataFrame:
    """Bronze AIS rows -> clean positions of the vessels in ``vessels``, without lone spikes."""
    return drop_position_spikes(keep_fleet(clean_positions(bronze, area), vessels), max_knots)
