"""
Silver: typed, valid, de-duplicated vessel positions inside the WSF area.

Every cast uses ``try_cast`` / ``try_to_timestamp``: with ANSI mode on (the
default in Spark 4 and Databricks serverless) a plain ``cast`` of one bad
string fails the whole job. Here a bad value becomes NULL and the row is
then dropped by the validity filters below.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import BoundingBox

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
