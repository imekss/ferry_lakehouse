"""
Gold: turn a stream of vessel positions into terminal-to-terminal ferry trips.

The method is "gaps and islands":

1. Tag each position with the terminal it is at (nearest terminal within
   ``radius_m``), or NULL when the vessel is at sea.
2. Per vessel, ordered by time, start a new *island* whenever that state
   changes. A run of positions at one terminal is a **visit**.
3. Consecutive visits to different terminals form a **trip**: it departs at
   the last position of one visit and arrives at the first position of the next.

Gaps longer than ``max_trip_minutes`` are dropped: those are coverage gaps or
a vessel out of service overnight, not crossings.

Everything is partitioned by ``mmsi``, so the window work shuffles once and
each vessel is processed independently — there are only a few dozen ferries,
so partitions are small and evenly sized.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

EARTH_RADIUS_M = 6_371_008.8  # mean Earth radius
_AT_SEA = -1


def haversine_m(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    """Great-circle distance in metres between two lat/lon points (degrees)."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return F.lit(2 * EARTH_RADIUS_M) * F.asin(F.sqrt(a))


def tag_terminal(positions: DataFrame, terminals: DataFrame, radius_m: float) -> DataFrame:
    """
    Add ``terminal_id`` / ``terminal_name``: the nearest terminal within ``radius_m``, else NULL.

    Terminals are a tiny dimension (~20 rows), so they are broadcast and the
    non-equi distance join never shuffles the positions.
    """
    t = terminals.select(
        F.col("terminal_id"),
        F.col("terminal_name"),
        F.col("latitude").alias("_t_lat"),
        F.col("longitude").alias("_t_lon"),
    )
    distance = haversine_m(F.col("latitude"), F.col("longitude"), F.col("_t_lat"), F.col("_t_lon"))

    joined = positions.join(F.broadcast(t), distance <= radius_m, "left").withColumn("_distance_m", distance)

    # A position near two terminals keeps only the nearest one.
    nearest = Window.partitionBy("mmsi", "base_date_time").orderBy(F.col("_distance_m").asc_nulls_last())
    return (
        joined.withColumn("_rn", F.row_number().over(nearest))
        .where(F.col("_rn") == 1)
        .drop("_rn", "_t_lat", "_t_lon", "_distance_m")
    )


def terminal_visits(tagged: DataFrame) -> DataFrame:
    """Collapse consecutive at-terminal positions of each vessel into one row per visit."""
    by_time = Window.partitionBy("mmsi").orderBy("base_date_time")
    state = F.coalesce(F.col("terminal_id"), F.lit(_AT_SEA))
    changed = F.coalesce((state != F.lag(state).over(by_time)).cast("int"), F.lit(1))

    islands = tagged.withColumn("_changed", changed).withColumn(
        "_island", F.sum("_changed").over(by_time.rowsBetween(Window.unboundedPreceding, Window.currentRow))
    )
    return (
        islands.where(F.col("terminal_id").isNotNull())
        .groupBy("mmsi", "_island", "terminal_id", "terminal_name")
        .agg(
            F.min("base_date_time").alias("arrived_at"),
            F.max("base_date_time").alias("departed_at"),
            F.max("vessel_name").alias("vessel_name"),
        )
        .drop("_island")
    )


def sessionize_trips(
    positions: DataFrame,
    terminals: DataFrame,
    radius_m: float,
    max_trip_minutes: int,
) -> DataFrame:
    """
    Silver positions + terminals -> one row per terminal-to-terminal crossing.

    Output columns: mmsi, vessel_name, from_terminal_id, from_terminal_name,
    to_terminal_id, to_terminal_name, departed_at, arrived_at,
    duration_minutes, trip_date.
    """
    visits = terminal_visits(tag_terminal(positions, terminals, radius_m))

    next_visit = Window.partitionBy("mmsi").orderBy("arrived_at")
    trips = visits.select(
        F.col("mmsi"),
        F.col("vessel_name"),
        F.col("terminal_id").alias("from_terminal_id"),
        F.col("terminal_name").alias("from_terminal_name"),
        F.lead("terminal_id").over(next_visit).alias("to_terminal_id"),
        F.lead("terminal_name").over(next_visit).alias("to_terminal_name"),
        F.col("departed_at"),
        F.lead("arrived_at").over(next_visit).alias("arrived_at"),
    )

    duration_minutes = (F.unix_timestamp("arrived_at") - F.unix_timestamp("departed_at")) / 60.0
    return (
        trips.where(F.col("to_terminal_id").isNotNull() & (F.col("from_terminal_id") != F.col("to_terminal_id")))
        .withColumn("duration_minutes", F.round(duration_minutes, 1))
        .where((F.col("duration_minutes") > 0) & (F.col("duration_minutes") <= max_trip_minutes))
        .withColumn("trip_date", F.to_date("departed_at"))
    )
