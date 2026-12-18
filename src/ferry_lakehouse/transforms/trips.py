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

``ferry_trips`` then adds what a reader of the trips needs: the route, the
straight-line distance and speed, and drops trips too fast to be real.

Dates are WSF **service dates**: the Pacific date of departure, with the day
starting at 3 a.m. A sailing at 1 a.m. belongs to the evening before, as in
WSF's timetables. In 2025, 2 a.m. was the quietest hour: 143 departures of
150,000.

Everything is partitioned by ``mmsi``, so the window work shuffles once and
each vessel is processed independently — there are only a few dozen ferries,
so partitions are small and evenly sized.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from ferry_lakehouse.transforms.geo import METRES_PER_NAUTICAL_MILE, haversine_m

SERVICE_TIME_ZONE = "America/Los_Angeles"
SERVICE_DAY_START_HOUR = 3

TRIP_COLUMNS = [
    "mmsi",
    "vessel_name",
    "route",
    "from_terminal_id",
    "from_terminal_name",
    "to_terminal_id",
    "to_terminal_name",
    "departed_at",
    "arrived_at",
    "duration_minutes",
    "distance_km",
    "speed_knots",
    "service_date",
]

_AT_SEA = -1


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
    duration_minutes, service_date.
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
        .withColumn("service_date", service_date("departed_at"))
    )


def pacific_time(column: str) -> Column:
    """
    The Pacific wall-clock time (TIMESTAMP_NTZ) of the timestamp ``column``.

    ``convert_timezone`` gives it whatever the Spark session time zone is, so
    results do not depend on cluster settings.
    """
    return F.expr(f"convert_timezone('{SERVICE_TIME_ZONE}', `{column}`)")


def service_date(column: str) -> Column:
    """The WSF service date of the timestamp ``column``: Pacific date, the day starting at 3 a.m."""
    return F.to_date(pacific_time(column) - F.expr(f"INTERVAL {SERVICE_DAY_START_HOUR} HOURS"))


def ferry_trips(
    positions: DataFrame,
    terminals: DataFrame,
    routes: DataFrame,
    radius_m: float,
    max_trip_minutes: int,
    max_trip_knots: float,
) -> DataFrame:
    """
    Trips with their route, straight-line distance and speed; trips faster than
    ``max_trip_knots`` are dropped.

    ``routes`` holds one row per leg: route, terminal_a_id, terminal_b_id, in
    either direction. A trip that is no leg of any route has a NULL route: a
    vessel moving between routes or going to maintenance.
    """
    trips = sessionize_trips(positions, terminals, radius_m, max_trip_minutes)

    def end(prefix: str) -> DataFrame:
        return terminals.select(
            F.col("terminal_id").alias(f"{prefix}_terminal_id"),
            F.col("latitude").alias(f"_{prefix}_lat"),
            F.col("longitude").alias(f"_{prefix}_lon"),
        )

    legs = routes.select(
        F.least("terminal_a_id", "terminal_b_id").alias("_leg_low"),
        F.greatest("terminal_a_id", "terminal_b_id").alias("_leg_high"),
        F.col("route"),
    )
    on_leg = (F.least("from_terminal_id", "to_terminal_id") == F.col("_leg_low")) & (
        F.greatest("from_terminal_id", "to_terminal_id") == F.col("_leg_high")
    )

    metres = haversine_m(F.col("_from_lat"), F.col("_from_lon"), F.col("_to_lat"), F.col("_to_lon"))
    hours = (F.unix_timestamp("arrived_at") - F.unix_timestamp("departed_at")) / 3600.0
    knots = metres / METRES_PER_NAUTICAL_MILE / hours

    return (
        trips.join(F.broadcast(end("from")), "from_terminal_id")
        .join(F.broadcast(end("to")), "to_terminal_id")
        .withColumn("_knots", knots)
        .where(F.col("_knots") <= max_trip_knots)
        .join(F.broadcast(legs), on_leg, "left")
        .withColumn("distance_km", F.round(metres / 1000, 2))
        .withColumn("speed_knots", F.round("_knots", 1))
        .select(TRIP_COLUMNS)
    )
