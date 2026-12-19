"""
Gold tables a dashboard reads: per route and day, per vessel and day, data
quality, and crossing delays.

``route_daily`` and ``vessel_daily`` are by WSF service date and keep
**complete service days only**. A service day runs from 3 a.m. Pacific to
3 a.m. the next day, which falls in two UTC days, and bronze is loaded by UTC
day. Service date d is complete when UTC days d and d + 1 are both loaded.
Otherwise the first and last loaded days, or a day missing from bronze, would
give half days that look like a drop in traffic.

``crossing_delays`` compares each crossing with the usual time of its leg.

``data_quality_daily`` is by UTC day (``ais_date``), the unit bronze is
loaded in, and reads bronze itself.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ferry_lakehouse.transforms.trips import pacific_time, service_date

# A crossing this many minutes over the usual time of its leg counts as slow.
# Outside the San Juan Islands, 9 in 10 crossings are within 5 minutes of the
# usual time on 14 of the 16 legs (2025); among the islands, on half the legs.
SLOW_CROSSING_MINUTES = 5.0


def complete_service_days(loaded_days: DataFrame) -> DataFrame:
    """Service dates d with UTC days d and d + 1 both in ``loaded_days`` (column ``ais_date``)."""
    days = loaded_days.select(F.col("ais_date").alias("service_date")).distinct()
    day_before_a_loaded_day = loaded_days.select(F.date_sub("ais_date", 1).alias("service_date")).distinct()
    return days.join(day_before_a_loaded_day, "service_date")


def route_daily(trips: DataFrame, loaded_days: DataFrame) -> DataFrame:
    """
    One row per route and complete service day: trips, vessels, crossing
    times, and the first and last departure in Pacific time.

    Trips with no route (vessels moving between routes) are left out.
    """
    return (
        trips.where(F.col("route").isNotNull())
        .join(complete_service_days(loaded_days), "service_date")
        .groupBy("service_date", "route")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("mmsi").alias("vessels"),
            F.round(F.avg("duration_minutes"), 1).alias("avg_duration_minutes"),
            F.round(F.expr("percentile(duration_minutes, 0.9)"), 1).alias("p90_duration_minutes"),
            F.min(pacific_time("departed_at")).alias("first_departure_pacific"),
            F.max(pacific_time("departed_at")).alias("last_departure_pacific"),
        )
    )


def crossing_delays(trips: DataFrame, loaded_days: DataFrame, slow_after_minutes: float) -> DataFrame:
    """
    One row per crossing on a route, on a complete service day, with how much
    longer it took than usual.

    The usual time is the median crossing time of the leg, one direction
    between two terminals, over every routed crossing in ``trips``. The
    timetable is not in the data, so this measures time lost at sea (weather,
    traffic, waiting to dock), not a late departure.
    """
    leg = ["from_terminal_id", "to_terminal_id"]
    routed = trips.where(F.col("route").isNotNull())
    usual = routed.groupBy(*leg).agg(F.expr("percentile(duration_minutes, 0.5)").alias("usual_minutes"))
    over = F.round(F.col("duration_minutes") - F.col("usual_minutes"), 1)
    return (
        routed.join(F.broadcast(usual), leg)
        .join(complete_service_days(loaded_days), "service_date")
        .select(
            "service_date",
            "route",
            "from_terminal_name",
            "to_terminal_name",
            "mmsi",
            "vessel_name",
            "departed_at",
            F.hour(pacific_time("departed_at")).alias("departure_hour_pacific"),
            "duration_minutes",
            F.round("usual_minutes", 1).alias("usual_minutes"),
            over.alias("minutes_over_usual"),
            (over >= slow_after_minutes).alias("is_slow"),
        )
    )


def vessel_daily(positions: DataFrame, trips: DataFrame, loaded_days: DataFrame) -> DataFrame:
    """
    One row per vessel and complete service day on which it reported a
    position: how much it reported and how much it sailed.

    A vessel that reports but makes no trip (at a maintenance yard, laid up,
    or the spare boat) has ``trips = 0``.
    """
    reported = (
        positions.withColumn("service_date", service_date("base_date_time"))
        .groupBy("service_date", "mmsi", "vessel_name", "vessel_class")
        .agg(F.count("*").alias("positions"))
    )
    sailed = trips.groupBy("service_date", "mmsi").agg(
        F.count("*").alias("trips"),
        F.expr("mode(route)").alias("main_route"),
        F.round(F.sum("duration_minutes"), 1).alias("sailing_minutes"),
        F.round(F.sum("distance_km"), 1).alias("distance_km"),
        F.min(pacific_time("departed_at")).alias("first_departure_pacific"),
        F.max(pacific_time("departed_at")).alias("last_departure_pacific"),
    )
    return (
        reported.join(sailed, ["service_date", "mmsi"], "left")
        .join(complete_service_days(loaded_days), "service_date")
        .fillna(0, subset=["trips", "sailing_minutes", "distance_km"])
    )


def data_quality_daily(bronze: DataFrame, vessels: DataFrame, positions: DataFrame) -> DataFrame:
    """
    One row per loaded UTC day: how many bronze rows there were, how many
    were from the WSF fleet, and how many of those silver kept.

    Fleet rows not kept are duplicates, unparseable rows, positions outside
    the area, and spikes.
    """
    fleet = vessels.select("mmsi", F.lit(1).alias("_fleet"))
    loaded = (
        bronze.select("ais_date", F.expr("try_cast(mmsi AS BIGINT)").alias("mmsi"))
        .join(F.broadcast(fleet), "mmsi", "left")
        .groupBy("ais_date")
        .agg(F.count("*").alias("bronze_rows"), F.count("_fleet").alias("fleet_bronze_rows"))
    )
    kept = positions.groupBy("ais_date").agg(
        F.count("*").alias("wsf_positions"),
        F.countDistinct("mmsi").alias("vessels_reporting"),
    )
    return (
        loaded.join(kept, "ais_date", "left")
        .fillna(0, subset=["wsf_positions", "vessels_reporting"])
        .withColumn(
            "fleet_rows_kept_pct",
            F.round(F.col("wsf_positions") * 100.0 / F.nullif(F.col("fleet_bronze_rows"), F.lit(0)), 2),
        )
    )
