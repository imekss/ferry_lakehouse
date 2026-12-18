"""
Weather: hourly values per route in silver, and in gold the weather of each
crossing and of each route day.

The weather of a route is read at the middle of its terminals
(``reference.route_weather_points``), hour by hour, in UTC. A crossing gets
the hour it departed in. A route day gets the hours of its service day,
3 a.m. to 3 a.m. Pacific.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ferry_lakehouse.transforms.trips import service_date


def weather_hourly(bronze: DataFrame) -> DataFrame:
    """
    One row per route and hour (UTC), typed and named with units. When an
    hour was loaded twice, the latest load wins.

    weather_code is left out: the archive's reanalysis never reports fog, so
    it would suggest a fog measure that does not exist.
    """
    latest = Window.partitionBy("route", "hour_utc").orderBy(F.col("_ingested_at").desc())
    return (
        bronze.withColumn("hour_utc", F.to_timestamp("time_utc"))
        .withColumn("_n", F.row_number().over(latest))
        .where(F.col("_n") == 1)
        .select(
            "route",
            "hour_utc",
            F.col("wind_speed_10m").alias("wind_kn"),
            F.col("wind_gusts_10m").alias("gust_kn"),
            F.col("wind_direction_10m").alias("wind_direction_deg"),
            F.col("precipitation").alias("precipitation_mm"),
        )
    )


def crossing_weather(delays: DataFrame, weather: DataFrame) -> DataFrame:
    """Each crossing with the weather of its route in the hour it departed. No weather: NULLs."""
    hourly = weather.select("route", "hour_utc", "wind_kn", "gust_kn", "precipitation_mm")
    return delays.withColumn("hour_utc", F.date_trunc("HOUR", "departed_at")).join(
        hourly, ["route", "hour_utc"], "left"
    )


def route_weather_daily(route_daily: DataFrame, weather: DataFrame) -> DataFrame:
    """
    One row per route and complete service day: sailings, the usual number
    of sailings for that route on that weekday in that quarter (the median),
    and the day's weather: strongest gust, average wind, total rain.

    Schedules change by season and weekday, so a day is compared with days
    like it. A day well under its usual count lost sailings.
    """
    daily_weather = (
        weather.withColumn("service_date", service_date("hour_utc"))
        .groupBy("route", "service_date")
        .agg(
            F.max("gust_kn").alias("max_gust_kn"),
            F.round(F.avg("wind_kn"), 1).alias("avg_wind_kn"),
            F.round(F.sum("precipitation_mm"), 1).alias("precipitation_mm"),
        )
    )
    alike = Window.partitionBy("route", F.dayofweek("service_date"), F.quarter("service_date"))
    return (
        route_daily.select("route", "service_date", "trips")
        .withColumn("usual_trips", F.expr("percentile(trips, 0.5)").over(alike))
        .withColumn("pct_of_usual", F.round(F.col("trips") * 100.0 / F.col("usual_trips"), 1))
        .join(daily_weather, ["route", "service_date"], "left")
    )
