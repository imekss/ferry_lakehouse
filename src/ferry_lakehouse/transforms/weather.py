"""
Weather: hourly values per route in silver, and in gold the weather of each
crossing and of each route day.

The weather of a route is read at the middle of its terminals
(``reference.route_weather_points``), hour by hour, in UTC. A crossing gets
the hour it departed in. A route day gets the hours of its service day,
3 a.m. to 3 a.m. Pacific.

The archive labels an hour by its end: rain at 15:00 is the rain of 14:00 to
15:00, and so is the strongest gust. So the hour a crossing departed in,
14:00 to 15:00, is the row labelled 15:00 (whose wind speed is the reading at
15:00, the end of that hour).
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
    hourly = weather.select(
        "route", F.col("hour_utc").alias("_hour_end"), "wind_kn", "gust_kn", "wind_direction_deg", "precipitation_mm"
    )
    return (
        delays.withColumn("_hour_end", F.date_trunc("HOUR", "departed_at") + F.expr("INTERVAL 1 HOUR"))
        .join(hourly, ["route", "_hour_end"], "left")
        .drop("_hour_end")
    )


def route_weather_daily(route_daily: DataFrame, weather: DataFrame) -> DataFrame:
    """
    One row per route and complete service day, days without a sailing
    included: sailings, the usual number of sailings for that route on that
    weekday in that quarter of that year (the median), and the day's weather:
    strongest gust, average wind, total rain.

    Schedules change by season and weekday, so a day is compared with days
    like it. A day well under its usual count lost sailings; a day with none
    is the clearest case, so every route gets every service day that any
    route has, with 0 sailings where it ran none.
    """
    hour_covered = F.col("hour_utc") - F.expr("INTERVAL 1 HOUR")  # the start of the hour a row covers
    daily_weather = (
        weather.withColumn("_covered", hour_covered)
        .withColumn("service_date", service_date("_covered"))
        .groupBy("route", "service_date")
        .agg(
            F.max("gust_kn").alias("max_gust_kn"),
            F.round(F.avg("wind_kn"), 1).alias("avg_wind_kn"),
            F.round(F.sum("precipitation_mm"), 1).alias("precipitation_mm"),
        )
    )
    days = route_daily.select("service_date").distinct()
    routes = route_daily.select("route").distinct()
    trips = route_daily.select("route", "service_date", "trips")
    alike = Window.partitionBy("route", F.year("service_date"), F.quarter("service_date"), F.dayofweek("service_date"))
    return (
        routes.crossJoin(days)
        .join(trips, ["route", "service_date"], "left")
        .withColumn("trips", F.coalesce("trips", F.lit(0)).cast("bigint"))
        .withColumn("usual_trips", F.expr("percentile(trips, 0.5)").over(alike))
        .withColumn(
            "pct_of_usual",
            F.when(F.col("usual_trips") > 0, F.round(F.col("trips") * 100.0 / F.col("usual_trips"), 1)),
        )
        .join(daily_weather, ["route", "service_date"], "left")
    )
