"""
Silver weather, one row per WSF route and hour (UTC): wind, gusts, wind
direction and rain at the middle of the route.

Logic: ``ferry_lakehouse.transforms.weather.weather_hourly`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.weather import weather_hourly

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_weather_hourly"),
    comment="Per WSF route and UTC hour: wind and gusts (knots), wind direction, rain (mm). Open-Meteo, CC BY 4.0.",
    cluster_by=["hour_utc"],
)
@dp.expect_or_fail("has_route_and_hour", "route IS NOT NULL AND hour_utc IS NOT NULL")
@dp.expect("has_wind", "wind_kn IS NOT NULL AND gust_kn IS NOT NULL")  # warn only: the archive can have gaps
def silver_weather_hourly():
    return weather_hourly(spark.read.table(tables.bronze("bronze_weather_hourly")))
