"""
Gold route weather daily, one row per WSF route and complete service day:
sailings against the usual number, and the day's weather.

Logic: ``ferry_lakehouse.transforms.weather.route_weather_daily`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.weather import route_weather_daily

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_route_weather_daily"),
    comment=(
        "Per WSF route and service day: sailings, usual sailings for that weekday and quarter, "
        "strongest gust, wind, rain."
    ),
    cluster_by=["service_date"],
)
@dp.expect("runs_usually", "usual_trips > 0")  # warn only: a route that does not run on some weekdays
@dp.expect("has_weather", "max_gust_kn IS NOT NULL")  # warn only: a day outside the loaded weather range
def gold_route_weather_daily():
    return route_weather_daily(
        spark.read.table(tables.gold("gold_route_daily")),
        spark.read.table(tables.silver("silver_weather_hourly")),
    )
