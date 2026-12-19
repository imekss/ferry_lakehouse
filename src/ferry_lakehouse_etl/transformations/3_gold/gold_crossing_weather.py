"""
Gold crossing weather, one row per crossing on a route: its delay and the
weather of its route in the hour it departed.

Logic: ``ferry_lakehouse.transforms.weather.crossing_weather`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.weather import crossing_weather

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_crossing_weather"),
    comment=(
        "Per crossing on a WSF route: minutes over the usual time, and wind, gusts, wind direction "
        "and rain when it departed."
    ),
    cluster_by=["service_date"],
)
@dp.expect("has_weather", "gust_kn IS NOT NULL")  # warn only: a crossing outside the loaded weather range
def gold_crossing_weather():
    return crossing_weather(
        spark.read.table(tables.gold("gold_crossing_delays")),
        spark.read.table(tables.silver("silver_weather_hourly")),
    )
