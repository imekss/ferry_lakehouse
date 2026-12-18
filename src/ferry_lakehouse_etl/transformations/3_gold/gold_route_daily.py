"""
Gold route daily, one row per WSF route and complete service day.

Logic: ``ferry_lakehouse.transforms.marts.route_daily`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.marts import route_daily

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_route_daily"),
    comment="Per WSF route and service day: trips, vessels, crossing times, first and last departure (Pacific).",
    cluster_by=["service_date"],
    # The *_pacific columns are TIMESTAMP_NTZ: Pacific wall-clock times, not instants.
    table_properties={"delta.feature.timestampNtz": "supported"},
)
@dp.expect_or_fail("has_trips", "trips > 0")
def gold_route_daily():
    return route_daily(
        spark.read.table(tables.gold("gold_ferry_trips")),
        spark.read.table(tables.gold("gold_data_quality_daily")),
    )
