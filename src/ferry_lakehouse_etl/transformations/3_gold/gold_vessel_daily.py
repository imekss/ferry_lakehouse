"""
Gold vessel daily, one row per WSF ferry and complete service day on which it
reported a position.

Logic: ``ferry_lakehouse.transforms.marts.vessel_daily`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.marts import vessel_daily

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_vessel_daily"),
    comment="Per WSF ferry and service day: positions reported, trips, main route, minutes sailing, distance.",
    cluster_by=["service_date"],
    # The *_pacific columns are TIMESTAMP_NTZ: Pacific wall-clock times, not instants.
    table_properties={"delta.feature.timestampNtz": "supported"},
)
@dp.expect_or_fail("one_row_per_vessel_and_day", "mmsi IS NOT NULL AND service_date IS NOT NULL")
def gold_vessel_daily():
    return vessel_daily(
        spark.read.table(tables.silver("silver_wsf_positions")),
        spark.read.table(tables.gold("gold_ferry_trips")),
        spark.read.table(tables.gold("gold_data_quality_daily")),
    )
