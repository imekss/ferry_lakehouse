"""
Gold crossing delays, one row per crossing on a route: how much longer it
took than the usual time of its leg.

Logic: ``ferry_lakehouse.transforms.marts.crossing_delays`` (unit tested).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.transforms.marts import SLOW_CROSSING_MINUTES, crossing_delays

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_crossing_delays"),
    comment="Per crossing on a WSF route: crossing time, usual time of its leg, minutes over it, slow or not.",
    cluster_by=["service_date"],
)
@dp.expect_or_fail("has_usual_time", "usual_minutes > 0")
def gold_crossing_delays():
    return crossing_delays(
        spark.read.table(tables.gold("gold_ferry_trips")),
        spark.read.table(tables.gold("gold_data_quality_daily")),
        SLOW_CROSSING_MINUTES,
    )
