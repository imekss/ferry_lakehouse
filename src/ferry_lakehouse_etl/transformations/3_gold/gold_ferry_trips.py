"""
Gold ferry trips: one row per terminal-to-terminal crossing.

Logic: ``ferry_lakehouse.transforms.trips.sessionize_trips`` (gaps-and-islands
over each vessel's positions; unit tested in tests/unit/test_trips.py).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import GEO, Tables
from ferry_lakehouse.transforms.trips import sessionize_trips

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_ferry_trips"),
    comment="Terminal-to-terminal WSF crossings derived from AIS positions.",
    cluster_by=["trip_date"],
)
@dp.expect_or_fail("different_terminals", "from_terminal_id <> to_terminal_id")
@dp.expect_or_fail("positive_duration", "duration_minutes > 0")
def gold_ferry_trips():
    positions = spark.read.table(tables.silver("silver_wsf_positions"))
    terminals = spark.read.table(tables.silver("silver_wsf_terminals"))
    return sessionize_trips(
        positions,
        terminals,
        radius_m=GEO.terminal_radius_m,
        max_trip_minutes=GEO.max_trip_minutes,
    )
