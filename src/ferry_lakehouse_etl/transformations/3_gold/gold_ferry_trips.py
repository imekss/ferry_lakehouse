"""
Gold ferry trips: one row per terminal-to-terminal crossing.

Logic: ``ferry_lakehouse.transforms.trips.sessionize_trips`` (gaps-and-islands
over each vessel's positions; unit tested in tests/unit/test_trips.py).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import config
from ferry_lakehouse.transforms.trips import sessionize_trips

config = config.override(
    catalog=spark.conf.get("catalog", ""),
    silver_schema=spark.conf.get("silver_schema", ""),
    gold_schema=spark.conf.get("gold_schema", ""),
)


@dp.materialized_view(
    name=config.catalog.gold("gold_ferry_trips"),
    comment="Terminal-to-terminal WSF crossings derived from AIS positions.",
    cluster_by=["trip_date"],
)
@dp.expect_or_fail("different_terminals", "from_terminal_id <> to_terminal_id")
@dp.expect_or_fail("positive_duration", "duration_minutes > 0")
def gold_ferry_trips():
    positions = spark.read.table(config.catalog.silver("silver_ais_positions"))
    terminals = spark.read.table(config.catalog.silver("silver_ports_wsf"))
    return sessionize_trips(
        positions,
        terminals,
        radius_m=config.geo.terminal_radius_m,
        max_trip_minutes=config.geo.max_trip_minutes,
    )
