"""
Gold ferry trips: one row per terminal-to-terminal crossing of a WSF ferry.

Logic: ``ferry_lakehouse.transforms.trips.ferry_trips`` (gaps-and-islands over
each vessel's positions, then route, distance, speed and service date; unit
tested in tests/unit/test_trips.py).
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import GEO, Tables
from ferry_lakehouse.transforms.trips import ferry_trips

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_ferry_trips"),
    comment="Terminal-to-terminal crossings of the WSF ferries, with route and Pacific service date.",
    cluster_by=["service_date"],
)
@dp.expect_or_fail("different_terminals", "from_terminal_id <> to_terminal_id")
@dp.expect_or_fail("positive_duration", "duration_minutes > 0")
@dp.expect_or_fail("plausible_speed", f"speed_knots <= {GEO.max_trip_knots}")
@dp.expect("on_a_route", "route IS NOT NULL")  # warn only: repositioning and maintenance moves have none
def gold_ferry_trips():
    return ferry_trips(
        spark.read.table(tables.silver("silver_wsf_positions")),
        spark.read.table(tables.silver("silver_wsf_terminals")),
        spark.read.table(tables.silver("silver_wsf_routes")),
        radius_m=GEO.terminal_radius_m,
        max_trip_minutes=GEO.max_trip_minutes,
        max_trip_knots=GEO.max_trip_knots,
    )
