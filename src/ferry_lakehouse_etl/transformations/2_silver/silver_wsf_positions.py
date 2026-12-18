"""
Silver WSF positions: typed, valid, de-duplicated positions of the 21 ferries.

Logic: ``ferry_lakehouse.transforms.silver.wsf_positions`` (unit tested). It
keeps the vessels in ``silver_wsf_vessels`` and drops lone positions far off a
ferry's track. The expectations below are a second, independent guard that
records data-quality metrics in the pipeline UI and stops the update if the
cleaning logic ever regresses.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import GEO, INGEST, Tables
from ferry_lakehouse.transforms.silver import wsf_positions

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_wsf_positions"),
    comment="Typed, de-duplicated AIS positions of the Washington State Ferries fleet, without lone spikes.",
    cluster_by=["ais_date", "mmsi"],
)
@dp.expect_or_fail("valid_mmsi", "mmsi BETWEEN 100000000 AND 999999999")
@dp.expect_or_fail("has_timestamp", "base_date_time IS NOT NULL")
@dp.expect_or_fail("named_vessel", "vessel_name IS NOT NULL")
@dp.expect("plausible_speed", "sog IS NULL OR sog < 45")  # warn only: fastest WSF vessels do ~18-25 kn
def silver_wsf_positions():
    bronze = spark.read.table(tables.bronze(INGEST.bronze_table))
    vessels = spark.read.table(tables.silver("silver_wsf_vessels"))
    return wsf_positions(bronze, vessels, GEO.area, GEO.max_speed_knots)
