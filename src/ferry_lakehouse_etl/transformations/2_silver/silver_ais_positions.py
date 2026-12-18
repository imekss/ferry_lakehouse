"""
Silver AIS positions: typed, valid, de-duplicated, inside the WSF area.

Logic: ``ferry_lakehouse.transforms.silver.clean_positions`` (unit tested).
The function already drops invalid rows; the expectations below are a second,
independent guard that records data-quality metrics in the pipeline UI and
stops the update if the cleaning logic ever regresses.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import GEO, INGEST, Tables
from ferry_lakehouse.transforms.silver import clean_positions

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_ais_positions"),
    comment="Typed, de-duplicated passenger-vessel AIS positions in Puget Sound.",
    cluster_by=["ais_date", "mmsi"],
)
@dp.expect_or_fail("valid_mmsi", "mmsi BETWEEN 100000000 AND 999999999")
@dp.expect_or_fail("has_timestamp", "base_date_time IS NOT NULL")
@dp.expect("plausible_speed", "sog IS NULL OR sog < 45")  # warn only: fastest WSF vessels do ~18-25 kn
def silver_ais_positions():
    bronze = spark.read.table(tables.bronze(INGEST.bronze_table))
    return clean_positions(bronze, GEO.area)
