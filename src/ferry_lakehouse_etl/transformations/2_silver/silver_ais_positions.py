"""
Silver AIS positions: typed, valid, de-duplicated, inside the WSF area.

Logic: ``ferry_lakehouse.transforms.silver.clean_positions`` (unit tested).
The function already drops invalid rows; the expectations below are a second,
independent guard that records data-quality metrics in the pipeline UI and
stops the update if the cleaning logic ever regresses.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import config
from ferry_lakehouse.transforms.silver import clean_positions

config = config.override(
    catalog=spark.conf.get("catalog", ""),
    bronze_schema=spark.conf.get("bronze_schema", ""),
    silver_schema=spark.conf.get("silver_schema", ""),
)


@dp.materialized_view(
    name=config.catalog.silver("silver_ais_positions"),
    comment="Typed, de-duplicated passenger-vessel AIS positions in Puget Sound.",
    cluster_by=["ais_date", "mmsi"],
)
@dp.expect_or_fail("valid_mmsi", "mmsi BETWEEN 100000000 AND 999999999")
@dp.expect_or_fail("has_timestamp", "base_date_time IS NOT NULL")
@dp.expect("plausible_speed", "sog IS NULL OR sog < 45")  # warn only: fastest WSF vessels do ~18-25 kn
def silver_ais_positions():
    bronze = spark.read.table(config.catalog.bronze(config.ingest.bronze_table))
    return clean_positions(bronze, config.geo.area)
