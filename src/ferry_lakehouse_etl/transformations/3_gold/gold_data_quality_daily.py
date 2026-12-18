"""
Gold data quality, one row per UTC day loaded in bronze.

Logic: ``ferry_lakehouse.transforms.marts.data_quality_daily`` (unit tested).
The route and vessel tables read the loaded days from here.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import INGEST, Tables
from ferry_lakehouse.transforms.marts import data_quality_daily

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.gold("gold_data_quality_daily"),
    comment="Per UTC day loaded in bronze: bronze rows, WSF fleet rows, and how many silver kept.",
)
@dp.expect("every_ferry_reports", "vessels_reporting >= 15")  # warn only: a coverage hole, not a bug
def gold_data_quality_daily():
    return data_quality_daily(
        spark.read.table(tables.bronze(INGEST.bronze_table)),
        spark.read.table(tables.silver("silver_wsf_vessels")),
        spark.read.table(tables.silver("silver_wsf_positions")),
    )
