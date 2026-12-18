"""
WSF vessels (silver), from ``reference/wsf_vessels.csv`` in the package.

The fleet is what this lakehouse is about: the MMSIs here decide which AIS
positions are Washington State Ferries.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.reference import VESSEL_SCHEMA, load_wsf_vessels

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_wsf_vessels"),
    comment="The 21 Washington State Ferries vessels of 2025, by MMSI, with their class.",
)
def silver_wsf_vessels():
    return spark.createDataFrame(load_wsf_vessels(), schema=VESSEL_SCHEMA)
