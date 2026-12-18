"""
WSF terminals (silver), from ``reference/wsf_terminals.csv`` in the package.

The list is in Git, so a WSDOT outage cannot fail the pipeline and every
change to it is a reviewed commit. ``scripts/refresh_wsf_terminals.py`` writes
the file again from the VesselWatch feed.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.reference import TERMINAL_SCHEMA, load_wsf_terminals

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_wsf_terminals"),
    comment="The 20 Washington State Ferries terminals and their coordinates.",
)
def silver_wsf_terminals():
    return spark.createDataFrame(load_wsf_terminals(), schema=TERMINAL_SCHEMA)
