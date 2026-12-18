"""
WSF routes (silver), from ``reference/wsf_routes.csv`` in the package: one row
per leg, the two terminals a route sails between.
"""

from pyspark import pipelines as dp

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.reference import ROUTE_SCHEMA, load_wsf_routes

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(
    name=tables.silver("silver_wsf_routes"),
    comment="Washington State Ferries routes, one row per pair of terminals a route sails between.",
)
def silver_wsf_routes():
    return spark.createDataFrame(load_wsf_routes(), schema=ROUTE_SCHEMA)
