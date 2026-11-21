"""
WSF terminal ports (silver).

Washington State Ferries publishes terminal metadata (name, latitude, longitude)
through the public VesselWatch feed. Parsing lives in
``ferry_lakehouse.transforms.terminals`` and is unit tested against a saved
payload; this file is only the pipeline wiring.

Known limitation (next step): the feed is fetched *inside* the pipeline, so a
WSDOT outage fails the update and there is no raw history. The production
shape is a bronze landing of the raw JSON (job or Auto Loader) that this table
reads instead.

Catalog/schema arrive through the pipeline's `configuration:` block — see
resources/ferry_lakehouse_etl.pipeline.yml.
"""

import requests
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import config
from ferry_lakehouse.transforms.terminals import TERMINAL_SCHEMA, TERMINALS_URL, parse_wsf_terminals

config = config.override(
    catalog=spark.conf.get("catalog", ""),
    silver_schema=spark.conf.get("silver_schema", ""),
)


# Fully-qualified name so this table lands in the silver schema even though the
# pipeline's default target is elsewhere.
@dp.table(
    name=config.catalog.silver("silver_ports_wsf"),
    comment="WSF ferry terminals with H3 cell, used to join positions to terminals.",
)
@dp.expect_or_fail("has_terminal_id", "terminal_id IS NOT NULL")
@dp.expect_or_fail("valid_coordinates", "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180")
def silver_ports_wsf():
    response = requests.get(TERMINALS_URL, timeout=30)
    response.raise_for_status()
    terminals = parse_wsf_terminals(response.text)

    resolution = config.geo.h3_resolution
    return spark.createDataFrame(terminals, schema=TERMINAL_SCHEMA).withColumn(
        f"h3_res{resolution}",
        F.expr(f"h3_longlatash3(longitude, latitude, {resolution})"),
    )
