"""
WSF terminal ports (silver).

Washington State Ferries publishes live terminal metadata — name, latitude,
longitude — through the public VesselWatch feed at wsdot.com. The response is JS,
not strict JSON (timestamps come back as `new Date(...)` literals), so it needs a
regex cleanup before parsing.

Produces a small reference/dimension table used to join vessel positions and
trips to the terminals they serve. Each terminal is tagged with its H3 cell so
positions can be matched to a terminal by cell lookup rather than a distance join.

This is a DLT dataset, so catalog/schema arrive through the pipeline's
`configuration:` block (see resources/ferry_lakehouse_etl.pipeline.yml) and are
read from the Spark conf — `dbutils.widgets` does not exist inside DLT.
"""

import json
import re

import requests
from pyspark import pipelines as dp
from pyspark.sql import Row
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import config

config = config.override(
    catalog=spark.conf.get("catalog", ""),
    silver_schema=spark.conf.get("silver_schema", ""),
)

TERMINALS_URL = "https://wsdot.com/ferries/vesselwatch/Terminals.ashx"


# Fully-qualified name so this table lands in the silver schema even though the
# pipeline's default target is elsewhere. This is what lets one pipeline span
# silver and gold instead of needing a pipeline per layer.
@dp.table(
    name=config.catalog.silver("silver_ports_wsf"),
    comment="WSF ferry terminals with H3 cell, used to join positions to terminals.",
)
def silver_ports_wsf():
    raw_text = requests.get(TERMINALS_URL, timeout=30).text

    # Strip JS-style Date(...) so it becomes valid JSON
    cleaned = re.sub(r"new Date\((\d+)\)", r"\1", raw_text)
    data = json.loads(cleaned)

    terminals = [
        Row(
            terminal_id=item["Terminal"]["TerminalID"],
            terminal_name=item["Terminal"]["TerminalName"].strip(),
            latitude=item["Terminal"]["Latitude"],
            longitude=item["Terminal"]["Longitude"],
        )
        for item in data["FeedContentList"]
    ]

    resolution = config.geo.h3_resolution
    return spark.createDataFrame(terminals).withColumn(
        f"h3_res{resolution}",
        F.expr(f"h3_longlatash3(longitude, latitude, {resolution})"),
    )
