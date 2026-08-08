# Databricks notebook source
# MAGIC %md
# MAGIC # WSF terminal ports (silver)
# MAGIC
# MAGIC Washington State Ferries (WSF) publishes live terminal metadata — name, latitude, longitude — through
# MAGIC the public VesselWatch feed at [wsdot.com](https://wsdot.com/ferries/vesselwatch/Terminals.ashx). The
# MAGIC response is JS, not strict JSON (timestamps come back as `new Date(...)` literals), so it needs a
# MAGIC quick regex cleanup before parsing.
# MAGIC
# MAGIC This notebook fetches the terminal list, tags each terminal with its H3 resolution-9 cell, and writes
# MAGIC the result to the silver `ports_wsf` table — a small reference/dimension table used to join vessel
# MAGIC positions and trips to the terminals they serve.
# MAGIC
# MAGIC Run cells top to bottom.

# COMMAND ----------

# Catalog / schema — defaults to this project's dev silver schema.
# Override via widgets if you want to target a different schema (e.g. prod).
dbutils.widgets.text("catalog", "ferrylakehouse")
dbutils.widgets.text("schema", "dgn_ousmane_silver")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

table_name = f"{catalog}.{schema}.silver_ports_wsf"

# COMMAND ----------

import requests
import json
import re
from pyspark.sql import Row, functions as F

# COMMAND ----------

url = "https://wsdot.com/ferries/vesselwatch/Terminals.ashx"
response = requests.get(url)
raw_text = response.text

# Strip JS-style Date(...) so it becomes valid JSON
cleaned = re.sub(r'new Date\((\d+)\)', r'\1', raw_text)
data = json.loads(cleaned)

terminals = []
for item in data['FeedContentList']:
    t = item['Terminal']
    terminals.append(Row(
        terminal_id=t['TerminalID'],
        terminal_name=t['TerminalName'].strip(),
        latitude=t['Latitude'],
        longitude=t['Longitude']
    ))

terminals_df = (
    spark.createDataFrame(terminals)
    .withColumn("h3_res9", F.expr("h3_longlatash3(longitude, latitude, 9)"))
)

terminals_df.write.format("delta").mode("overwrite").saveAsTable(table_name)

display(terminals_df)
