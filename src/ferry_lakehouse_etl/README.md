# ferry_lakehouse_etl

The DLT (Lakeflow Declarative) pipeline: **silver and gold only**.

Bronze is not here. Raw AIS ingest is a bulk HTTP download, which is not a
declaratively maintained dataset — it lives in `src/backfill/` and runs as the
`bronze_ais_backfill` job. This pipeline only reads what bronze already landed.

## Layout

- `transformations/2_silver/`: cleaned positions, terminals, catchment areas.
- `transformations/3_gold/`: sessionized trips, enriched for analytics.

By convention every dataset is a separate file.

## Writing a transformation

Catalog and schema come from the pipeline's `configuration:` block (set per
target in `databricks.yml`). `dbutils.widgets` does **not** exist inside DLT —
read the Spark conf instead, and always name tables through the config object:

```python
from pyspark import pipelines as dp
from ferry_lakehouse.config.settings import config

config = config.override(
    catalog=spark.conf.get("catalog", ""),
    silver_schema=spark.conf.get("silver_schema", ""),
    gold_schema=spark.conf.get("gold_schema", ""),
)

@dp.table(name=config.catalog.gold("gold_ferry_trips"))
def gold_ferry_trips():
    return spark.read.table(config.catalog.silver("silver_ports_wsf"))
```

The fully-qualified `name=` is what lets one pipeline write to both the silver
and the gold schema. A bare table name falls back to the pipeline's `schema:`
setting, which would put gold tables in the silver schema.

Never hardcode a catalog or schema string. That is what leaks dev data into
prod, and vice versa.

## Running

```bash
databricks bundle run ferry_lakehouse_etl -t dev
```

A single dataset:

```bash
databricks bundle run ferry_lakehouse_etl --refresh silver_ports_wsf -t dev
```

Reference: https://docs.databricks.com/dlt
