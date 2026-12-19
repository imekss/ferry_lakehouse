# ferry_lakehouse_etl

The DLT (Lakeflow Declarative) pipeline. Today: **silver and gold**.

The NOAA AIS archive is not here. It is a fixed historical corpus loaded by a
bulk HTTP download, which is not a declaratively maintained dataset — it lives
in `ferry_lakehouse.jobs.load_noaa` and runs as the `bronze_ais_backfill` job.

That is a property of that one source, not of the bronze layer. A source that
arrives continuously belongs here, as a `transformations/1_bronze/` dataset
using Auto Loader.

## Layout

- `transformations/1_bronze/`: continuously-arriving raw sources (none yet).
- `transformations/2_silver/`: cleaned positions, and the WSF vessels, terminals and routes.
- `transformations/3_gold/`: trips, and the daily tables a dashboard reads.

By convention every dataset is a separate file, and each file is thin wiring:
read inputs, call a tested function from `ferry_lakehouse.transforms`, declare
expectations. No transformation logic lives in this folder.

Current datasets:

| File | Table | Logic |
|---|---|---|
| `2_silver/silver_wsf_vessels.py` | `silver_wsf_vessels` | `reference.load_wsf_vessels` |
| `2_silver/silver_wsf_terminals.py` | `silver_wsf_terminals` | `reference.load_wsf_terminals` |
| `2_silver/silver_wsf_routes.py` | `silver_wsf_routes` | `reference.load_wsf_routes` |
| `2_silver/silver_wsf_positions.py` | `silver_wsf_positions` | `transforms.silver.wsf_positions` |
| `2_silver/silver_weather_hourly.py` | `silver_weather_hourly` | `transforms.weather.weather_hourly` |
| `3_gold/gold_ferry_trips.py` | `gold_ferry_trips` | `transforms.trips.ferry_trips` |
| `3_gold/gold_route_daily.py` | `gold_route_daily` | `transforms.marts.route_daily` |
| `3_gold/gold_vessel_daily.py` | `gold_vessel_daily` | `transforms.marts.vessel_daily` |
| `3_gold/gold_crossing_delays.py` | `gold_crossing_delays` | `transforms.marts.crossing_delays` |
| `3_gold/gold_crossing_weather.py` | `gold_crossing_weather` | `transforms.weather.crossing_weather` |
| `3_gold/gold_route_weather_daily.py` | `gold_route_weather_daily` | `transforms.weather.route_weather_daily` |
| `3_gold/gold_data_quality_daily.py` | `gold_data_quality_daily` | `transforms.marts.data_quality_daily` |

## Writing a transformation

Catalog and schema come from the pipeline's `configuration:` block (set per
target in `databricks.yml`). `dbutils.widgets` does **not** exist inside DLT —
read the Spark conf instead, and always name tables through `Tables`. A missing
key raises instead of falling back to a schema name:

```python
from pyspark import pipelines as dp
from ferry_lakehouse.config.settings import Tables

tables = Tables.from_conf(spark.conf)


@dp.materialized_view(name=tables.gold("gold_ferry_trips"))
def gold_ferry_trips():
    return spark.read.table(tables.silver("silver_wsf_terminals"))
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
databricks bundle run ferry_lakehouse_etl --refresh silver_wsf_terminals -t dev
```

Reference: https://docs.databricks.com/dlt
