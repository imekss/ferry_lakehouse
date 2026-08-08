# ferry_lakehouse

A Databricks Lakehouse pipeline that ingests AIS (Automatic Identification System) vessel
tracking data and models it into a medallion architecture — bronze → silver → gold — to
produce clean, sessionized ferry trip data enriched with terminal/port information.

Built as a [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/), so the
whole project (pipeline, jobs, permissions, environments) is defined as code and deployed the
same way to dev and prod.

## Architecture

| Layer  | Schema           | Contents                                                   |
|--------|------------------|--------------------------------------------------------------|
| Bronze | `*_bronze`       | Raw AIS ingest, landed as-is                                  |
| Silver | `*_silver`       | Cleaned vessel positions, terminals, catchment areas (e.g. WSF ports) |
| Gold   | `*_gold`         | Sessionized trips, enriched for analytics/reporting          |

- **Dev** deploys to a per-user sandbox — schemas are prefixed with your Databricks username so
  multiple developers can work without colliding.
- **Prod** deploys to shared, cleanly-named schemas (`bronze` / `silver` / `gold`).
- The target workspace is taken from your active Databricks CLI profile (`~/.databrickscfg`),
  not hardcoded, so the same bundle can deploy anywhere.

### Ingest vs. transform

Resources are chosen per source, by how the data actually arrives:

| | Resource | Trigger | Why |
|---|---|---|---|
| NOAA AIS archive → bronze | `bronze_ais_backfill` **job** | Manual only | A bulk HTTP download over a date range. No incremental state for DLT to manage, and it *appends* — a schedule would duplicate rows on re-run. |
| Silver + gold | `ferry_lakehouse_etl` **DLT pipeline** | On demand / scheduled | Declaratively re-derived every run. DLT gives lineage, expectations, and incremental refresh for free. |

The bronze **layer** is not inherently one-shot — the NOAA archive just happens
to be a fixed historical corpus. A source that arrives continuously (a live AIS
feed, an incremental drop) would be a `transformations/1_bronze/` dataset in the
pipeline, using Auto Loader.

Silver and gold share **one** pipeline rather than one per layer. Transformations
name their tables fully-qualified (`config.catalog.gold("...")`), which default
publishing mode resolves across schemas — so both layers keep their own schema
while DLT still resolves the silver → gold dependency as a single graph.

### Never hardcode a schema

`src/ferry_lakehouse/config/settings.py` is the single source of catalog/schema
names. Its defaults are the **prod** names, so a forgotten parameter fails on
permissions instead of quietly reading or writing someone's dev sandbox. Jobs
supply overrides as widgets, pipelines through their `configuration:` block;
both land in `config.override(...)`.

## Project layout

- `src/ferry_lakehouse/`: Shared Python code usable by jobs and pipelines.
  - `config/settings.py`: Catalog, schema, volume, and ingest configuration.
- `src/backfill/`: Bulk-load notebooks run as jobs, not as pipeline source.
  - `bronze_ingest_ais_raw.ipynb`: NOAA AIS archive → bronze.
- `src/ferry_lakehouse_etl/`: The DLT pipeline (silver + gold only).
  - `transformations/2_silver/`: Cleaned positions/ports (e.g. `silver_ports_wsf.py`).
  - `transformations/3_gold/`: Enriched, sessionized trip data.
- `resources/`: Bundle resource definitions (pipeline, job).
- `tests/unit/`: Pure-Python tests. No Spark, run offline.
- `tests/integration/`: Tests needing a live workspace via Databricks Connect.

## Getting started

Choose how you want to work on this project:

(a) Directly in your Databricks workspace, see
    https://docs.databricks.com/dev-tools/bundles/workspace.

(b) Locally with an IDE like Cursor or VS Code, see
    https://docs.databricks.com/dev-tools/vscode-ext.html.

(c) With command line tools, see https://docs.databricks.com/dev-tools/cli/databricks-cli.html

If you're developing with an IDE, dependencies for this project should be installed using uv:

* Make sure you have the UV package manager installed.
  It's an alternative to tools like pip: https://docs.astral.sh/uv/getting-started/installation/.
* Run `uv sync --dev` to install the project's dependencies.

## Using this project with the CLI

The Databricks workspace and IDE extensions provide a graphical interface for working
with this project. It's also possible to interact with it directly using the CLI:

1. Authenticate to your Databricks workspace, if you have not done so already:
    ```
    databricks configure
    ```

2. Deploy a development copy of this project:
    ```
    databricks bundle deploy --target dev
    ```
    ("dev" is the default target, so `--target` is optional here.) This deploys a pipeline
    called `[dev yourname] ferry_lakehouse_etl` to your workspace — find it under
    **Jobs & Pipelines**.

3. Deploy a production copy:
    ```
    databricks bundle deploy --target prod
    ```

4. Load bronze. Run this once for the date range you want — it appends, so
   re-running the same range duplicates rows:
    ```
    databricks bundle run bronze_ais_backfill --params start_date=2021-01-01,end_date=2021-01-31
    ```

5. Build silver and gold from what bronze landed:
    ```
    databricks bundle run ferry_lakehouse_etl
    ```
    To rebuild a single transformation:
    ```
    databricks bundle run ferry_lakehouse_etl --refresh <transformation_name>
    ```

6. Run tests locally. Unit tests need no workspace connection:
    ```
    uv run pytest tests/unit
    ```
    Integration tests use Databricks Connect and do need one:
    ```
    uv run pytest tests/integration
    ```
