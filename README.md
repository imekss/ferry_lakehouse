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
- **Prod** deploys to shared, cleanly-named schemas (`bronze` / `silver` / `gold`) and runs on a
  daily schedule (see `resources/sample_job.job.yml`).
- The target workspace is taken from your active Databricks CLI profile (`~/.databrickscfg`),
  not hardcoded, so the same bundle can deploy anywhere.

## Project layout

- `src/ferry_lakehouse/`: Shared Python code usable by jobs and pipelines.
- `src/ferry_lakehouse_etl/`: The DLT pipeline itself.
  - `transformations/1_bronze/`: Raw AIS ingestion.
  - `transformations/2_silver/`: Cleaned positions/ports (e.g. `silver_ports_wsf.py`).
  - `transformations/3_gold/`: Enriched, sessionized trip data.
  - `explorations/`: Ad-hoc notebooks for exploring the data.
- `resources/`: Bundle resource definitions (pipeline, job).
- `tests/`: Unit tests for the shared Python code.
- `fixtures/`: Sample/test datasets.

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
    Prod includes a job that runs the pipeline daily (`resources/sample_job.job.yml`). The
    schedule is paused automatically in dev mode.

4. Run a job or pipeline:
    ```
    databricks bundle run
    ```
    To run a single transformation:
    ```
    databricks bundle run ferry_lakehouse_etl --refresh <transformation_name>
    ```

5. Run tests locally:
    ```
    uv run pytest
    ```
