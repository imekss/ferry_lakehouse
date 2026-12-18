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
| Bronze | `bronze`         | `bronze_ais_positions` — NOAA AIS, passenger vessels (types 60-69), values as landed + lineage columns |
| Silver | `silver`         | `silver_wsf_positions` — the 21 WSF ferries' positions: typed, de-duplicated, lone spikes dropped; `silver_wsf_vessels`, `silver_wsf_terminals`, `silver_wsf_routes` — the WSF fleet, terminals and routes, from CSV files in Git |
| Gold   | `gold`           | `gold_ferry_trips` — one row per terminal-to-terminal crossing, with route, distance, speed and Pacific service date; `gold_route_daily`, `gold_vessel_daily` — per route and per ferry, per complete service day; `gold_data_quality_daily` — per loaded day, what bronze held and silver kept |

- **Bronze** is one shared schema for every target. It holds a year of NOAA data, loaded once
  (2025 was copied from the first version of the project, see [docs/legacy.md](docs/legacy.md)),
  and the pipeline only reads it.
- **Silver and gold** are declared in the bundle (`resources/schemas.yml`). Prod uses `silver` and
  `gold`; dev gets `dev_<user>_silver` and `dev_<user>_gold` from the bundle's development mode, so
  developers do not collide. A test run of the NOAA backfill in dev writes to its own
  `dev_<user>_bronze`, never to the shared bronze.
- **Prod** can only be deployed from `main`.
- The target workspace is taken from your active Databricks CLI profile (`~/.databrickscfg`),
  not hardcoded, so the same bundle can deploy anywhere.

### Dashboard

`Washington State Ferries 2025` is an AI/BI dashboard deployed with the
bundle, on the gold tables: the year at a glance, the routes (sailings,
summer and winter, departures by hour, crossing times), the fleet, and data
quality. Its queries name tables without a schema, so dev shows dev gold and
prod shows prod gold. `databricks bundle summary` gives its URL.

### Ingest vs. transform

Resources are chosen per source, by how the data actually arrives:

| | Resource | Trigger | Why |
|---|---|---|---|
| NOAA AIS archive → bronze | `bronze_ais_backfill` **job** | Manual only | A bulk HTTP download over a date range of a fixed historical archive — no incremental state for DLT to manage. Days already in bronze are skipped; `replace_existing=true` reloads them with `replaceWhere ais_date = …`, never duplicating. |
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

Schema names come from the bundle only: jobs get them as command-line
arguments, the pipeline through its `configuration:` block, and both build
table names with `Tables` in `src/ferry_lakehouse/config/settings.py`. There are
no default schema names. A missing one raises, because a fallback to the prod
name would not fail on permissions for someone who owns prod: it would quietly
write to prod.

### Logic lives in the package, no notebooks

The job is a Python wheel entry point and the pipeline files are thin wiring:
read → call a function → write.
Every transformation is a plain function `DataFrame -> DataFrame` in
`src/ferry_lakehouse/transforms/`, so it can be unit tested on a laptop with a
local Spark session — no workspace, no cluster, seconds per run.

How trips are derived (`transforms/trips.py`) — "gaps and islands":

1. Tag each position with the nearest WSF terminal within 300 m (broadcast
   distance join against ~20 terminals), or NULL when at sea.
2. Per vessel, ordered by time, start a new island whenever that state changes;
   a run of positions at one terminal is a *visit*.
3. Consecutive visits to *different* terminals are a trip: departs at the last
   ping of one visit, arrives at the first ping of the next. Gaps over 4 h are
   dropped as coverage gaps, not crossings.
4. Each trip gets its route from `wsf_routes.csv` (NULL for a vessel moving
   between routes or to maintenance), its straight-line distance and speed. A
   trip over 25 knots is a ghost position, not a crossing, and is dropped.
5. `service_date` is the Pacific date of departure, the day starting at 3 a.m.,
   so a 1 a.m. sailing counts with the evening before, as in WSF's timetables.

## Project layout

- `src/ferry_lakehouse/`: The Python package — all logic, typed and tested.
  - `config/settings.py`: Catalog, schema, volume, ingest, and geo configuration.
  - `ingest/noaa.py`: Download and unpack NOAA archives (`.zip` and `.zst`).
  - `jobs/load_noaa.py`: Entry point of the backfill job: NOAA days → bronze, skipping loaded days.
  - `transforms/bronze.py`: Map both NOAA header styles to one bronze schema, add lineage.
  - `transforms/silver.py`: Types, AIS "not available" sentinels, validity, area filter, dedup, WSF fleet, spikes.
  - `transforms/geo.py`: Great-circle distance, shared by silver and gold.
  - `reference/`: The WSF fleet, terminals and routes (`wsf_vessels.csv`, `wsf_terminals.csv`, `wsf_routes.csv`), checked on load.
  - `transforms/terminals.py`: Parse the WSF terminal feed, for the refresh script.
  - `transforms/trips.py`: Positions → terminal-to-terminal trips.
  - `transforms/marts.py`: Trips → daily tables per route, per ferry, and data quality.
- `src/ferry_lakehouse_etl/`: The DLT pipeline (silver + gold), thin wrappers + expectations.
- `resources/`: Bundle resource definitions (silver and gold schemas, pipeline, job, dashboard).
- `src/dashboard/ferries.lvdash.json`: The AI/BI dashboard on the gold tables.
- `scripts/copy_legacy_bronze.py`: The one-off copy of the 2025 bronze from the first version.
- `scripts/refresh_wsf_terminals.py`: Write `wsf_terminals.csv` again from the WSDOT feed.
- `docs/legacy.md`: The first version's notebooks and tables, and what replaced them.
- `tests/unit/`: Offline tests — pure Python and local PySpark.
- `tests/integration/`: The same transforms on real Databricks compute via Databricks Connect.
- `tests/fixtures/`: Saved source payloads, so tests never hit the network.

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

   Once per workspace, create the catalog and the shared bronze schema in the
   SQL editor. The bundle creates the silver and gold schemas itself:
    ```sql
    CREATE CATALOG IF NOT EXISTS ferrylakehouse;
    CREATE SCHEMA IF NOT EXISTS ferrylakehouse.bronze;
    ```

2. Deploy a development copy of this project:
    ```
    databricks bundle deploy --target dev
    ```
    ("dev" is the default target, so `--target` is optional here.) This deploys a pipeline
    called `[dev yourname] ferry_lakehouse_etl` to your workspace — find it under
    **Jobs & Pipelines**.

3. Prod is deployed by GitHub Actions on every merge to `main`, as a service
   principal (see [CI/CD](#cicd)). It cannot be deployed from a laptop.

4. Load bronze for the date range you want. Days already in bronze are
   skipped; `dry_run=true` shows what would be loaded, and
   `replace_existing=true` reloads loaded days instead of skipping them:
    ```
    databricks bundle run bronze_ais_backfill --params start_date=2024-01-01,end_date=2024-01-31,dry_run=true
    ```

5. Build silver and gold from what bronze landed:
    ```
    databricks bundle run ferry_lakehouse_etl
    ```
    To rebuild a single transformation:
    ```
    databricks bundle run ferry_lakehouse_etl --refresh <transformation_name>
    ```

6. Run tests locally — see [Testing](#testing).

## Testing

| Layer | What it proves | Needs | Command |
|---|---|---|---|
| Unit — pure Python | config, NOAA URL/unpacking, WSF feed parsing | nothing | `uv run pytest` |
| Unit — PySpark | bronze/silver/gold transforms on hand-built DataFrames (local Spark, ANSI on, UTC) | Java 17 (`brew install openjdk@17`) | `uv run pytest` |
| Integration | the same transforms run on the Databricks runtime | workspace auth | `uv run --no-default-groups --group integration pytest tests/integration` |

`uv run pytest` runs both unit layers (~15 s). Integration tests use a separate
dependency group because `databricks-connect` ships its own PySpark and can't
share a virtualenv with plain `pyspark`. They compute on in-memory data and
never write to a table.

Lint and format: `uv run ruff check . && uv run ruff format --check .`

## CI/CD

`.github/workflows/ci.yml` runs on every pull request and every push to `main`:

| Job | When | Steps |
|---|---|---|
| **Lint, test, build** | always | `uv sync --locked` → ruff check → ruff format check → `pytest` (pure Python + local PySpark on Java 17) → build the wheel and check its contents |
| **Databricks bundle validate** | pull requests | `databricks bundle validate` for dev and prod. Deploys nothing. |
| **Deploy prod** | pushes to `main`, after the tests pass | `databricks bundle validate -t prod`, then `databricks bundle deploy -t prod` |

Actions are pinned to commit SHAs; `--locked` fails the build if `uv.lock` is stale.
The two Databricks jobs are skipped until the setup below is done.

### Deploying prod

Prod belongs to a **service principal**, not to a person. GitHub Actions
deploys it as the service principal, the job and the pipeline run as it, and
its files live in the service principal's workspace folder. A deploy of prod
from a laptop is refused: your user cannot write to that folder.

A deploy updates the job, the pipeline and the silver and gold schemas. It
runs nothing. To rebuild prod's tables, run the workflow by hand
(Actions → CI → Run workflow, on `main`) with **refresh_prod** ticked.

GitHub logs in to Databricks with its own short-lived **OIDC** token: no
Databricks secret is stored in GitHub.

### One-time setup

1. **Service principal.** In the account console, add a service principal and
   give it access to the workspace. Note its **application ID** (a UUID) and
   its numeric **ID**.

2. **Federation policies.** As an account admin, let GitHub log in as the
   service principal. One policy for the deploy job (it runs in the
   `production` environment), one for the checks on pull requests:

    ```bash
    databricks account service-principal-federation-policy create <numeric-id> --json '{"oidc_policy": {"issuer": "https://token.actions.githubusercontent.com", "subject": "repo:imekss@64268667/ferry_lakehouse@1327921172:environment:production"}}'
    ```

    ```bash
    databricks account service-principal-federation-policy create <numeric-id> --json '{"oidc_policy": {"issuer": "https://token.actions.githubusercontent.com", "subject": "repo:imekss@64268667/ferry_lakehouse@1327921172:pull_request"}}'
    ```

   The subject must match GitHub's token exactly. This repository uses
   GitHub's immutable format, with the owner and repository IDs; the repo's
   OIDC settings give it (`gh api repos/imekss/ferry_lakehouse/actions/oidc/customization/sub`).
   With no `audiences`, Databricks expects the account ID, which is what the
   CLI sends.

   The pull-request policy lets any workflow on a pull request act as the
   service principal. That is fine while only you can push to this
   repository; drop that policy, and the PR check with it, before giving
   anyone else write access.

3. **Unity Catalog grants**, as the catalog owner, in the SQL editor:

    ```sql
    GRANT USE CATALOG, CREATE SCHEMA ON CATALOG ferrylakehouse TO `<application-id>`;
    GRANT USE SCHEMA, SELECT ON SCHEMA ferrylakehouse.bronze TO `<application-id>`;
    ```

   That is enough for the pipeline. Prod's backfill job also needs
   `MODIFY, CREATE VOLUME, READ VOLUME, WRITE VOLUME` on the bronze schema to
   load new days; leave them out and prod can only read bronze. The service
   principal creates and owns the `silver` and `gold` schemas, and the bundle
   lets everyone in the account read them.

   The service principal also needs **Can use** on the SQL warehouse
   (Serverless Starter Warehouse): the deploy finds it by name and attaches
   the dashboard to it.

4. **GitHub.** In Settings → Environments, create `production` and limit its
   deployment branches to `main`. In Settings → Secrets and variables →
   Actions → **Variables**, add `DATABRICKS_HOST` (the workspace URL) and
   `DATABRICKS_CLIENT_ID` (the application ID).

5. **First deploy.** Run the workflow by hand on `main` with **refresh_prod**
   ticked: it creates the schemas, deploys, and builds the tables.

To validate prod from a laptop, pass the service principal:
`databricks bundle validate -t prod --var prod_service_principal=<application-id>`.
Without it, validation fails with "run_as section must specify exactly one identity".
