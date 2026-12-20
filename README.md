# Washington State Ferries, from AIS

A data pipeline that finds every crossing of the Washington State Ferries
(WSF) fleet in a year of public ship positions. Ships broadcast their
position over AIS every few seconds; NOAA publishes those messages for US
waters, one file per day. This project takes a year of them, keeps the 21 WSF
ferries, turns their positions into terminal-to-terminal sailings, and builds
a few daily tables and a dashboard on top: how many sailings each route runs,
when, how long the crossings take, how hard each ferry works, and whether the
data can be trusted.

It runs on Databricks, is deployed with a Databricks Asset Bundle, and works on
Databricks Free Edition.

## What it answers

| Gold table | Question |
|---|---|
| `gold_ferry_trips` | Every sailing: which ferry, from which terminal to which, on which route, when, how long, how fast |
| `gold_route_daily` | How many sailings does each route run per day, with how many boats, and how long do they take? |
| `gold_vessel_daily` | What did each ferry do each day: sailings, minutes under way, distance, usual route? |
| `gold_crossing_delays` | Which crossings took longer than usual, on which routes, at what time of day? |
| `gold_crossing_weather` | Does wind slow crossings down? Each crossing with the wind and rain when it left |
| `gold_route_weather_daily` | Do storms cancel sailings? Each route day's sailings against a usual day, with its strongest gust |
| `ml_crossing_predictions` | Can a crossing's time, and the chance it is slow, be predicted when the ferry leaves? |
| `gold_data_quality_daily` | For each day loaded: how many rows came in, how many were kept, how many ferries reported? |

A day is a WSF **service day**: from 3 a.m. to 3 a.m. Pacific time, so a
1 a.m. sailing counts with the evening before, as in WSF's timetables. The
daily tables hold complete service days only.

The dashboard `Washington State Ferries 2025` reads these tables. It has seven
pages: the year at a glance, the routes, delays, weather, predictions, the
fleet, and data quality.
Its charts are written in `scripts/build_dashboard.py`, which generates the
dashboard file: change a chart there, run it, and deploy.

![The dashboard Washington State Ferries 2025](docs/ferries-dashboard.png)

*The top of the dashboard on 18 December 2026, on the dev tables.*

## What 2025 looked like

From the 364 complete service days of 2025 (1 January to 30 December):

- **152,272 sailings, about 418 a day**, by the 21 ferries, over 1.24 million
  kilometres: about 31 times around the Earth.
- **Fauntleroy / Vashon / Southworth is the busiest route** by far, with 103
  sailings a day. Then come Mukilteo / Clinton (73), the San Juan Islands
  (70), Edmonds / Kingston (46) and Seattle / Bainbridge Island (44).
- **Summer adds sailings, but not everywhere.** The fleet runs 432 sailings a
  day in June to August against 403 in December to February. Most of the
  difference is on three routes: Fauntleroy (109 against 98), Seattle /
  Bremerton (27 against 20) and Port Townsend / Coupeville (24 against 18).
  Mukilteo, Edmonds and Bainbridge run about the same number all year.
- **The San Juan Islands are the only route where the crossing time is hard
  to predict.** The slowest 10% of sailings there take 25 minutes longer
  than the average: 30 in summer, 22 in winter. On every other route the gap
  is under 5 minutes.
- **One crossing in 20 is slow**: 5 minutes or more over the usual time of
  its leg. The San Juan Islands lose time most often (10% of crossings),
  then Bremerton and Fauntleroy (about 6.5%); Point Defiance least (1.7%).
  The afternoon rush is the worst time: 7.8% of 4 p.m. departures are slow,
  against 1 to 2% early in the morning. The season makes little difference.
- **Wind matters only in storms, and only on open water.** Up to gusts of
  40 knots the share of slow crossings barely moves (4.7% to 5.5%); above
  40 knots it doubles, to 11.2%. Exposed crossings feel it: in gusts of
  30 knots or more, 8.2% of Port Townsend crossings are slow against 2.7% in
  calm weather, and 16% in the San Juan Islands against 9.5%. Sheltered
  routes such as Bainbridge and Point Defiance show no effect.
- **Storms cut sailings on a few routes, but never a whole day.** On days
  with gusts of 40 knots or more, Fauntleroy / Vashon / Southworth ran 87% of
  a usual day's sailings, Port Townsend / Coupeville 89% and Seattle /
  Bremerton 92%; every other route ran 95% or more. No route went a whole
  day without a sailing in 2025.
  The storm of 15 December (gusts of 63 knots at Mukilteo) is one of the
  worst days for slow crossings. The worst one, 1 March, was calm: half the
  Point Defiance crossings were slow all day, which points to a problem on
  that route, not the weather.
- **A crossing's time can be predicted a little better than "the usual",
  and a slow crossing can be seen coming.** Trained on January to September
  and tested on October to December, a model cuts the average error from
  1.67 to 1.50 minutes. The tenth of crossings it rates riskiest were slow
  26% of the time, against 5% overall. Its risks are about right on average
  (5.3% predicted, 4.9% slow). The gain is largest in the San Juan Islands
  (2.95 to 2.35 minutes) and nil on Bremerton.
- **What gives a slow crossing away is where and when, not the weather.**
  The model leans most on the leg, then on which ferry sails it, how the
  ferry's previous crossing went, and the hour. Trained again without the
  weather, it scores the same (1.50 minutes, AUC 0.81): storms are too rare
  to matter on average. Some ferries are slower than others on the same legs
  at the same hours, but not by much: Sealth was slow on 8.5% of its
  crossings against 4.8% for the others, Tillikum on 25% against 21%.
- **The busiest days were late-summer Fridays**: 8 August, 29 August and
  19 September, with 476 sailings each. Friday is the busiest day of the
  week and Saturday the quietest, but the gap is small (433 against 407).
- **The ferries leave most often at 7 a.m.** (26 departures a day in that
  hour), then at 4 p.m. and 11 a.m. Between 2 and 3 a.m. there is almost
  nothing.
- **The ferries do very different work.** Kittitas made the most sailings
  (12,804, short hops on the Fauntleroy triangle); Walla Walla sailed the
  most kilometres (92,545, on the long Bremerton run) with half as many
  sailings. Tokitae sailed on 345 days, Wenatchee on 121.
- **The data is good.** Of the fleet's rows in bronze, 99.6% are kept in
  silver; the worst day keeps 98%. Between 17 and 21 ferries report every
  day.

The quietest days, such as 13 December (312 sailings), are not all quiet
days for WSF: a day with fewer ferries reporting has fewer sailings because
of missing data. The data quality page shows which.

## How it works

```
NOAA archive --> backfill job --> bronze --> silver --> gold --> dashboard
Open-Meteo   --> weather job  -->    |-- one pipeline, PySpark --|
                 (Python wheel)

gold --> model job (scikit-learn, MLflow) --> predictions in gold --> dashboard
```

1. **Bronze** (`bronze_ais_positions`). NOAA's daily AIS files for passenger
   vessels (types 60 to 69), with every value as it was published, plus the
   day, source URL and load time. It holds all of 2025: 209 million rows.
   The `bronze_ais_backfill` job loads it, one day at a time, and only when
   run by hand: the archive is history, so there is nothing to schedule.
   Days already loaded are skipped.

   Next to it, `bronze_weather_hourly`: hourly wind, gusts, wind direction
   and rain for each route, at the middle of its terminals, from the
   Open-Meteo historical archive. The `bronze_weather_load` job loads a date
   range in seconds and replaces it when run again.
2. **Silver** (`silver_wsf_positions`). The positions of the 21 WSF ferries:
   typed, with AIS's "not available" values made NULL, without duplicates,
   inside Puget Sound, and without lone positions far off the ferry's track
   (see [Decisions](#decisions)). Next to it, the fleet, the terminals and
   the routes, from three CSV files in Git, and `silver_weather_hourly`.
3. **Gold**. Positions become sailings in `transforms/trips.py`:
   1. Each position gets the nearest WSF terminal within 300 m, or none when
      the ferry is at sea.
   2. Per ferry, a run of positions at one terminal is a visit.
   3. Two consecutive visits to different terminals are a sailing: it departs
      at the last position of the first visit and arrives at the first
      position of the next. A gap of more than 4 hours is a hole in the data,
      not a sailing.
   4. Each sailing gets its route from `wsf_routes.csv`, its distance and
      speed, and its service date.

   The daily tables are built from the sailings: per route, per ferry, and
   for data quality. `gold_crossing_delays` compares each crossing with the
   usual (median) time of its leg; `gold_crossing_weather` adds the weather
   of the hour it departed, and `gold_route_weather_daily` compares each
   route day's sailings with days like it, next to the day's weather.

4. **Predictions** (`ml_crossing_predictions`, `ml_crossing_model_report`).
   The `crossing_model` job reads `gold_crossing_weather` into pandas
   (150,000 rows), trains two gradient-boosted tree models with scikit-learn
   on the months before 1 October, and predicts the months after: the
   crossing time, and the chance of a slow crossing. Each crossing has the
   leg, the ferry, the hour, the weekday and the ferry's previous crossing
   that day, all known when it leaves, and the weather of the hour it leaves
   in. The usual time it is compared with is the leg's median in the
   training months only. The job also trains the models once more without
   the weather, and weighs each group of features by how much the scores
   drop when it is shuffled. Each run is logged to an MLflow experiment with
   its scores and both models. The code is in `src/ferry_lakehouse/ml/`.

Silver and gold are one Lakeflow declarative pipeline, `ferry_lakehouse_etl`,
written in PySpark. Every rule is a plain function in
`src/ferry_lakehouse/transforms/`, tested on a laptop; the pipeline files only
read, call the function and declare the checks.

## Data quality checks

- The pipeline update fails when a position has no valid MMSI, no time or no
  ferry name; when a sailing starts and ends at the same terminal, takes no
  time, or would need more than 25 knots; when a route day has no sailings;
  or when a ferry day has no ferry or no date; or when a weather hour has
  no route or time.
- The reference files are checked when they are read: an MMSI that is not
  nine digits or is listed twice, a terminal outside Puget Sound, a route
  between unknown terminals or listed twice. Any of these stops the update.
- The weather load fails when Open-Meteo answers in other units than asked
  (knots, millimetres) or in another time zone than UTC, so a change on
  their side cannot mix units or shift the hours.
- Counted, not rejected: positions faster than 45 knots, sailings without a
  route (a ferry moving between routes or to the shipyard: 117 in 2025), and
  days with fewer than 15 ferries reporting, and crossings or route days
  without weather. They show in the pipeline's data
  quality tab.
- `gold_data_quality_daily` records, per day loaded, the rows in bronze, the
  fleet's rows, the positions kept and the ferries reporting.

## Stack

| Part | Tool |
|---|---|
| Load | Python wheel jobs, `urllib`, `zstandard` |
| Weather | Open-Meteo historical archive |
| Bronze, silver, gold | Delta tables in Unity Catalog |
| Silver and gold | Lakeflow declarative pipeline, PySpark, serverless |
| Predictions | scikit-learn, MLflow |
| Dashboard | AI/BI dashboard |
| Deployment | Databricks Asset Bundle, targets `dev` and `prod` |
| Tests and CI | pytest with local Spark, ruff, GitHub Actions |

## Repository layout

```
databricks.yml                 the bundle: variables and the two targets
resources/                     schemas, the load jobs, the pipeline, the model job, the dashboard
src/ferry_lakehouse/
  config/settings.py           table names, the load settings, the geography
  ingest/, jobs/               load NOAA days and the weather into bronze; train the model
  ml/                          the crossing-time models
  transforms/                  bronze, silver, geo, trips, marts: every rule
  reference/                   wsf_vessels.csv, wsf_terminals.csv, wsf_routes.csv
src/ferry_lakehouse_etl/       the pipeline: one thin file per table
src/dashboard/                 the dashboard definition, generated
scripts/                       the dashboard generator; one-off scripts: the bronze copy, the terminal refresh
docs/                          the first version of the project, the picture above
tests/unit/                    offline tests, pure Python and local Spark
tests/integration/             the same transforms on Databricks compute
```

## Run it yourself

You need a Databricks workspace with Unity Catalog and serverless compute, the
[Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)
logged in to it, and [uv](https://docs.astral.sh/uv/).

1. Create the catalog and the bronze schema once, in the SQL editor. The
   bundle creates the silver and gold schemas itself:

   ```sql
   CREATE CATALOG IF NOT EXISTS ferrylakehouse;
   CREATE SCHEMA IF NOT EXISTS ferrylakehouse.bronze;
   ```

2. Deploy the development target:

   ```bash
   databricks bundle deploy -t dev
   ```

3. Load days into bronze, if your bronze is empty. In `dev` the job writes to
   a sandbox schema of your own, `dev_<your user>_bronze`, which the pipeline
   does not read; `bronze_schema=bronze` sends the days to the shared bronze
   instead. See first what it would do:

   ```bash
   databricks bundle run -t dev bronze_ais_backfill --params bronze_schema=bronze,start_date=2025-01-01,end_date=2025-01-07,dry_run=true
   ```

   Then run it again with `dry_run=false`. A NOAA day is about 200 MB to
   download. Days already loaded are skipped; `replace_existing=true` loads
   them again instead.

   Load the weather for the same range, plus one day (the last service day
   ends the next morning). It takes about a minute:

   ```bash
   databricks bundle run -t dev bronze_weather_load --params bronze_schema=bronze,start_date=2025-01-01,end_date=2025-01-08
   ```

4. Build silver and gold:

   ```bash
   databricks bundle run -t dev ferry_lakehouse_etl
   ```

5. Train the crossing models (about a minute):

   ```bash
   databricks bundle run -t dev crossing_model
   ```

The tables appear in `ferrylakehouse.dev_<your user>_silver` and `_gold`, and
the dashboard under your name.

Variables that can be overridden with `--var`:

| Variable | Default | Use |
|---|---|---|
| `catalog` | `ferrylakehouse` | Catalog that holds every schema |
| `bronze_schema` | `bronze` | Bronze schema the pipeline reads |
| `warehouse_id` | the warehouse named `Serverless Starter Warehouse` | Runs the dashboard queries |
| `prod_service_principal` | none | Owner of `prod`; set by CI |

### Tests

```bash
uv sync --dev
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

The unit tests need Java 17 for the local Spark session
(`brew install openjdk@17`) and no network; they take about 15 seconds. The
integration tests run the same transforms on Databricks compute, on data built
in memory, and write no table:

```bash
uv run --no-default-groups --group integration pytest tests/integration
```

## CI/CD

`.github/workflows/ci.yml` runs on every pull request and every push to `main`:

| Job | When | Steps |
|---|---|---|
| **Lint, test, build** | always | `uv sync --locked`, ruff, pytest, build the wheel and check its contents |
| **Deploy prod** | pushes to `main`, after the tests pass | `databricks bundle validate -t prod`, then `databricks bundle deploy -t prod` |

Actions are pinned to commit SHAs. Pull requests are checked without any
Databricks login, so a pull request, from a fork or not, cannot reach the
workspace.

### Deploying prod

Prod belongs to a **service principal**, `ferry-lakehouse-prod`, not to a
person. GitHub Actions deploys it as the service principal, the job and the
pipeline run as it, and its files live in the service principal's workspace
folder. A deploy of prod from a laptop is refused: your user cannot write to
that folder.

A deploy updates the job, the pipeline, the dashboard and the silver and gold
schemas. It runs nothing. To rebuild prod's tables, run the workflow by hand
(Actions → CI → Run workflow, on `main`) with **refresh_prod** ticked: it
runs the pipeline, then trains the crossing models on the new gold.

GitHub logs in with the service principal's OAuth secret, an environment
secret of `production`. Only `main` can deploy to that environment, so no
other branch and no pull request can read the secret. (Databricks Free Edition
has no account console, so the keyless login through a federation policy is
not available there.)

### One-time setup

1. **Service principal**, in the workspace (Settings → Identity and access →
   Service principals): add one and note its **application ID**.

2. **Unity Catalog grants**, as the catalog owner, in the SQL editor:

    ```sql
    GRANT USE CATALOG, CREATE SCHEMA ON CATALOG ferrylakehouse TO `<application-id>`;
    GRANT USE SCHEMA, SELECT ON SCHEMA ferrylakehouse.bronze TO `<application-id>`;
    ```

   Prod only reads bronze; it cannot change it. The service principal creates
   and owns the `silver` and `gold` schemas, and the bundle lets everyone in
   the account read them. It also needs **Can use** on the SQL warehouse
   (Serverless Starter Warehouse), to which the dashboard is attached.

3. **OAuth secret.** On the service principal's page, under **Secrets**,
   generate a secret. It is shown once.

4. **GitHub.** In Settings → Environments, create `production`, limit its
   deployment branches to `main`, and add the environment secret
   `DATABRICKS_CLIENT_SECRET`. In Settings → Secrets and variables → Actions →
   **Variables**, add `DATABRICKS_HOST` (the workspace URL) and
   `DATABRICKS_CLIENT_ID` (the application ID).

5. **First deploy.** Run the workflow by hand on `main` with **refresh_prod**
   ticked: it creates the schemas, deploys, and builds the tables.

The secret expires: Databricks sets a lifetime when it is generated. Generate
a new one and replace the GitHub secret before then.

To validate prod from a laptop, pass the service principal:
`databricks bundle validate -t prod --var prod_service_principal=<application-id>`.
Without it, validation fails with "run_as section must specify exactly one identity".

## Decisions

- **Keep the fleet by MMSI, from a file.** Inside Puget Sound, bronze has 299
  passenger vessels; 21 are WSF. The water taxis and fast ferries use the
  same docks and would add about 5% of sailings that WSF never ran. The fleet
  is a CSV in Git, so a change to it is reviewed like code.
- **Drop lone positions, not jumps.** Some days a ferry's MMSI is reported at
  two places at once, for example at Point Defiance and at Tahlequah in
  alternation. A position that would need more than 40 knots to reach from
  both the one before and the one after is dropped: 3,435 in 2025. 99.9% of
  real moves between positions are under 24 knots.
- **A sailing is a visit to one terminal followed by a visit to another.**
  The first version started a sailing whenever a ferry began to move, so a
  ferry slowing down at sea started a new one, and thousands of sailings
  started and ended at the same terminal. Terminal visits avoid both.
- **A sailing over 25 knots is not a sailing.** It is two positions that do
  not belong together. 99% of sailings are under 17 knots. The trip logic
  drops such a sailing before the pipeline's check would stop the update: 53
  in 2025.
- **A service day, not a calendar day.** Sailings count to the Pacific date
  on which they depart, with the day starting at 3 a.m., as WSF's schedules
  do. It is computed with an explicit time zone, so it does not depend on the
  session's.
- **Only complete days in the daily tables.** A service day needs the NOAA
  files of its own UTC date and the next one. The first and last days of
  the year have only one, so they are left out instead of showing a false dip.
- **Bronze is loaded once and kept.** NOAA's archive does not change, a year
  is about 80 GB to download, and 2025 is already in bronze. The pipeline
  only reads it. The backfill job is there for new days and is run by hand.
- **Logic in tested Python, no notebooks.** Every rule is a function from
  DataFrame to DataFrame, tested with a local Spark session in seconds. The
  pipeline files only wire the functions to tables and declare the checks.
- **One pipeline for silver and gold.** The pipeline then knows the order
  itself. Each table names its schema, so the two layers keep their own
  schemas.
- **No default schema names.** Jobs and the pipeline get every schema from
  the bundle, and a missing name stops them. A fallback to the prod name
  would not fail for someone who owns prod: it would quietly write there.
- **Dev and prod in one workspace.** They are kept apart by schema name. Prod
  belongs to a service principal and is deployed by CI from `main` only.

## Limits

- **AIS is not a log of sailings.** A ferry that stops reporting, or whose
  messages are not received, has no sailings for that time. The quietest
  days of the year are partly coverage gaps.
- **Times are taken from the positions.** A sailing departs at the last
  position at a terminal and arrives at the first one at the next. With a
  position every few seconds to a minute, times can be off by about a minute.
- **Terminals are points with a 300 m radius.** A ferry waiting within 300 m
  of a terminal counts as being at it. The two closest terminals, Orcas
  Island and Shaw Island, are 1.7 km apart, so no position can belong to two.
- **Distance is a straight line** between the two terminals, not the track
  sailed. Kilometres per ferry are therefore a lower bound.
- **Routes are pairs of terminals.** The San Juan Islands route has many
  legs; it is reported as one route, and its sailings include short
  inter-island hops.
- **The fleet and terminals are those of 2025.** A new ferry or terminal needs
  a line in a CSV file. `scripts/refresh_wsf_terminals.py` writes the
  terminal file again from WSDOT's VesselWatch feed.
- **No schedule.** The pipeline is run by hand or by the deploy workflow;
  bronze is a fixed year. A live feed would be a bronze table in the
  pipeline, loaded with Auto Loader.
- **A slow crossing is not a late ferry.** The 2025 timetables are not in
  the data (WSDOT's schedule API serves current schedules only), so a ferry
  that left late but crossed in the usual time is not counted, and time lost
  at the dock is not measured.
- **The weather is modelled, not measured.** Open-Meteo's archive is a
  reanalysis on cells of about 25 km, so it gives the weather of the area,
  not of the crossing: Fauntleroy and Bremerton fall in the same cell. Gusts
  are the model's, and fog and visibility are not in it. The archive labels
  an hour by its end (rain at 15:00 fell from 14:00 to 15:00), so a crossing
  that left at 14:50 gets the row labelled 15:00.
- **A day with fewer sailings is not always a cancelled one.** A day is
  compared with the same weekday in the same quarter, but WSF's schedule
  seasons do not start on quarter days, and a day when ferries stopped
  reporting also has fewer sailings. The data quality page shows those days.
- **The models are judged on one autumn.** They are trained on January to
  September 2025 and tested on October to December once; another year, or
  another split, would give somewhat different scores. A ferry never seen in
  training gets a prediction without its own effect; a leg never sailed in
  training gets none. Slow is measured against the training months' usual
  time, so the share of slow crossings differs slightly from the Delays
  page, which uses the whole year.
- **The weather is the archive's, not a forecast.** A crossing gets the
  weather of the hour it leaves in, as it happened. A live model would use a
  forecast an hour ahead, which is close but not the same.
- **Which ferry and which leg are tangled.** Boats keep to their routes, so
  how much of a slow crossing is the boat and how much the leg cannot be
  fully separated; the ferry table compares each boat only with others on
  the same legs at the same hours.
- **A published dashboard can show earlier figures.** Databricks caches the
  query results; the refresh button reloads them.

## Data source

AIS vessel traffic data from the
[NOAA Office for Coastal Management](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/),
also published on [Marine Cadastre](https://hub.marinecadastre.gov/pages/vesseltraffic):
US government data in the public domain. The WSF terminals come from WSDOT's
VesselWatch feed.

Weather data by [Open-Meteo.com](https://open-meteo.com/), from its
[historical weather API](https://open-meteo.com/en/docs/historical-weather-api),
under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

The first version of this project, the notebooks and tables in
`ferryfetch_test`, and what was wrong with them are described in
[docs/legacy.md](docs/legacy.md).

## AI assistance

Built with Claude Code as a coding assistant, one pull request per change.

## License

The code is under the [MIT License](LICENSE). The data keeps its own terms:
NOAA's AIS data is in the public domain, and Open-Meteo's weather data is
under CC BY 4.0 (see [Data source](#data-source)).
