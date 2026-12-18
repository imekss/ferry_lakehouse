# The first version: workspace notebooks in `ferryfetch_test`

Before this repository, the project was a set of notebooks in the Databricks
workspace writing to the catalog `ferryfetch_test`, schema `default`. That
work produced the bronze data this project still uses. This page records what
each notebook and table did, what was wrong with it, and what replaces it.

Nothing in `ferryfetch_test` is changed or deleted by this project. It is
only read, once, by `scripts/copy_legacy_bronze.py`.

Checked on 2026-12-18 against the tables as they are.

## Bronze

| Old | What it holds | Verdict | Replaced by |
|---|---|---|---|
| `bronze_ais_ferry_passenger`, written by notebook `raw_ais_import` | NOAA AIS for every day of 2025, vessel types 60-69, all columns as text. 209,264,618 rows, 2,773 vessels, 4.3 GB. | **Good data.** One load per day, no day loaded twice, one timestamp format. 0.28% of rows repeat a (vessel, timestamp) pair, which is normal for AIS. It has no load date or lineage columns, and it was written in append mode, so re-running a day would have duplicated it. | `ferrylakehouse.bronze.bronze_ais_positions`: the same rows and values, plus `ais_date`, `_source_url`, `_ingested_at`, clustered by `ais_date`. |
| `bronze_ais_ferry_passenger_backup` | A full copy of the table above. | Identical row count. | Kept as it is. |

## Reference data

| Old | What it holds | Verdict | Replaced by |
|---|---|---|---|
| `vessels`, notebook `WSF Vessels` | The 21 Washington State Ferries vessels: MMSI, name, class. | **Correct and complete for 2025.** All 21 are in bronze. The only other `WSF` name in bronze is the retired Klahowya, with one ping. | `src/ferry_lakehouse/reference/wsf_vessels.csv` in Git, table `silver_wsf_vessels` |
| `ports_wsf`, notebook `silver_ports_wsf` | The 20 WSF terminals from the WSDOT VesselWatch feed. | Correct. | `src/ferry_lakehouse/reference/wsf_terminals.csv` in Git, table `silver_wsf_terminals` |
| `terminal_catchment`, notebook `silver_ports_catchment` | For each terminal, its H3 cell at resolution 9 and two rings of neighbours (19 cells, about 600 m). | Works, but the notebook text says one ring (about 300 m) while the code uses two. | Distance to the nearest terminal, 300 m, in the trip logic |

## Silver and gold

| Old | What it holds | Verdict | Replaced by |
|---|---|---|---|
| `silver_ais_wsf_positions`, notebook `AIS Vessels Passenger Silver` | WSF positions only, 8,164,889 rows. | **The fleet filter is right.** Problems: the timestamp, course and heading stay text; the Puget Sound filter is commented out (144 rows outside it); `_is_valid` checks the whole globe, so it is always true; one ping per vessel per minute is kept and the rest dropped. Positions that jump between terminals (see below) are kept. | `silver_wsf_positions` |
| `gold_ais_wsf_indexed`, notebook `Check WSF` | Every silver row again, plus H3 cells at resolutions 5, 7 and 9. | **The H3 cells are wrong**: computed as `h3_longlatash3(latitude, longitude)`, but the function takes longitude first. They do not match the cells in `ports_wsf`. It is also not a gold table: no aggregation, just a copy of silver. | Dropped |
| `gold_ais_wsf_trips`, notebook `silver_trips` | 163,194 trips. A trip starts when a vessel goes from stopped to moving, and its ends are matched to terminals through the catchment cells. | **Not reliable.** 9,042 trips start and end at the same terminal (for example Anacortes to Anacortes in 1.4 minutes), and 4,000 have no origin or destination. A ferry slowing down at sea starts a new trip. | `gold_ferry_trips`, built from terminal visits |
| `gold_ais_wsf_trajectories` | 6,277 rows: one line per vessel per day, as WKT. No notebook for it was found in the workspace. | One line per day, not per trip. | Per-trip tracks, if the dashboard needs a map |

## Other notebooks

| Notebook | What it does | Note |
|---|---|---|
| `Get Vessels` | Reads 20 messages from the AISStream websocket for a box in the Mediterranean. | Not used. **The AISStream API key is written in the notebook in plain text and should be rotated.** |
| `ferry_lakehouse_adhoc/ingest_ais_raw` and `_bronze_ingest_ais_raw` | Early copies of the repository's ingest notebook, writing one day to `dgn_ousmane_bronze`. | That schema is empty. Superseded. |

## Found in the data, not in a notebook

**The same MMSI at two places at once.** On some days a ferry is reported at
two terminals in alternation, every minute, at speed 0 in both. On 14 January
2025 the Chetzemoka is reported at Point Defiance and at Tahlequah, 2.8 km
apart. Over 2025 there are about 7,000 jumps between consecutive positions of
a WSF vessel that would need more than 40 knots; every vessel has some. Each
jump can turn into a trip of a few seconds. Silver has to remove them.

**Other passenger vessels use the same docks.** Inside Puget Sound bronze has
299 passenger vessels, of which 21 are WSF. Without the fleet filter, the King
County water taxi, the Kitsap fast ferries and others produce about 5% of the
trips between WSF terminals.
