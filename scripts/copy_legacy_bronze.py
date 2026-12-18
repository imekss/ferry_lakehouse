"""
Copy the 2025 AIS bronze data from the first version of the project into this
project's bronze table. Run once, from a laptop, on serverless compute:

    uv run --no-default-groups --group integration python scripts/copy_legacy_bronze.py

The legacy table (``ferryfetch_test.default.bronze_ais_ferry_passenger``) was
loaded from NOAA by a workspace notebook. Downloading the year again would take
hours, so it is copied instead. The legacy table is only read.

The copy keeps every row and every value as it is (text, as NOAA sent it) and
adds the three columns the ingest code in this repository writes:

    ais_date      the day of the position, from base_date_time
    _source_url   the NOAA archive the day came from
    _ingested_at  when the row was copied

so later loads of other days can be written into the same table.

It refuses to run if the target table already exists: it never overwrites
bronze. After copying it compares source and target per day (row count and a
checksum over all columns) and per vessel, and exits with an error on any
difference. ``--verify-only`` runs that comparison again without copying.
"""

from __future__ import annotations

import argparse
import os
import sys

from databricks.connect import DatabricksSession

from ferry_lakehouse.config.settings import INGEST, Tables
from ferry_lakehouse.transforms.bronze import BRONZE_COLUMNS

SOURCE = "ferryfetch_test.default.bronze_ais_ferry_passenger"
# The shared bronze of every target (bronze_schema in databricks.yml).
TABLES = Tables(catalog="ferrylakehouse", bronze_schema="bronze")
TARGET = TABLES.bronze(INGEST.bronze_table)
SCHEMA = f"{TABLES.catalog}.{TABLES.bronze_schema}"

# The legacy table stores base_date_time as 'YYYY-MM-DD HH:MM:SS', so the day is its first 10 characters.
AIS_DATE = "to_date(substr(base_date_time, 1, 10))"


def source_url_sql(ais_date: str) -> str:
    """SQL for the NOAA archive URL of a day. Same URL as AisIngestConfig.url_for for 2025 and later."""
    base = INGEST.base_url
    return (
        f"concat('{base}/', date_format({ais_date}, 'yyyy'), "
        f"'/ais-', date_format({ais_date}, 'yyyy-MM-dd'), '.csv.zst')"
    )


def copy_sql() -> str:
    columns = ", ".join(BRONZE_COLUMNS)
    return f"""
        CREATE TABLE {TARGET}
        CLUSTER BY (ais_date)
        COMMENT 'NOAA AIS positions of passenger vessels (types 60-69), values as received. 2025 copied from {SOURCE}.'
        AS
        WITH src AS (SELECT {columns}, {AIS_DATE} AS ais_date FROM {SOURCE})
        SELECT {columns}, ais_date, {source_url_sql("ais_date")} AS _source_url, current_timestamp() AS _ingested_at
        FROM src
    """


def checksum_sql(table: str) -> str:
    """Rows and a checksum over all NOAA columns, per day. Same expression on both tables."""
    columns = ", ".join(BRONZE_COLUMNS)
    return f"""
        SELECT {AIS_DATE} AS day, count(*) AS n,
               sum(CAST(xxhash64({columns}) AS DECIMAL(38, 0))) AS checksum
        FROM {table} GROUP BY 1
    """


def verify(spark) -> bool:
    by_day = spark.sql(f"""
        SELECT count(*) AS days,
               count_if(s.day IS NULL OR t.day IS NULL OR s.n <> t.n OR s.checksum <> t.checksum) AS bad_days,
               sum(s.n) AS source_rows, sum(t.n) AS target_rows
        FROM ({checksum_sql(SOURCE)}) s FULL OUTER JOIN ({checksum_sql(TARGET)}) t ON s.day = t.day
    """).first()
    by_vessel = spark.sql(f"""
        SELECT count_if(s.n IS NULL OR t.n IS NULL OR s.n <> t.n) AS bad_vessels
        FROM (SELECT mmsi, count(*) AS n FROM {SOURCE} GROUP BY 1) s
        FULL OUTER JOIN (SELECT mmsi, count(*) AS n FROM {TARGET} GROUP BY 1) t ON s.mmsi = t.mmsi
    """).first()
    derived = spark.sql(f"""
        SELECT count_if(ais_date IS NULL OR ais_date <> {AIS_DATE}) AS bad_ais_date,
               count_if(_source_url IS NULL) AS missing_url
        FROM {TARGET}
    """).first()

    print(f"days: {by_day.days}, differing days: {by_day.bad_days}")
    print(f"rows: source {by_day.source_rows:,}, target {by_day.target_rows:,}")
    print(f"vessels with a different row count: {by_vessel.bad_vessels}")
    print(f"rows with a wrong ais_date: {derived.bad_ais_date}, without _source_url: {derived.missing_url}")
    problems = (by_day.bad_days, by_vessel.bad_vessels, derived.bad_ais_date, derived.missing_url)
    return all(count == 0 for count in problems)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--verify-only", action="store_true", help="compare source and target, copy nothing")
    args = parser.parse_args()

    os.environ.setdefault("DATABRICKS_SERVERLESS_COMPUTE_ID", "auto")
    spark = DatabricksSession.builder.getOrCreate()

    if not args.verify_only:
        if spark.catalog.tableExists(TARGET):
            print(f"{TARGET} already exists. Bronze is never overwritten; nothing copied.", file=sys.stderr)
            return 1
        first_year = spark.sql(f"SELECT year(min({AIS_DATE})) FROM {SOURCE}").first()[0]
        if first_year < INGEST.zst_from_year:
            print(f"source starts in {first_year}; _source_url assumes .zst archives", file=sys.stderr)
            return 1

        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} "
            "COMMENT 'Raw AIS positions as received from NOAA. Created once, outside the bundle, so that "
            "bundle destroy can never remove it.'"
        )
        print(f"copying {SOURCE} -> {TARGET}")
        spark.sql(copy_sql())

    ok = verify(spark)
    print("copy matches source" if ok else "COPY DOES NOT MATCH SOURCE")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
