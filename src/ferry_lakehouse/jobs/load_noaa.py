"""
Load days of the NOAA AIS archive into bronze. Entry point of the
``bronze_ais_backfill`` job (see resources/bronze_ais_backfill.job.yml).

For each day in the range: download the archive to the raw volume, unpack it,
map both NOAA header styles to the bronze columns, keep passenger vessels, and
write the day with ``replaceWhere ais_date = <day>``.

Days already in the table are skipped unless ``--replace-existing true`` is
given. A year of archives is about 80 GB, so loading a day twice by accident
costs real time; replacing one has to be asked for. ``--dry-run true`` only
prints which days would be loaded and which skipped.

The logic is in ``ferry_lakehouse.ingest.noaa`` and
``ferry_lakehouse.transforms.bronze``; this module only wires them together.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import config as default_config
from ferry_lakehouse.ingest.noaa import daterange, download, extract_csv
from ferry_lakehouse.transforms.bronze import prepare_bronze


def _flag(value: str) -> bool:
    """Job parameters are strings; accept true/false in any case."""
    lowered = value.strip().lower()
    if lowered not in ("true", "false"):
        raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")
    return lowered == "true"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="load_noaa", description="Load NOAA AIS days into bronze.")
    parser.add_argument("--catalog", default="")
    parser.add_argument("--bronze-schema", default="")
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--replace-existing", type=_flag, default=False)
    parser.add_argument("--dry-run", type=_flag, default=False)
    return parser.parse_args(argv)


def days_to_load(requested: Iterable[date], existing: set[date], replace_existing: bool) -> list[date]:
    """The requested days to load: all of them when replacing, otherwise only those not in bronze yet."""
    return [day for day in requested if replace_existing or day not in existing]


def existing_days(spark: SparkSession, table: str, start: date, end: date) -> set[date]:
    """Days of ``[start, end]`` already in ``table``; empty when the table does not exist yet."""
    if not spark.catalog.tableExists(table):
        return set()
    rows = spark.read.table(table).where(F.col("ais_date").between(start, end)).select("ais_date").distinct()
    return {row.ais_date for row in rows.collect()}


def write_day(spark: SparkSession, df: DataFrame, table: str, day: date) -> None:
    """Replace exactly one ais_date in bronze. The first write creates the table, clustered by ais_date."""
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", f"ais_date = DATE'{day.isoformat()}'")
    else:
        writer = writer.clusterBy("ais_date")
    writer.saveAsTable(table)


def load_day(spark: SparkSession, day: date, table: str, staging: Path) -> None:
    """Download, unpack and write one day. Staged files are removed even when the day fails."""
    cfg = default_config.ingest
    url = cfg.url_for(day)
    archive = staging / url.rsplit("/", 1)[-1]
    csv_path = staging / f"ais-{day.isoformat()}.csv"
    try:
        download(url, archive)
        extract_csv(archive, csv_path)
        # No inferSchema: bronze keeps NOAA values as text, so one malformed value cannot fail the load.
        raw = spark.read.option("header", True).csv(str(csv_path))
        write_day(spark, prepare_bronze(raw, ais_date=day, source_url=url, vessel_types=cfg.vessel_types), table, day)
    finally:
        for path in (archive, csv_path):
            path.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = default_config.override(catalog=args.catalog, bronze_schema=args.bronze_schema)
    table = config.catalog.bronze(config.ingest.bronze_table)
    spark = SparkSession.builder.getOrCreate()

    requested = list(daterange(args.start_date, args.end_date))
    existing = existing_days(spark, table, args.start_date, args.end_date)
    todo = days_to_load(requested, existing, args.replace_existing)

    print(f"table      {table}")
    print(f"requested  {len(requested)} days, {args.start_date} .. {args.end_date}")
    handling = "" if not existing else (", replacing" if args.replace_existing else ", skipped")
    print(f"in bronze  {len(existing)} of them{handling}")
    print(f"to load    {len(todo)} days" + (" (dry run, nothing loaded)" if args.dry_run else ""))
    if args.dry_run or not todo:
        return

    spark.sql(f"CREATE VOLUME IF NOT EXISTS {config.raw_volume_name}")
    staging = Path(config.raw_volume_path) / "tmp"
    for day in todo:
        load_day(spark, day, table, staging)
        print(f"{day}: loaded")


if __name__ == "__main__":
    main()
