"""
Load hourly weather for each WSF route into bronze. Entry point of the
``bronze_weather_load`` job (see resources/bronze_weather_load.job.yml).

For each route, one request to Open-Meteo's archive for the whole date range,
at the middle of the route's terminals. The range is written with
``replaceWhere`` on ``weather_date``, so running it again replaces those days
instead of adding them twice. A year for every route is about 80,000 rows and
takes seconds.

The logic is in ``ferry_lakehouse.ingest.open_meteo`` and
``ferry_lakehouse.reference``; this module only wires them together.
"""

from __future__ import annotations

import argparse
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.ingest.open_meteo import archive_url, fetch, hourly_rows
from ferry_lakehouse.reference import route_weather_points

BRONZE_TABLE = "bronze_weather_hourly"
BRONZE_SCHEMA = (
    "route STRING, time_utc STRING, wind_speed_10m DOUBLE, wind_gusts_10m DOUBLE, "
    "wind_direction_10m DOUBLE, precipitation DOUBLE, weather_code DOUBLE, "
    "latitude DOUBLE, longitude DOUBLE, _source_url STRING, _ingested_at TIMESTAMP"
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="load_weather", description="Load hourly weather per route into bronze.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--bronze-schema", required=True)
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    return parser.parse_args(argv)


def bronze_rows(route: str, latitude: float, longitude: float, url: str, payload: dict, now: datetime) -> list:
    """The bronze rows of one route: the hourly values as returned, plus where and when they came from."""
    return [(route, *hour, latitude, longitude, url, now) for hour in hourly_rows(payload)]


def to_bronze(spark: SparkSession, rows: list) -> DataFrame:
    """Rows to a DataFrame with ``weather_date``, the UTC day each hour is in."""
    numeric = [tuple(float(v) if isinstance(v, int) else v for v in row) for row in rows]
    return spark.createDataFrame(numeric, BRONZE_SCHEMA).withColumn(
        "weather_date", F.to_date(F.substring("time_utc", 1, 10))
    )


def write_range(spark: SparkSession, df: DataFrame, table: str, start: date, end: date) -> None:
    """Replace the days ``start`` to ``end`` in bronze. The first write creates the table."""
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table):
        writer = writer.option(
            "replaceWhere", f"weather_date BETWEEN DATE'{start.isoformat()}' AND DATE'{end.isoformat()}'"
        )
    else:
        writer = writer.clusterBy("weather_date")
    writer.saveAsTable(table)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    if args.end_date < args.start_date:
        raise SystemExit(f"end date {args.end_date} is before start date {args.start_date}")
    table = Tables(catalog=args.catalog, bronze_schema=args.bronze_schema).bronze(BRONZE_TABLE)
    spark = SparkSession.builder.getOrCreate()
    now = datetime.now(UTC)

    rows = []
    for route, lat, lon in route_weather_points():
        url = archive_url(lat, lon, args.start_date, args.end_date)
        route_rows = bronze_rows(route, lat, lon, url, fetch(url), now)
        print(f"{route}: {len(route_rows)} hours")
        rows.extend(route_rows)

    write_range(spark, to_bronze(spark, rows), table, args.start_date, args.end_date)
    print(f"{table}: {len(rows)} rows, {args.start_date} .. {args.end_date}")


if __name__ == "__main__":
    main()
