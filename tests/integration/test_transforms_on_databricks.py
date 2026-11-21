"""
Run the transforms on real Databricks compute.

The unit tests prove the logic on open-source Spark; this proves the same code
runs on the Databricks runtime (SQL functions like try_to_timestamp, ANSI
behaviour, broadcast non-equi joins). In-memory data only — nothing is written.
"""

from datetime import date, datetime, timedelta

from ferry_lakehouse.config.settings import GeoConfig
from ferry_lakehouse.transforms.bronze import BRONZE_COLUMNS
from ferry_lakehouse.transforms.silver import clean_positions
from ferry_lakehouse.transforms.trips import sessionize_trips

SEATTLE = (47.602501, -122.340472)
BAINBRIDGE = (47.622339, -122.509617)
SEA = (47.61, -122.43)


def test_bronze_to_trips_end_to_end(spark):
    geo = GeoConfig()
    base = datetime(2021, 1, 1, 8, 0)
    track = [(0, SEATTLE), (20, SEA), (35, BAINBRIDGE), ("bad", SEA)]

    def bronze_row(minute, pos):
        row = dict.fromkeys(BRONZE_COLUMNS)
        when = "garbage" if minute == "bad" else (base + timedelta(minutes=minute)).isoformat()
        row.update(mmsi="366772990", base_date_time=when, latitude=str(pos[0]), longitude=str(pos[1]))
        return tuple(row[c] for c in BRONZE_COLUMNS) + (date(2021, 1, 1),)

    schema = ", ".join(f"{c} string" for c in BRONZE_COLUMNS) + ", ais_date date"
    bronze = spark.createDataFrame([bronze_row(m, p) for m, p in track], schema)
    terminals = spark.createDataFrame(
        [(7, "Seattle", *SEATTLE), (3, "Bainbridge Island", *BAINBRIDGE)],
        "terminal_id bigint, terminal_name string, latitude double, longitude double",
    )

    silver = clean_positions(bronze, geo.area)
    trips = sessionize_trips(silver, terminals, geo.terminal_radius_m, geo.max_trip_minutes).collect()

    assert silver.count() == 3  # the unparseable timestamp row is dropped, not fatal
    assert [(t.from_terminal_name, t.to_terminal_name, t.duration_minutes) for t in trips] == [
        ("Seattle", "Bainbridge Island", 35.0)
    ]
