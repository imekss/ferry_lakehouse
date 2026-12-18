"""
Gold trip sessionization.

Each test builds a tiny, readable vessel track: a list of (minute, where)
steps, where `where` is a terminal name or "sea". That keeps the scenarios
(a normal crossing, a multi-stop route, a coverage gap, ...) obvious to read.
"""

from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from ferry_lakehouse.transforms.geo import haversine_m
from ferry_lakehouse.transforms.trips import TRIP_COLUMNS, ferry_trips, service_date, sessionize_trips, tag_terminal

BASE = datetime(2021, 1, 1, 8, 0)
RADIUS_M = 300.0
MAX_TRIP_MIN = 240

# Real WSF terminal coordinates.
TERMINALS = {
    "Seattle": (7, 47.602501, -122.340472),
    "Bainbridge Island": (3, 47.622339, -122.509617),
    "Bremerton": (4, 47.561847, -122.624089),
}
SEA = (47.61, -122.43)  # mid-sound, far from every terminal


def at(where: str) -> tuple[float, float]:
    return SEA if where == "sea" else TERMINALS[where][1:]


@pytest.fixture
def terminals(spark):
    rows = [(tid, name, lat, lon) for name, (tid, lat, lon) in TERMINALS.items()]
    return spark.createDataFrame(rows, "terminal_id bigint, terminal_name string, latitude double, longitude double")


@pytest.fixture
def track(spark):
    """Build silver-shaped positions from `(mmsi, [(minute, where), ...])` pairs."""

    def _make(*vessels):
        rows = [
            (mmsi, f"VESSEL {mmsi}", BASE + timedelta(minutes=minute), *at(where))
            for mmsi, steps in vessels
            for minute, where in steps
        ]
        return spark.createDataFrame(
            rows, "mmsi bigint, vessel_name string, base_date_time timestamp, latitude double, longitude double"
        )

    return _make


def trips_of(positions, terminals):
    out = sessionize_trips(positions, terminals, radius_m=RADIUS_M, max_trip_minutes=MAX_TRIP_MIN)
    return [
        (r.mmsi, r.from_terminal_name, r.to_terminal_name, r.duration_minutes)
        for r in out.orderBy("mmsi", "departed_at").collect()
    ]


def test_haversine_seattle_to_bainbridge(spark):
    """Colman Dock -> Bainbridge is ~12.9 km in a straight line."""
    (s_lat, s_lon), (b_lat, b_lon) = at("Seattle"), at("Bainbridge Island")
    df = spark.createDataFrame([(s_lat, s_lon, b_lat, b_lon)], "a double, b double, c double, d double")

    metres = df.select(haversine_m(F.col("a"), F.col("b"), F.col("c"), F.col("d"))).first()[0]

    assert metres == pytest.approx(12_900, rel=0.02)


def test_tag_terminal_marks_positions_at_terminal_and_at_sea(track, terminals):
    tagged = tag_terminal(track((1, [(0, "Seattle"), (10, "sea")])), terminals, RADIUS_M)

    assert [r.terminal_name for r in tagged.orderBy("base_date_time").collect()] == ["Seattle", None]
    assert tagged.count() == 2  # left join: at-sea positions are kept, not lost


def test_single_crossing(track, terminals):
    positions = track(
        (
            1,
            [
                (0, "Seattle"),
                (5, "Seattle"),
                (15, "sea"),
                (25, "sea"),
                (40, "Bainbridge Island"),
                (50, "Bainbridge Island"),
            ],
        )
    )
    # Departs at the LAST Seattle ping (min 5), arrives at the FIRST Bainbridge ping (min 40).
    assert trips_of(positions, terminals) == [(1, "Seattle", "Bainbridge Island", 35.0)]


def test_round_trip_produces_two_trips(track, terminals):
    positions = track((1, [(0, "Seattle"), (20, "sea"), (35, "Bainbridge Island"), (55, "sea"), (70, "Seattle")]))
    assert trips_of(positions, terminals) == [
        (1, "Seattle", "Bainbridge Island", 35.0),
        (1, "Bainbridge Island", "Seattle", 35.0),
    ]


def test_leaving_and_returning_to_same_terminal_is_not_a_trip(track, terminals):
    """E.g. a drill or a shift move: Seattle -> sea -> Seattle."""
    positions = track((1, [(0, "Seattle"), (10, "sea"), (20, "Seattle")]))
    assert trips_of(positions, terminals) == []


def test_long_gap_is_a_coverage_gap_not_a_crossing(track, terminals):
    positions = track((1, [(0, "Seattle"), (10, "sea"), (MAX_TRIP_MIN + 60, "Bremerton")]))
    assert trips_of(positions, terminals) == []


def test_vessels_are_sessionized_independently(track, terminals):
    """Interleaved timestamps from two ferries must never be stitched into one trip."""
    positions = track(
        (1, [(0, "Seattle"), (10, "sea"), (35, "Bainbridge Island")]),
        (2, [(5, "Bainbridge Island"), (15, "sea"), (30, "Seattle")]),
    )
    assert trips_of(positions, terminals) == [
        (1, "Seattle", "Bainbridge Island", 35.0),
        (2, "Bainbridge Island", "Seattle", 25.0),
    ]


def test_output_schema(track, terminals):
    positions = track((1, [(0, "Seattle"), (10, "sea"), (35, "Bainbridge Island")]))
    out = sessionize_trips(positions, terminals, radius_m=RADIUS_M, max_trip_minutes=MAX_TRIP_MIN)
    assert out.columns == [
        "mmsi",
        "vessel_name",
        "from_terminal_id",
        "from_terminal_name",
        "to_terminal_id",
        "to_terminal_name",
        "departed_at",
        "arrived_at",
        "duration_minutes",
        "service_date",
    ]


# --- Service date -------------------------------------------------------------


@pytest.mark.parametrize("session_tz", ["UTC", "America/Los_Angeles"])
@pytest.mark.parametrize(
    ("utc", "expected"),
    [
        pytest.param(datetime(2025, 1, 15, 20, 0), date(2025, 1, 15), id="noon-pst"),
        pytest.param(datetime(2025, 1, 16, 7, 30), date(2025, 1, 15), id="11-30pm-pst-is-next-day-in-utc"),
        pytest.param(datetime(2025, 1, 16, 9, 30), date(2025, 1, 15), id="1-30am-pst-belongs-to-the-evening-before"),
        pytest.param(datetime(2025, 1, 16, 11, 30), date(2025, 1, 16), id="3-30am-pst-starts-the-day"),
        pytest.param(datetime(2025, 7, 16, 9, 30), date(2025, 7, 15), id="2-30am-pdt"),
        pytest.param(datetime(2025, 7, 16, 10, 30), date(2025, 7, 16), id="3-30am-pdt"),
    ],
)
def test_service_date(spark, session_tz, utc, expected):
    """Pacific date with the day starting at 3 a.m., whatever the session time zone."""
    df = spark.createDataFrame([(utc,)], "departed_at timestamp")  # tests run in UTC, so this is a UTC time
    spark.conf.set("spark.sql.session.timeZone", session_tz)
    try:
        assert df.select(service_date("departed_at")).first()[0] == expected
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


# --- Routes, distance, speed ---------------------------------------------------


@pytest.fixture
def routes(spark):
    rows = [("Seattle / Bainbridge Island", 7, 3), ("Seattle / Bremerton", 4, 7)]
    return spark.createDataFrame(rows, "route string, terminal_a_id bigint, terminal_b_id bigint")


def ferry_trips_of(positions, terminals, routes):
    out = ferry_trips(positions, terminals, routes, RADIUS_M, MAX_TRIP_MIN, max_trip_knots=25.0)
    return [
        (r.from_terminal_name, r.to_terminal_name, r.route, r.distance_km, r.speed_knots)
        for r in out.orderBy("departed_at").collect()
    ]


def test_trips_get_their_route_in_both_directions(track, terminals, routes):
    positions = track((1, [(0, "Seattle"), (10, "sea"), (35, "Bainbridge Island"), (60, "sea"), (70, "Seattle")]))
    assert ferry_trips_of(positions, terminals, routes) == [
        ("Seattle", "Bainbridge Island", "Seattle / Bainbridge Island", 12.87, 11.9),
        ("Bainbridge Island", "Seattle", "Seattle / Bainbridge Island", 12.87, 11.9),
    ]


def test_a_trip_on_no_route_is_kept_without_one(track, terminals, routes):
    """Bainbridge -> Bremerton is no WSF route: a vessel moving between routes."""
    positions = track((1, [(0, "Bainbridge Island"), (20, "sea"), (55, "Bremerton")]))
    assert ferry_trips_of(positions, terminals, routes) == [("Bainbridge Island", "Bremerton", None, 10.91, 6.4)]


def test_a_trip_too_fast_to_be_real_is_dropped(track, terminals, routes):
    """12.9 km in 2 minutes is 209 knots: a ghost position, several reports long, at the other terminal."""
    positions = track((1, [(0, "Seattle"), (2, "Bainbridge Island"), (4, "Seattle")]))
    assert len(trips_of(positions, terminals)) == 2  # sessionizing alone keeps them
    assert ferry_trips_of(positions, terminals, routes) == []


def test_ferry_trips_columns(track, terminals, routes):
    positions = track((1, [(0, "Seattle"), (10, "sea"), (35, "Bainbridge Island")]))
    out = ferry_trips(positions, terminals, routes, RADIUS_M, MAX_TRIP_MIN, max_trip_knots=25.0)
    assert out.columns == TRIP_COLUMNS
