"""Silver cleaning: types, AIS sentinels, validity, area filter, de-duplication."""

from datetime import date, datetime, timedelta

import pytest
from chispa import assert_df_equality
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import GeoConfig
from ferry_lakehouse.transforms.bronze import BRONZE_COLUMNS
from ferry_lakehouse.transforms.silver import clean_positions, drop_position_spikes, keep_fleet, wsf_positions

AREA = GeoConfig().area
MAX_KNOTS = GeoConfig().max_speed_knots
KALEETAN = 366772990
SEATTLE = ("47.6025", "-122.3404")


def bronze_row(mmsi="366772990", ts="2021-01-01T08:00:00", lat_lon=SEATTLE, **overrides):
    row = dict.fromkeys(BRONZE_COLUMNS)
    row.update(mmsi=mmsi, base_date_time=ts, latitude=lat_lon[0], longitude=lat_lon[1], vessel_type="60")
    row.update(overrides)
    return row


@pytest.fixture
def bronze_df(spark):
    def _make(*rows):
        schema = ", ".join(f"{c} string" for c in BRONZE_COLUMNS) + ", ais_date date"
        data = [tuple(r[c] for c in BRONZE_COLUMNS) + (date(2021, 1, 1),) for r in rows]
        return spark.createDataFrame(data, schema)

    return _make


def test_casts_types(bronze_df):
    row = clean_positions(bronze_df(bronze_row(sog="12.5", heading="201")), AREA).first()

    assert row.mmsi == 366772990
    assert row.base_date_time == datetime(2021, 1, 1, 8, 0)
    assert row.latitude == pytest.approx(47.6025)
    assert row.sog == 12.5
    assert row.heading == 201.0
    assert row.vessel_type == 60


@pytest.mark.parametrize("ts", ["2021-01-01T08:00:00", "2021-01-01 08:00:00"], ids=["until-2024", "from-2025"])
def test_timestamps_are_read_as_utc_whatever_the_session_time_zone(spark, bronze_df, ts):
    """A Pacific session time zone must not shift NOAA's UTC times by eight hours."""
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        out = clean_positions(bronze_df(bronze_row(ts=ts)), AREA)
        epoch = out.select(F.unix_timestamp("base_date_time")).first()[0]
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    assert epoch == 1_609_488_000  # 2021-01-01 08:00:00 UTC


@pytest.mark.parametrize(
    ("column", "sentinel"),
    [("heading", "511"), ("cog", "360"), ("sog", "102.3")],
)
def test_ais_not_available_sentinels_become_null(bronze_df, column, sentinel):
    row = clean_positions(bronze_df(bronze_row(**{column: sentinel})), AREA).first()
    assert row[column] is None


def test_blank_vessel_name_becomes_null(bronze_df):
    assert clean_positions(bronze_df(bronze_row(vessel_name="   ")), AREA).first().vessel_name is None


@pytest.mark.parametrize(
    "bad_row",
    [
        pytest.param(bronze_row(mmsi="12345"), id="mmsi-too-short"),
        pytest.param(bronze_row(mmsi="not-a-number"), id="mmsi-garbage"),
        pytest.param(bronze_row(ts="yesterday"), id="unparseable-timestamp"),
        pytest.param(bronze_row(lat_lon=("91", "181")), id="noaa-unknown-position"),
        pytest.param(bronze_row(lat_lon=("37.8", "-122.4")), id="san-francisco-outside-area"),
    ],
)
def test_invalid_rows_are_dropped_without_failing_the_job(bronze_df, bad_row):
    """Under ANSI mode a plain cast would raise; try_cast must turn these into drops."""
    out = clean_positions(bronze_df(bronze_row(), bad_row), AREA)
    assert out.count() == 1


def test_duplicate_reports_are_collapsed(bronze_df):
    out = clean_positions(bronze_df(bronze_row(), bronze_row(), bronze_row(ts="2021-01-01T08:01:00")), AREA)
    assert out.count() == 2


def test_output_matches_expected_dataframe(spark, bronze_df):
    """Whole-frame comparison with chispa: catches unexpected columns or type drift."""
    actual = clean_positions(bronze_df(bronze_row(sog="0.1", cog="201.3", heading="511")), AREA).select(
        "mmsi", "base_date_time", "latitude", "longitude", "sog", "cog", "heading"
    )
    expected = spark.createDataFrame(
        [(366772990, datetime(2021, 1, 1, 8, 0), 47.6025, -122.3404, 0.1, 201.3, None)],
        "mmsi bigint, base_date_time timestamp, latitude double, longitude double, "
        "sog double, cog double, heading double",
    )
    assert_df_equality(actual, expected, ignore_nullable=True)


# --- WSF fleet and position spikes -------------------------------------------

T0 = datetime(2025, 1, 14, 8, 0)
FAR = (47.3, -122.5)  # ~34 km south of Seattle


@pytest.fixture
def positions(spark):
    """Typed positions from (mmsi, minutes after T0, (lat, lon)) tuples."""

    def _make(*points):
        rows = [(m, T0 + timedelta(minutes=minute), lat, lon, "AIS NAME") for m, minute, (lat, lon) in points]
        return spark.createDataFrame(
            rows, "mmsi bigint, base_date_time timestamp, latitude double, longitude double, vessel_name string"
        )

    return _make


@pytest.fixture
def fleet(spark):
    return spark.createDataFrame(
        [(KALEETAN, "Kaleetan", "Super")], "mmsi bigint, vessel_name string, vessel_class string"
    )


def at_seattle(north_m=0.0):
    return (47.6025 + north_m / 111_195, -122.3404)


def minutes_kept(df):
    times = sorted(r.base_date_time for r in df.collect())
    return [int((t - T0).total_seconds() // 60) for t in times]


def test_a_lone_position_far_off_the_track_is_dropped(positions):
    """The ghosting seen in 2025: one report 34 km away, one minute between normal ones."""
    track = positions((KALEETAN, 0, at_seattle()), (KALEETAN, 1, FAR), (KALEETAN, 2, at_seattle(50)))
    assert minutes_kept(drop_position_spikes(track, MAX_KNOTS)) == [0, 2]


def test_a_vessel_under_way_is_kept(positions):
    """400 m a minute is about 13 knots."""
    track = positions(*[(KALEETAN, m, at_seattle(400 * m)) for m in range(5)])
    assert minutes_kept(drop_position_spikes(track, MAX_KNOTS)) == [0, 1, 2, 3, 4]


def test_a_jump_to_where_the_vessel_then_stays_is_kept(positions):
    """Only the arrival is fast, not the departure: the vessel is really there. Not a spike."""
    track = positions((KALEETAN, 0, at_seattle()), (KALEETAN, 1, FAR), (KALEETAN, 2, FAR))
    assert minutes_kept(drop_position_spikes(track, MAX_KNOTS)) == [0, 1, 2]


def test_a_far_position_after_a_long_gap_is_kept(positions):
    """34 km in two hours is 9 knots: a coverage gap, not a bad report."""
    track = positions((KALEETAN, 0, at_seattle()), (KALEETAN, 120, FAR), (KALEETAN, 240, at_seattle()))
    assert minutes_kept(drop_position_spikes(track, MAX_KNOTS)) == [0, 120, 240]


def test_the_first_and_last_positions_are_kept(positions):
    """With one neighbour only, a position cannot be judged a spike."""
    track = positions((KALEETAN, 0, FAR), (KALEETAN, 1, at_seattle()), (KALEETAN, 2, at_seattle()), (KALEETAN, 3, FAR))
    assert minutes_kept(drop_position_spikes(track, MAX_KNOTS)) == [0, 1, 2, 3]


def test_vessels_are_judged_on_their_own_track(positions):
    """Two ferries far apart, reporting in turn, are not spikes of each other."""
    other = 366772750
    track = positions(
        (KALEETAN, 0, at_seattle()),
        (other, 1, FAR),
        (KALEETAN, 2, at_seattle()),
        (other, 3, FAR),
        (KALEETAN, 4, at_seattle()),
    )
    assert drop_position_spikes(track, MAX_KNOTS).count() == 5


def test_keep_fleet_drops_other_vessels_and_names_from_the_list(positions, fleet):
    """Other passenger vessels use the same docks; the fleet list decides what is WSF."""
    out = keep_fleet(positions((KALEETAN, 0, at_seattle()), (367000000, 0, at_seattle())), fleet).collect()
    assert [(r.mmsi, r.vessel_name, r.vessel_class) for r in out] == [(KALEETAN, "Kaleetan", "Super")]


def test_wsf_positions_from_bronze(bronze_df, fleet):
    """Clean, keep the fleet, drop the spike: two good Kaleetan reports out of four rows."""
    bronze = bronze_df(
        bronze_row(ts="2025-01-14 08:00:00"),
        bronze_row(ts="2025-01-14 08:01:00", lat_lon=("47.3", "-122.5")),
        bronze_row(ts="2025-01-14 08:02:00"),
        bronze_row(mmsi="367000000", ts="2025-01-14 08:00:00"),
    )
    out = wsf_positions(bronze, fleet, AREA, MAX_KNOTS)
    assert sorted(r.base_date_time.minute for r in out.collect()) == [0, 2]
    assert set(out.columns) >= {"mmsi", "base_date_time", "latitude", "longitude", "vessel_name", "vessel_class"}
