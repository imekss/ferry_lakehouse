"""Silver cleaning: types, AIS sentinels, validity, area filter, de-duplication."""

from datetime import date, datetime

import pytest
from chispa import assert_df_equality
from pyspark.sql import functions as F

from ferry_lakehouse.config.settings import GeoConfig
from ferry_lakehouse.transforms.bronze import BRONZE_COLUMNS
from ferry_lakehouse.transforms.silver import clean_positions

AREA = GeoConfig().area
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
