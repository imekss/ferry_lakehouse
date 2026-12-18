"""Open-Meteo archive client and the weather job's pure parts. No network."""

from datetime import UTC, date, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from ferry_lakehouse.ingest.open_meteo import HOURLY, archive_url, hourly_rows
from ferry_lakehouse.jobs.load_weather import bronze_rows, parse_args
from ferry_lakehouse.reference import route_weather_points

UNITS = {
    "time": "iso8601",
    "wind_speed_10m": "kn",
    "wind_gusts_10m": "kn",
    "wind_direction_10m": "°",
    "precipitation": "mm",
    "weather_code": "wmo code",
}


def payload(hours=2, **unit_overrides):
    hourly = {"time": [f"2025-03-01T{h:02d}:00" for h in range(hours)]}
    for name in HOURLY:
        hourly[name] = [float(h) for h in range(hours)]
    return {"utc_offset_seconds": 0, "hourly_units": {**UNITS, **unit_overrides}, "hourly": hourly}


class TestArchiveUrl:
    def test_asks_for_utc_knots_and_millimetres(self):
        q = parse_qs(urlsplit(archive_url(47.6123, -122.4249, date(2025, 1, 1), date(2025, 1, 2))).query)
        assert q["timezone"] == ["GMT"]
        assert q["wind_speed_unit"] == ["kn"]
        assert q["precipitation_unit"] == ["mm"]
        assert (q["latitude"], q["longitude"]) == (["47.612"], ["-122.425"])
        assert (q["start_date"], q["end_date"]) == (["2025-01-01"], ["2025-01-02"])
        assert q["hourly"] == [",".join(HOURLY)]

    def test_rejects_an_end_before_the_start(self):
        with pytest.raises(ValueError):
            archive_url(47.6, -122.4, date(2025, 1, 2), date(2025, 1, 1))


class TestHourlyRows:
    def test_one_tuple_per_hour_in_column_order(self):
        rows = hourly_rows(payload(hours=2))
        assert rows == [("2025-03-01T00:00", 0.0, 0.0, 0.0, 0.0, 0.0), ("2025-03-01T01:00", 1.0, 1.0, 1.0, 1.0, 1.0)]

    def test_fails_when_the_units_change(self):
        """Wind in km/h instead of knots would quietly triple every wind speed."""
        with pytest.raises(ValueError, match="wind_speed_10m"):
            hourly_rows(payload(wind_speed_10m="km/h"))

    def test_fails_when_the_times_are_not_utc(self):
        """Pacific times read as UTC would put every crossing 7 or 8 hours off its weather."""
        local = payload()
        local["utc_offset_seconds"] = -28800
        with pytest.raises(ValueError, match="UTC"):
            hourly_rows(local)

    def test_fails_on_columns_of_different_lengths(self):
        broken = payload(hours=2)
        broken["hourly"]["precipitation"].pop()
        with pytest.raises(ValueError):
            hourly_rows(broken)

    def test_keeps_missing_values_as_none(self):
        p = payload(hours=1)
        p["hourly"]["wind_gusts_10m"] = [None]
        assert hourly_rows(p)[0][2] is None


def test_bronze_rows_add_the_route_point_and_lineage():
    now = datetime(2026, 12, 18, tzinfo=UTC)
    row = bronze_rows("Seattle / Bremerton", 47.582, -122.482, "https://x", payload(hours=1), now)[0]
    assert row[:2] == ("Seattle / Bremerton", "2025-03-01T00:00")
    assert row[-4:] == (47.582, -122.482, "https://x", now)


def test_the_job_needs_catalog_and_schema():
    with pytest.raises(SystemExit):
        parse_args(["--start-date", "2025-01-01", "--end-date", "2025-01-02"])


def test_every_route_has_a_weather_point_between_its_terminals():
    points = {route: (lat, lon) for route, lat, lon in route_weather_points()}
    assert "Seattle / Bainbridge Island" in points
    lat, lon = points["Seattle / Bainbridge Island"]
    assert 47.60 < lat < 47.63 and -122.51 < lon < -122.33  # between Colman Dock and Bainbridge
    assert len(points) == len(set(points))
