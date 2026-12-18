"""Weather in silver and gold: typing, the hour of a crossing, the weather of a service day."""

from datetime import date, datetime

import pytest

from ferry_lakehouse.transforms.weather import crossing_weather, route_weather_daily, weather_hourly

BAIN = "Seattle / Bainbridge Island"
PT = "Port Townsend / Coupeville"


@pytest.fixture
def weather(spark):
    """Silver weather from (route, hour_utc, wind_kn, gust_kn, precipitation_mm)."""

    def _make(*rows):
        data = [(r, h, w, g, 180.0, p) for r, h, w, g, p in rows]
        schema = (
            "route string, hour_utc timestamp, wind_kn double, gust_kn double, "
            "wind_direction_deg double, precipitation_mm double"
        )
        return spark.createDataFrame(data, schema)

    return _make


def test_weather_hourly_types_the_hour_and_keeps_the_latest_load(spark):
    schema = (
        "route string, time_utc string, wind_speed_10m double, wind_gusts_10m double, wind_direction_10m double, "
        "precipitation double, weather_code double, _ingested_at timestamp"
    )
    bronze = spark.createDataFrame(
        [
            (BAIN, "2025-03-01T14:00", 5.0, 9.0, 180.0, 0.0, 3.0, datetime(2026, 1, 1)),
            (BAIN, "2025-03-01T14:00", 6.0, 11.0, 190.0, 0.2, 3.0, datetime(2026, 2, 1)),  # loaded again later
        ],
        schema,
    )
    rows = weather_hourly(bronze).collect()
    assert len(rows) == 1
    assert rows[0].hour_utc == datetime(2025, 3, 1, 14, 0)
    assert (rows[0].wind_kn, rows[0].gust_kn, rows[0].precipitation_mm) == (6.0, 11.0, 0.2)
    assert "weather_code" not in weather_hourly(bronze).columns


def test_a_crossing_gets_the_weather_of_its_route_in_its_departure_hour(spark, weather):
    delays = spark.createDataFrame(
        [(BAIN, datetime(2025, 3, 1, 14, 50), True), (PT, datetime(2025, 3, 1, 14, 5), False)],
        "route string, departed_at timestamp, is_slow boolean",
    )
    w = weather(
        (BAIN, datetime(2025, 3, 1, 14), 20.0, 35.0, 1.0),
        (BAIN, datetime(2025, 3, 1, 15), 2.0, 4.0, 0.0),  # the next hour: not this crossing's
        (PT, datetime(2025, 3, 1, 13), 9.0, 12.0, 0.0),  # Port Townsend has no 14:00 value
    )
    out = {r.route: r for r in crossing_weather(delays, w).collect()}
    assert (out[BAIN].wind_kn, out[BAIN].gust_kn) == (20.0, 35.0)
    assert out[PT].gust_kn is None  # kept, with no weather
    assert len(out) == 2


def test_a_route_day_compares_with_days_like_it_and_reads_its_service_day_hours(spark, weather):
    # Three Mondays in Q1; the storm day ran fewer sailings.
    mondays = [date(2025, 2, 10), date(2025, 2, 17), date(2025, 2, 24)]
    route_daily = spark.createDataFrame(
        [(PT, d, t) for d, t in zip(mondays, [20, 20, 14], strict=True)],
        "route string, service_date date, trips bigint",
    )
    w = weather(
        (PT, datetime(2025, 2, 24, 18), 25.0, 45.0, 2.0),  # 10:00 Pacific on the 24th
        (PT, datetime(2025, 2, 25, 10), 30.0, 50.0, 1.0),  # 02:00 Pacific on the 25th: still service day the 24th
        (PT, datetime(2025, 2, 25, 12), 40.0, 60.0, 5.0),  # 04:00 Pacific: the next service day
    )
    out = {r.service_date: r for r in route_weather_daily(route_daily, w).collect()}
    storm = out[date(2025, 2, 24)]
    assert (storm.trips, storm.usual_trips, storm.pct_of_usual) == (14, 20.0, 70.0)
    assert (storm.max_gust_kn, storm.avg_wind_kn, storm.precipitation_mm) == (50.0, 27.5, 3.0)
    assert out[date(2025, 2, 10)].max_gust_kn is None  # no weather loaded for that day
