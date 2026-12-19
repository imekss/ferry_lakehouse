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


def test_a_crossing_gets_the_weather_of_the_hour_it_departed_in(spark, weather):
    """The archive labels an hour by its end: departing 14:50 reads the row labelled 15:00."""
    delays = spark.createDataFrame(
        [(BAIN, datetime(2025, 3, 1, 14, 50), True), (PT, datetime(2025, 3, 1, 14, 5), False)],
        "route string, departed_at timestamp, is_slow boolean",
    )
    w = weather(
        (BAIN, datetime(2025, 3, 1, 14), 2.0, 4.0, 0.0),  # 13:00 to 14:00: before it left
        (BAIN, datetime(2025, 3, 1, 15), 20.0, 35.0, 1.0),  # 14:00 to 15:00: the hour it left in
        (PT, datetime(2025, 3, 1, 14), 9.0, 12.0, 0.0),  # Port Townsend has no 15:00 row
    )
    out = {r.route: r for r in crossing_weather(delays, w).collect()}
    assert (out[BAIN].wind_kn, out[BAIN].gust_kn, out[BAIN].precipitation_mm) == (20.0, 35.0, 1.0)
    assert out[BAIN].wind_direction_deg == 180.0
    assert out[PT].gust_kn is None  # kept, with no weather
    assert len(out) == 2
    assert "_hour_end" not in crossing_weather(delays, w).columns


def test_a_route_day_compares_with_days_like_it_and_reads_its_service_day_hours(spark, weather):
    # Three Mondays in Q1; the storm day ran fewer sailings.
    mondays = [date(2025, 2, 10), date(2025, 2, 17), date(2025, 2, 24)]
    route_daily = spark.createDataFrame(
        [(PT, d, t) for d, t in zip(mondays, [20, 20, 14], strict=True)],
        "route string, service_date date, trips bigint",
    )
    w = weather(
        (PT, datetime(2025, 2, 24, 18), 25.0, 45.0, 2.0),  # 09:00 to 10:00 Pacific on the 24th
        (PT, datetime(2025, 2, 25, 11), 30.0, 50.0, 1.0),  # 02:00 to 03:00 Pacific: still service day the 24th
        (PT, datetime(2025, 2, 25, 12), 40.0, 60.0, 5.0),  # 03:00 to 04:00 Pacific: the next service day
    )
    out = {r.service_date: r for r in route_weather_daily(route_daily, w).collect()}
    storm = out[date(2025, 2, 24)]
    assert (storm.trips, storm.usual_trips, storm.pct_of_usual) == (14, 20.0, 70.0)
    assert (storm.max_gust_kn, storm.avg_wind_kn, storm.precipitation_mm) == (50.0, 27.5, 3.0)
    assert out[date(2025, 2, 10)].max_gust_kn is None  # no weather loaded for that day


def test_a_route_day_without_any_sailing_is_kept_with_zero(spark, weather):
    """A storm that cancels the whole day must show as 0% of usual, not vanish."""
    days = [date(2025, 2, 10), date(2025, 2, 17), date(2025, 2, 24)]
    route_daily = spark.createDataFrame(
        [(BAIN, d, 44) for d in days] + [(PT, days[0], 20), (PT, days[1], 20)],
        "route string, service_date date, trips bigint",
    )
    out = {(r.route, r.service_date): r for r in route_weather_daily(route_daily, weather()).collect()}
    assert len(out) == 6
    cancelled = out[(PT, days[2])]
    assert (cancelled.trips, cancelled.usual_trips, cancelled.pct_of_usual) == (0, 20.0, 0.0)


def test_usual_sailings_do_not_mix_years(spark, weather):
    route_daily = spark.createDataFrame(
        [(PT, date(2024, 2, 12), 10), (PT, date(2025, 2, 10), 20)], "route string, service_date date, trips bigint"
    )
    out = {r.service_date.year: r.usual_trips for r in route_weather_daily(route_daily, weather()).collect()}
    assert out == {2024: 10.0, 2025: 20.0}
