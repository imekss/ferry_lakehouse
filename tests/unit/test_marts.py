"""Gold daily tables: per route, per vessel, data quality."""

from datetime import date, datetime

import pytest

from ferry_lakehouse.transforms.marts import (
    complete_service_days,
    crossing_delays,
    data_quality_daily,
    route_daily,
    vessel_daily,
)

JAN = {d: date(2025, 1, d) for d in range(1, 8)}
KALEETAN, YAKIMA = 366772990, 366772750
SEA_BAIN = "Seattle / Bainbridge Island"


@pytest.fixture
def loaded(spark):
    """UTC days present in bronze."""

    def _make(*days):
        return spark.createDataFrame([(d,) for d in days], "ais_date date")

    return _make


@pytest.fixture
def trips(spark):
    """Gold trips from (mmsi, route, departed_at UTC, duration_minutes, service_date) tuples."""

    def _make(*rows):
        data = [(m, r, t, d, 10.0, sd) for m, r, t, d, sd in rows]
        schema = (
            "mmsi bigint, route string, departed_at timestamp, duration_minutes double, "
            "distance_km double, service_date date"
        )
        return spark.createDataFrame(data, schema)

    return _make


def test_complete_service_days_need_the_next_utc_day(loaded):
    """Service day d ends at 3 a.m. Pacific on d + 1, in UTC day d + 1."""
    days = complete_service_days(loaded(JAN[1], JAN[2], JAN[3], JAN[5])).collect()
    assert sorted(r.service_date for r in days) == [JAN[1], JAN[2]]


class TestRouteDaily:
    def test_counts_trips_vessels_and_crossing_times(self, trips, loaded):
        out = route_daily(
            trips(
                (KALEETAN, SEA_BAIN, datetime(2025, 1, 2, 14, 0), 30.0, JAN[2]),  # 06:00 Pacific
                (KALEETAN, SEA_BAIN, datetime(2025, 1, 2, 15, 0), 32.0, JAN[2]),
                (YAKIMA, SEA_BAIN, datetime(2025, 1, 3, 9, 30), 34.0, JAN[2]),  # 01:30 Pacific, same service day
            ),
            loaded(JAN[1], JAN[2], JAN[3]),
        ).collect()

        assert len(out) == 1
        row = out[0]
        assert (row.service_date, row.route, row.trips, row.vessels) == (JAN[2], SEA_BAIN, 3, 2)
        assert row.avg_duration_minutes == 32.0
        assert row.first_departure_pacific == datetime(2025, 1, 2, 6, 0)
        assert row.last_departure_pacific == datetime(2025, 1, 3, 1, 30)

    def test_leaves_out_trips_with_no_route(self, trips, loaded):
        out = route_daily(trips((KALEETAN, None, datetime(2025, 1, 2, 14), 90.0, JAN[2])), loaded(JAN[2], JAN[3]))
        assert out.count() == 0

    def test_leaves_out_incomplete_service_days(self, trips, loaded):
        """The last loaded day is only half a service day: it would look like a drop in traffic."""
        out = route_daily(trips((KALEETAN, SEA_BAIN, datetime(2025, 1, 3, 14), 30.0, JAN[3])), loaded(JAN[2], JAN[3]))
        assert out.count() == 0


class TestVesselDaily:
    @pytest.fixture
    def positions(self, spark):
        def _make(*rows):
            data = [(m, n, "Super", t) for m, n, t in rows]
            return spark.createDataFrame(
                data, "mmsi bigint, vessel_name string, vessel_class string, base_date_time timestamp"
            )

        return _make

    def test_a_vessel_that_sails(self, positions, trips, loaded):
        out = vessel_daily(
            positions(
                (KALEETAN, "Kaleetan", datetime(2025, 1, 2, 14)), (KALEETAN, "Kaleetan", datetime(2025, 1, 2, 15))
            ),
            trips(
                (KALEETAN, SEA_BAIN, datetime(2025, 1, 2, 14, 0), 30.0, JAN[2]),
                (KALEETAN, SEA_BAIN, datetime(2025, 1, 2, 15, 0), 32.0, JAN[2]),
                (KALEETAN, "Seattle / Bremerton", datetime(2025, 1, 2, 16, 0), 55.0, JAN[2]),
            ),
            loaded(JAN[2], JAN[3]),
        ).collect()

        assert len(out) == 1
        row = out[0]
        assert (row.vessel_name, row.positions, row.trips, row.main_route) == ("Kaleetan", 2, 3, SEA_BAIN)
        assert (row.sailing_minutes, row.distance_km) == (117.0, 30.0)

    def test_a_vessel_that_reports_but_does_not_sail(self, positions, trips, loaded):
        """At the maintenance yard or laid up: a row with no trips, not a missing row."""
        out = vessel_daily(
            positions((YAKIMA, "Yakima", datetime(2025, 1, 2, 20))),
            trips((KALEETAN, SEA_BAIN, datetime(2025, 1, 2, 14), 30.0, JAN[2])),
            loaded(JAN[2], JAN[3]),
        ).collect()

        assert [(r.vessel_name, r.positions, r.trips, r.sailing_minutes, r.main_route) for r in out] == [
            ("Yakima", 1, 0, 0.0, None)
        ]


def test_data_quality_daily(spark):
    bronze = spark.createDataFrame(
        [
            (JAN[1], str(KALEETAN)),
            (JAN[1], str(KALEETAN)),
            (JAN[1], str(KALEETAN)),
            (JAN[1], "367000000"),  # a water taxi
            (JAN[1], "not-a-number"),
            (JAN[2], "367000000"),  # no ferry at all that day
        ],
        "ais_date date, mmsi string",
    )
    vessels = spark.createDataFrame([(KALEETAN,), (YAKIMA,)], "mmsi bigint")
    positions = spark.createDataFrame([(JAN[1], KALEETAN), (JAN[1], KALEETAN)], "ais_date date, mmsi bigint")

    out = {r.ais_date: r for r in data_quality_daily(bronze, vessels, positions).collect()}

    jan1 = out[JAN[1]]
    assert (jan1.bronze_rows, jan1.fleet_bronze_rows, jan1.wsf_positions, jan1.vessels_reporting) == (5, 3, 2, 1)
    assert jan1.fleet_rows_kept_pct == 66.67
    jan2 = out[JAN[2]]
    assert (jan2.bronze_rows, jan2.fleet_bronze_rows, jan2.wsf_positions, jan2.fleet_rows_kept_pct) == (1, 0, 0, None)


class TestCrossingDelays:
    SEA, BAIN = 7, 3

    @pytest.fixture
    def legs(self, spark):
        """Gold trips from (from_terminal_id, to_terminal_id, departed_at UTC, duration_minutes, service_date)."""

        def _make(*rows, route=SEA_BAIN):
            names = {self.SEA: "Seattle", self.BAIN: "Bainbridge Island"}
            data = [(KALEETAN, "Kaleetan", route, f, names[f], t, names[t], dep, d, sd) for f, t, dep, d, sd in rows]
            schema = (
                "mmsi bigint, vessel_name string, route string, from_terminal_id int, from_terminal_name string, "
                "to_terminal_id int, to_terminal_name string, departed_at timestamp, duration_minutes double, "
                "service_date date"
            )
            return spark.createDataFrame(data, schema)

        return _make

    def test_compares_each_crossing_with_the_median_of_its_leg(self, legs, loaded):
        out = crossing_delays(
            legs(
                (self.SEA, self.BAIN, datetime(2025, 1, 2, 14, 0), 30.0, JAN[2]),  # 06:00 Pacific
                (self.SEA, self.BAIN, datetime(2025, 1, 2, 16, 0), 31.0, JAN[2]),
                (self.SEA, self.BAIN, datetime(2025, 1, 2, 18, 0), 38.0, JAN[2]),
            ),
            loaded(JAN[2], JAN[3]),
            slow_after_minutes=5.0,
        ).collect()

        by_time = sorted(out, key=lambda r: r.departed_at)
        assert [r.usual_minutes for r in by_time] == [31.0, 31.0, 31.0]
        assert [r.minutes_over_usual for r in by_time] == [-1.0, 0.0, 7.0]
        assert [r.is_slow for r in by_time] == [False, False, True]
        assert by_time[0].departure_hour_pacific == 6

    def test_each_direction_is_its_own_leg(self, legs, loaded):
        """Seattle to Bainbridge and back can have different usual times."""
        out = crossing_delays(
            legs(
                (self.SEA, self.BAIN, datetime(2025, 1, 2, 14), 30.0, JAN[2]),
                (self.BAIN, self.SEA, datetime(2025, 1, 2, 15), 40.0, JAN[2]),
            ),
            loaded(JAN[2], JAN[3]),
            slow_after_minutes=5.0,
        ).collect()
        assert sorted(r.minutes_over_usual for r in out) == [0.0, 0.0]

    def test_leaves_out_crossings_with_no_route_and_incomplete_days(self, legs, loaded):
        no_route = legs((self.SEA, self.BAIN, datetime(2025, 1, 2, 14), 30.0, JAN[2]), route=None)
        last_day = legs((self.SEA, self.BAIN, datetime(2025, 1, 3, 14), 30.0, JAN[3]))
        assert crossing_delays(no_route, loaded(JAN[2], JAN[3]), 5.0).count() == 0
        assert crossing_delays(last_day, loaded(JAN[2], JAN[3]), 5.0).count() == 0
