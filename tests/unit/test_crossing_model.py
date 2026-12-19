"""The crossing-time models: features, no leaks from the test months, and a signal they can find."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

from ferry_lakehouse.jobs.train_crossing_model import metric_name, parse_args, predictions_frame, report_rows
from ferry_lakehouse.ml import crossing_model as cm

TEST_FROM = date(2025, 10, 1)


def crossing(day, hour, vessel="Kittitas", minutes=20.0, leg=("Fauntleroy", "Vashon Island"), mmsi=1, wind_dir=0.0):
    return {
        "service_date": pd.Timestamp(day),
        "departed_at": pd.Timestamp(day) + pd.Timedelta(hours=hour + 8),
        "route": "Fauntleroy / Vashon / Southworth",
        "from_terminal_name": leg[0],
        "to_terminal_name": leg[1],
        "mmsi": mmsi,
        "vessel_name": vessel,
        "departure_hour_pacific": hour,
        "duration_minutes": minutes,
        "wind_kn": 10.0,
        "gust_kn": 15.0,
        "wind_direction_deg": wind_dir,
        "precipitation_mm": 0.0,
    }


class TestPrepare:
    def test_the_usual_time_comes_from_the_training_months_only(self):
        df = cm.prepare(
            pd.DataFrame(
                [crossing("2025-09-01", 8, minutes=20.0), crossing("2025-09-02", 8, minutes=22.0)]
                + [crossing("2025-10-02", 8, minutes=60.0)]  # a test-month crossing must not move the usual time
            ),
            TEST_FROM,
        )
        assert set(df["baseline_minutes"]) == {21.0}
        assert df["minutes_over"].tolist() == [-1.0, 1.0, 39.0]
        assert df["is_slow"].tolist() == [False, False, True]

    def test_a_leg_never_sailed_in_training_is_dropped(self):
        df = cm.prepare(
            pd.DataFrame([crossing("2025-09-01", 8), crossing("2025-10-02", 8, leg=("Shaw Island", "Lopez Island"))]),
            TEST_FROM,
        )
        assert df["leg"].tolist() == ["Fauntleroy > Vashon Island"]

    def test_the_previous_crossing_is_the_same_ferrys_earlier_that_day(self):
        df = cm.prepare(
            pd.DataFrame(
                [
                    crossing("2025-09-01", 8, minutes=20.0, mmsi=1),
                    crossing("2025-09-01", 9, minutes=30.0, mmsi=2, vessel="Issaquah"),  # another ferry
                    crossing("2025-09-01", 10, minutes=26.0, mmsi=1),
                    crossing("2025-09-02", 8, minutes=20.0, mmsi=1),  # a new service day
                ]
            ),
            TEST_FROM,
        )
        ferry_1 = df[df["mmsi"] == 1]
        assert np.isnan(ferry_1["previous_minutes_over"].iloc[0])
        assert ferry_1["previous_minutes_over"].iloc[1] == 20.0 - 23.0  # baseline: median of 20, 30, 26, 20
        assert np.isnan(ferry_1["previous_minutes_over"].iloc[2])

    def test_wind_direction_becomes_north_and_east_parts(self):
        df = cm.prepare(pd.DataFrame([crossing("2025-09-01", 8, wind_dir=90.0)]), TEST_FROM)
        assert df["wind_from_east_kn"].iloc[0] == pytest.approx(10.0)
        assert df["wind_from_north_kn"].iloc[0] == pytest.approx(0.0, abs=1e-9)


@pytest.fixture(scope="module")
def synthetic():
    """A year in which one ferry, Hiyu, is 8 minutes slow on every crossing; the others vary by a minute."""
    rng = np.random.default_rng(0)
    rows = []
    for day in pd.date_range("2025-01-01", "2025-12-31", freq="3D"):
        for hour in range(6, 22):
            vessel, mmsi = ("Hiyu", 2) if hour % 4 == 0 else ("Kittitas", 1)
            minutes = 20.0 + rng.normal(0, 1) + (8.0 if vessel == "Hiyu" else 0.0)
            rows.append(crossing(day.date().isoformat(), hour, vessel=vessel, minutes=minutes, mmsi=mmsi))
    df = cm.prepare(pd.DataFrame(rows), TEST_FROM)
    train, test = cm.split(df, TEST_FROM)
    models = cm.fit(train)
    return models, train, test


def test_the_split_is_by_date(synthetic):
    _, train, test = synthetic
    assert train["service_date"].max() < pd.Timestamp(TEST_FROM) <= test["service_date"].min()


def test_the_models_find_the_slow_ferry_and_beat_the_usual_time(synthetic):
    models, _, test = synthetic
    scores = cm.evaluate(cm.predict(models, test))
    assert scores["mae_model"] < scores["mae_baseline"] / 2
    assert scores["auc"] > 0.95
    assert scores["slow_rate_riskiest_tenth"] > scores["slow_rate"]
    assert 0.0 < scores["brier"] < scores["slow_rate"]
    worth = cm.importance(models, test)
    assert set(worth) == set(cm.FEATURE_GROUPS)
    assert max(worth, key=worth.get) in {"Ferry", "Hour of departure"}  # both identify Hiyu here
    assert abs(worth["Weather"]) < 0.02  # the weather is the same every day here


def test_without_weather_trains_again_on_the_other_features(synthetic):
    _, train, test = synthetic
    scores = cm.without_weather(train, test)
    assert set(scores) == {
        "mae_model_without_weather",
        "auc_without_weather",
        "slow_rate_riskiest_tenth_without_weather",
    }
    assert scores["auc_without_weather"] > 0.95  # the ferry is still there to find


def test_an_unknown_ferry_still_gets_a_prediction(synthetic):
    models, _, test = synthetic
    stranger = test.head(1).assign(vessel_name="Brand New")
    out = cm.predict(models, stranger)
    assert out["predicted_minutes"].notna().all()
    assert 0.0 <= out["slow_probability"].iloc[0] <= 1.0


def test_the_report_has_scores_and_feature_groups():
    rows = report_rows({"auc": 0.8}, {"Ferry": 0.05})
    assert rows.values.tolist() == [["score", "auc", 0.8], ["feature", "Ferry", 0.05]]


def test_metric_names_are_safe_for_mlflow():
    assert metric_name("importance", "The ferry's previous crossing") == "importance_the_ferry_s_previous_crossing"


def test_predictions_keep_the_gold_types(spark, synthetic):
    """pandas turns the service date into a timestamp; the table must hold a DATE like the gold tables."""
    models, _, test = synthetic
    out = predictions_frame(spark, cm.predict(models, test.head(3)))
    types = dict(out.dtypes)
    assert (types["service_date"], types["departure_hour_pacific"], types["is_slow"]) == ("date", "int", "boolean")
    assert out.collect()[0].service_date == test["service_date"].iloc[0].date()


def test_the_job_needs_a_test_date():
    with pytest.raises(SystemExit):
        parse_args(["--catalog", "c", "--gold-schema", "gold"])
