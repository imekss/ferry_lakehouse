"""
Predict how long a crossing will take, and how likely it is to be slow, at the
moment it leaves.

The features: the leg, the ferry, the hour and weekday, and how the ferry's
previous crossing that day went, all known when it leaves; and the weather of
the hour it leaves in, from the archive (live, that would be a forecast an
hour ahead). Two
gradient-boosted tree models use them: one predicts the minutes over the
leg's usual time, the other the chance of a slow crossing (5 minutes or more
over).

The usual time of a leg is the median of the training months only, so nothing
from the test months leaks into it. Models are trained on the months before
``test_from`` and judged on the months after: the question is whether last
spring and summer predict the autumn, not how well the model remembers.

Plain pandas and scikit-learn: unit tested offline. The job
``ferry_lakehouse.jobs.train_crossing_model`` reads gold and writes the results.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.metrics import average_precision_score, brier_score_loss, mean_absolute_error, roc_auc_score

SLOW_CROSSING_MINUTES = 5.0  # as in transforms.marts: 5 minutes or more over the usual time

CATEGORICAL = ["leg", "vessel_name"]
WEATHER = ["wind_kn", "gust_kn", "precipitation_mm", "wind_from_north_kn", "wind_from_east_kn"]
FEATURES = ["leg", "vessel_name", "departure_hour_pacific", "weekday", *WEATHER, "previous_minutes_over"]

# What the report weighs, with readable names. The weather columns overlap
# (gusts follow the wind; the north and east parts are the wind again), so
# they are weighed together: shuffled one at a time, each would look useless
# while the others stand in for it.
FEATURE_GROUPS = {
    "Leg": ["leg"],
    "Ferry": ["vessel_name"],
    "Hour of departure": ["departure_hour_pacific"],
    "Day of the week": ["weekday"],
    "Weather": WEATHER,
    "The ferry's previous crossing": ["previous_minutes_over"],
}


def prepare(crossings: pd.DataFrame, test_from: date) -> pd.DataFrame:
    """
    The crossings with the model's features, the leg's usual time
    (``baseline_minutes``, from the months before ``test_from``) and the
    targets. Crossings on a leg never sailed before ``test_from`` are dropped:
    there is no usual time to compare them with.
    """
    df = crossings.sort_values("departed_at").reset_index(drop=True).copy()
    df["service_date"] = pd.to_datetime(df["service_date"])
    df["leg"] = df["from_terminal_name"] + " > " + df["to_terminal_name"]
    df["weekday"] = df["service_date"].dt.day_of_week
    # Wind direction is where the wind comes from, in degrees: 0 north, 90 east.
    direction = np.deg2rad(df["wind_direction_deg"])
    df["wind_from_north_kn"] = df["wind_kn"] * np.cos(direction)
    df["wind_from_east_kn"] = df["wind_kn"] * np.sin(direction)

    in_training = df["service_date"] < pd.Timestamp(test_from)
    usual = df[in_training].groupby("leg")["duration_minutes"].median()
    df["baseline_minutes"] = df["leg"].map(usual)
    df = df[df["baseline_minutes"].notna()].copy()

    df["minutes_over"] = df["duration_minutes"] - df["baseline_minutes"]
    df["is_slow"] = df["minutes_over"] >= SLOW_CROSSING_MINUTES
    # Known when the ferry leaves: its previous crossing that service day had arrived.
    df["previous_minutes_over"] = df.groupby(["mmsi", "service_date"])["minutes_over"].shift(1)
    return df


def split(df: pd.DataFrame, test_from: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Training months (before ``test_from``) and test months (from it)."""
    in_training = df["service_date"] < pd.Timestamp(test_from)
    return df[in_training], df[~in_training]


@dataclass
class CrossingModels:
    minutes: HistGradientBoostingRegressor
    slow: HistGradientBoostingClassifier
    categories: dict[str, pd.Index]
    columns: list[str]

    def features(self, df: pd.DataFrame) -> pd.DataFrame:
        """The feature matrix, with categories fixed to those seen in training (others become missing)."""
        x = df[self.columns].copy()
        for column in CATEGORICAL:
            if column in x:
                x[column] = pd.Categorical(x[column], categories=self.categories[column])
        return x


def fit(train: pd.DataFrame, seed: int = 0, columns: list[str] | None = None) -> CrossingModels:
    """Train both models on the training months, on ``columns`` (all the features by default)."""
    categories = {c: pd.Index(sorted(train[c].dropna().unique())) for c in CATEGORICAL}
    models = CrossingModels(
        minutes=HistGradientBoostingRegressor(
            loss="absolute_error",
            max_iter=300,
            learning_rate=0.05,
            categorical_features="from_dtype",
            random_state=seed,
        ),
        slow=HistGradientBoostingClassifier(
            max_iter=300, learning_rate=0.05, categorical_features="from_dtype", random_state=seed
        ),
        categories=categories,
        columns=list(columns or FEATURES),
    )
    x = models.features(train)
    models.minutes.fit(x, train["minutes_over"])
    models.slow.fit(x, train["is_slow"])
    return models


def predict(models: CrossingModels, df: pd.DataFrame) -> pd.DataFrame:
    """``df`` with ``predicted_minutes`` (the whole crossing) and ``slow_probability``."""
    x = models.features(df)
    out = df.copy()
    out["predicted_minutes"] = out["baseline_minutes"] + models.minutes.predict(x)
    out["slow_probability"] = models.slow.predict_proba(x)[:, 1]
    return out


def evaluate(predicted: pd.DataFrame) -> dict[str, float]:
    """
    How the predictions did on the test months, against the leg's usual time:

    - ``mae_baseline`` / ``mae_model``: average error in minutes, usual time
      against the model.
    - ``auc``: the chance that a slow crossing gets a higher risk than one that
      is not (0.5 is guessing, 1 is perfect).
    - ``slow_rate`` / ``slow_rate_riskiest_tenth``: the share of slow
      crossings overall, and among the tenth the model found riskiest.
    - ``mean_predicted_risk`` and ``brier``: whether the risks are right on
      average, not only in order (``brier`` is the mean squared error of the
      risk; lower is better).
    """
    riskiest = predicted.nlargest(max(1, len(predicted) // 10), "slow_probability")
    return {
        "crossings": float(len(predicted)),
        "mae_baseline": mean_absolute_error(predicted["duration_minutes"], predicted["baseline_minutes"]),
        "mae_model": mean_absolute_error(predicted["duration_minutes"], predicted["predicted_minutes"]),
        "auc": roc_auc_score(predicted["is_slow"], predicted["slow_probability"]),
        "average_precision": average_precision_score(predicted["is_slow"], predicted["slow_probability"]),
        "slow_rate": float(predicted["is_slow"].mean()),
        "slow_rate_riskiest_tenth": float(riskiest["is_slow"].mean()),
        "mean_predicted_risk": float(predicted["slow_probability"].mean()),
        "brier": brier_score_loss(predicted["is_slow"], predicted["slow_probability"]),
    }


def importance(models: CrossingModels, test: pd.DataFrame, seed: int = 0, repeats: int = 3) -> dict[str, float]:
    """
    What each group of features is worth to the slow-crossing model on the
    test months: how much the AUC drops when the group's columns are shuffled
    together, averaged over ``repeats`` shuffles.
    """
    rng = np.random.default_rng(seed)
    x = models.features(test)
    y = test["is_slow"].to_numpy()
    full = roc_auc_score(y, models.slow.predict_proba(x)[:, 1])
    worth = {}
    for label, columns in FEATURE_GROUPS.items():
        drops = []
        for _ in range(repeats):
            shuffled = x.copy()
            order = rng.permutation(len(x))
            for column in columns:
                shuffled[column] = x[column].iloc[order].to_numpy()
            drops.append(full - roc_auc_score(y, models.slow.predict_proba(shuffled)[:, 1]))
        worth[label] = round(float(np.mean(drops)), 4)
    return worth


def without_weather(train: pd.DataFrame, test: pd.DataFrame, seed: int = 0) -> dict[str, float]:
    """
    The scores of the same models trained without the weather: the plainest
    test of what the weather adds.
    """
    columns = [c for c in FEATURES if c not in WEATHER]
    scores = evaluate(predict(fit(train, seed, columns), test))
    return {f"{name}_without_weather": scores[name] for name in ("mae_model", "auc", "slow_rate_riskiest_tenth")}
