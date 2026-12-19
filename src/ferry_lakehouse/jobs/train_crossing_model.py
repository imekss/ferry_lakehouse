"""
Train the crossing models and write their test-month predictions to gold.
Entry point of the ``crossing_model`` job (see resources/crossing_model.job.yml).

Reads ``gold_crossing_weather`` (about 150,000 crossings, small enough for
pandas), trains on the months before ``--test-from``, predicts the months
after, and writes:

- ``ml_crossing_predictions``: each test crossing with its usual time, the
  predicted time and the chance it is slow.
- ``ml_crossing_model_report``: the scores against the usual time, and what
  each feature is worth.

Both are replaced on every run. The run, its scores and both models are also
logged to an MLflow experiment when ``--experiment-id`` is given.

The logic is in ``ferry_lakehouse.ml.crossing_model``; this module only wires
it to Spark and MLflow.
"""

from __future__ import annotations

import argparse
from datetime import date

import pandas as pd
from pyspark.sql import SparkSession

from ferry_lakehouse.config.settings import Tables
from ferry_lakehouse.ml import crossing_model as cm

PREDICTIONS_TABLE = "ml_crossing_predictions"
REPORT_TABLE = "ml_crossing_model_report"
PREDICTION_COLUMNS = [
    "service_date",
    "route",
    "from_terminal_name",
    "to_terminal_name",
    "vessel_name",
    "departed_at",
    "departure_hour_pacific",
    "duration_minutes",
    "baseline_minutes",
    "predicted_minutes",
    "is_slow",
    "slow_probability",
]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="train_crossing_model", description="Train the crossing-time models.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--test-from", type=date.fromisoformat, required=True)
    parser.add_argument("--experiment-id", default="")
    return parser.parse_args(argv)


def report_rows(scores: dict[str, float], worth: dict[str, float]) -> pd.DataFrame:
    """One row per score and per feature: (section, name, value)."""
    rows = [("score", name, float(value)) for name, value in scores.items()]
    rows += [("feature", cm.FEATURE_LABELS[name], float(value)) for name, value in worth.items()]
    return pd.DataFrame(rows, columns=["section", "name", "value"])


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    tables = Tables(catalog=args.catalog, bronze_schema="unused", gold_schema=args.gold_schema)
    spark = SparkSession.builder.getOrCreate()

    crossings = spark.read.table(tables.gold("gold_crossing_weather")).toPandas()
    df = cm.prepare(crossings, args.test_from)
    train, test = cm.split(df, args.test_from)
    if train.empty or test.empty:
        raise SystemExit(f"no crossings on one side of {args.test_from}: {len(train)} to train, {len(test)} to test")

    models = cm.fit(train)
    predicted = cm.predict(models, test)
    scores = cm.evaluate(predicted)
    worth = cm.importance(models, test)

    if args.experiment_id:
        _log_to_mlflow(args, models, scores, worth, len(train))

    spark.createDataFrame(predicted[PREDICTION_COLUMNS]).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(tables.gold(PREDICTIONS_TABLE))
    spark.createDataFrame(report_rows(scores, worth)).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(tables.gold(REPORT_TABLE))

    print(f"trained on {len(train)} crossings, tested on {len(test)} from {args.test_from}")
    for name, value in scores.items():
        print(f"  {name}: {value:.3f}")


def _log_to_mlflow(args, models, scores, worth, train_rows) -> None:
    import mlflow
    import mlflow.sklearn

    with mlflow.start_run(experiment_id=args.experiment_id):
        mlflow.log_params({"test_from": args.test_from.isoformat(), "train_rows": train_rows, "features": cm.FEATURES})
        mlflow.log_metrics(scores)
        mlflow.log_metrics({f"importance_{name}": value for name, value in worth.items()})
        mlflow.sklearn.log_model(models.minutes, "minutes_model")
        mlflow.sklearn.log_model(models.slow, "slow_model")


if __name__ == "__main__":
    main()
