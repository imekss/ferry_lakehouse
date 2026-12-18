"""The backfill job's entry point: arguments, which days it loads, dry run. No network."""

import argparse
from datetime import date

import pytest

from ferry_lakehouse.jobs.load_noaa import days_to_load, existing_days, main, parse_args

JAN = [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)]
WHERE = ("--catalog", "ferrylakehouse", "--bronze-schema", "dev_dgn_ousmane_bronze")


class TestParseArgs:
    def test_job_parameters_arrive_as_strings(self):
        args = parse_args(
            [
                *WHERE,
                *("--start-date", "2024-01-01", "--end-date", "2024-01-03"),
                *("--replace-existing", "True", "--dry-run", "false"),
            ]
        )
        assert (args.start_date, args.end_date) == (date(2024, 1, 1), date(2024, 1, 3))
        assert args.replace_existing is True
        assert args.dry_run is False

    def test_defaults_never_replace_and_really_load(self):
        args = parse_args([*WHERE, "--start-date", "2024-01-01", "--end-date", "2024-01-01"])
        assert args.replace_existing is False
        assert args.dry_run is False

    def test_rejects_a_flag_that_is_not_true_or_false(self):
        with pytest.raises(SystemExit):
            parse_args([*WHERE, "--start-date", "2024-01-01", "--end-date", "2024-01-01", "--replace-existing", "yes"])

    def test_catalog_and_schema_are_required(self):
        """No default schema: a job without one must not guess where to write."""
        with pytest.raises(SystemExit):
            parse_args(["--start-date", "2024-01-01", "--end-date", "2024-01-01"])

    def test_dates_are_required(self):
        with pytest.raises(SystemExit):
            parse_args([])

    def test_flag_error_names_the_value(self):
        from ferry_lakehouse.jobs.load_noaa import _flag

        with pytest.raises(argparse.ArgumentTypeError, match="'1'"):
            _flag("1")


class TestDaysToLoad:
    def test_days_already_in_bronze_are_skipped(self):
        assert days_to_load(JAN, existing={date(2024, 1, 2)}, replace_existing=False) == [
            date(2024, 1, 1),
            date(2024, 1, 3),
        ]

    def test_replace_existing_loads_every_requested_day(self):
        assert days_to_load(JAN, existing=set(JAN), replace_existing=True) == JAN

    def test_nothing_to_do_when_every_day_is_loaded(self):
        assert days_to_load(JAN, existing=set(JAN), replace_existing=False) == []


def test_existing_days_reads_only_the_requested_range(spark):
    spark.createDataFrame([(d,) for d in [date(2023, 12, 31), *JAN[:2]]], "ais_date date").createOrReplaceTempView(
        "loaded_days"
    )
    assert existing_days(spark, "loaded_days", date(2024, 1, 1), date(2024, 1, 3)) == set(JAN[:2])


def test_existing_days_is_empty_before_the_first_load(spark):
    assert existing_days(spark, "spark_catalog.default.no_such_table", date(2024, 1, 1), date(2024, 1, 3)) == set()


def test_dry_run_reports_the_plan_and_loads_nothing(spark, capsys):
    """Runs the real entry point on local Spark; with dry_run it must stop before any download."""
    main(
        [
            *("--catalog", "spark_catalog", "--bronze-schema", "default"),
            *("--start-date", "2024-01-01", "--end-date", "2024-01-03", "--dry-run", "true"),
        ]
    )
    out = capsys.readouterr().out
    assert "spark_catalog.default.bronze_ais_positions" in out
    assert "to load    3 days (dry run, nothing loaded)" in out
