"""Fixtures for offline tests: a local Spark session and test data helpers."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _ensure_java_home() -> None:
    """
    Point Spark at Homebrew's keg-only JDK when JAVA_HOME isn't set.

    `java` on PATH is not checked: on macOS /usr/bin/java is a stub that
    exists even when no JDK is installed.
    """
    if os.environ.get("JAVA_HOME"):
        return
    for candidate in ("/opt/homebrew/opt/openjdk@17", "/usr/local/opt/openjdk@17"):
        if Path(candidate, "bin", "java").exists():
            os.environ["JAVA_HOME"] = candidate
            return


@pytest.fixture(scope="session")
def spark():
    """
    One local SparkSession for the whole test run (startup costs ~3 s).

    Settings mirror Databricks serverless where it matters for correctness
    (ANSI mode, UTC session time zone) and are shrunk for speed elsewhere
    (1 shuffle partition, no UI).
    """
    _ensure_java_home()
    # NOAA timestamps are UTC and Databricks runs in UTC. collect() converts
    # timestamps to the *Python process* time zone, so pin it too — otherwise
    # results depend on the laptop's locale (09:00 instead of 08:00 in CET).
    os.environ["TZ"] = "UTC"
    time.tzset()
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("ferry_lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def fixture_text():
    """Read a file from tests/fixtures as text."""

    def _read(name: str) -> str:
        return (FIXTURES / name).read_text()

    return _read
