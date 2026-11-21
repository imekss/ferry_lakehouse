"""Integration test config: a Spark session on a live workspace via Databricks Connect.

Run with:
    uv run --no-default-groups --group integration pytest tests/integration

These tests only compute on in-memory DataFrames; they never write to a table.
"""

import os
import sys

import pytest
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession


def _enable_fallback_compute() -> None:
    """Use serverless compute when no cluster is configured."""
    conf = WorkspaceClient().config
    if conf.serverless_compute_id or conf.cluster_id or os.environ.get("SPARK_REMOTE"):
        return
    print("no compute specified, falling back to serverless compute", file=sys.stderr)
    os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    _enable_fallback_compute()
    builder = DatabricksSession.builder
    # Fails fast if the local databricks-connect version doesn't match the remote runtime.
    if hasattr(builder, "validateSession"):
        builder = builder.validateSession()
    return builder.getOrCreate()
