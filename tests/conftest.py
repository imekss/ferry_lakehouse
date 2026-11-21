"""Root pytest config.

Integration tests need Databricks Connect, which lives in a separate uv
dependency group (it conflicts with plain pyspark). When it isn't installed,
don't even import tests/integration — otherwise `pytest .` (e.g. from the IDE)
errors at collection instead of just running the offline tests.
"""

import importlib.util


def _has_databricks_connect() -> bool:
    try:
        return importlib.util.find_spec("databricks.connect") is not None
    except ModuleNotFoundError:  # parent package `databricks` not installed at all
        return False


collect_ignore_glob = [] if _has_databricks_connect() else ["integration/*"]
