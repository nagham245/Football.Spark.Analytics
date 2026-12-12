"""Shared fixtures: a small local Spark session and src/ on the import path."""
import pathlib
import sys

import pytest

SRC = pathlib.Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


def _session():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[1]").appName("tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


@pytest.fixture(scope="module")
def spark():
    # Module scope + getOrCreate: the original test_ml.py / test_sql.py stop the active
    # session in their own fixtures, so later modules must be able to start a new one.
    yield _session()
