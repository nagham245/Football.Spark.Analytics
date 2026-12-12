"""Shared helpers: Spark session and schema loading."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

SCHEMAS = Path(__file__).resolve().parent / "schemas"


def get_spark(app_name: str = "football-spark-analytics") -> SparkSession:
    """Local Spark session sized for a laptop.

    Memory and temp directories come from scripts/setup_env.ps1 (Windows) or
    PYSPARK_SUBMIT_ARGS; here we only set options that are safe everywhere.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("FSA_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if os.environ.get("SPARK_LOCAL_DIRS"):
        builder = builder.config("spark.local.dir", os.environ["SPARK_LOCAL_DIRS"])
    if not os.environ.get("PYSPARK_SUBMIT_ARGS") and not SparkSession.getActiveSession():
        # Only applies when this process starts the JVM (no spark-submit settings given).
        builder = (builder.master("local[*]")
                   .config("spark.driver.memory", os.environ.get("FSA_DRIVER_MEMORY", "4g")))
    return builder.getOrCreate()


def load_schema(name: str) -> StructType:
    """Load a stored Spark schema (src/schemas/<name>_schema.json)."""
    with open(Path(SCHEMAS) / f"{name}_schema.json", encoding="utf-8") as fh:
        return StructType.fromJson(json.load(fh))


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(level=getattr(logging, level),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
