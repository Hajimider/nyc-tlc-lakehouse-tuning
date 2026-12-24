"""Portable SparkSession factory configured with Apache Iceberg v2 Hadoop catalog."""

from __future__ import annotations

import contextlib
import os
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from tlc_lakehouse.config import DEFAULT_ICEBERG_MAVEN_COORD


def _find_local_iceberg_jar() -> Path | None:
    """Locate a pre-installed Iceberg Spark runtime JAR if available locally."""
    env_jar = os.environ.get("ICEBERG_JAR_PATH")
    if env_jar:
        jar_path = Path(env_jar)
        if jar_path.is_file():
            return jar_path

    spark_home = os.environ.get("SPARK_HOME")
    if spark_home:
        jars_dir = Path(spark_home) / "jars"
        if jars_dir.is_dir():
            matches = sorted(jars_dir.glob("iceberg-spark-runtime-*.jar"))
            if matches:
                return matches[-1]
    return None


def _warehouse_path(warehouse_dir: str | Path) -> str:
    """Return an unencoded POSIX path string safe for Hadoop/Iceberg on Windows and Linux."""
    resolved = Path(warehouse_dir).resolve()
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved.as_posix()


def create_spark_session(
    app_name: str = "nyc-tlc-lakehouse-tuning",
    warehouse_dir: str | Path = "data/iceberg_warehouse",
    catalog_name: str = "local",
    master: str = "local[4]",
    driver_memory: str = "3g",
    shuffle_partitions: int = 24,
    extra_configs: dict[str, Any] | None = None,
) -> SparkSession:
    """Create a local SparkSession with Apache Iceberg v2 catalog extensions."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            f"spark.sql.catalog.{catalog_name}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{catalog_name}.type", "hadoop")
        .config(
            f"spark.sql.catalog.{catalog_name}.warehouse",
            _warehouse_path(warehouse_dir),
        )
        .config("spark.sql.defaultCatalog", catalog_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.inferTimestampNTZ.enabled", "false")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )

    local_jar = _find_local_iceberg_jar()
    if local_jar is not None:
        # If the jar lives outside $SPARK_HOME/jars (e.g. via ICEBERG_JAR_PATH in CI),
        # pass it explicitly through spark.jars.
        spark_home = os.environ.get("SPARK_HOME")
        in_spark_jars = (
            spark_home is not None
            and local_jar.parent.resolve() == (Path(spark_home) / "jars").resolve()
        )
        if not in_spark_jars:
            builder = builder.config("spark.jars", str(local_jar.resolve()))
    else:
        maven_coord = os.environ.get("ICEBERG_MAVEN_COORD", DEFAULT_ICEBERG_MAVEN_COORD)
        builder = builder.config("spark.jars.packages", maven_coord)

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, str(value))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def stop_spark_session(spark: SparkSession | None) -> None:
    """Safely stop an active SparkSession."""
    if spark is not None:
        with contextlib.suppress(Exception):
            spark.stop()
