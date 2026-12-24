"""Shared pytest fixtures for SparkSession + Apache Iceberg v2 test runs."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from tlc_lakehouse.config import PipelineConfig
from tlc_lakehouse.demo_data import generate_demo_dataset
from tlc_lakehouse.iceberg_ops import run_all_iceberg_ops
from tlc_lakehouse.pipeline import run_lakehouse_pipeline, write_lakehouse_summary
from tlc_lakehouse.spark_session import create_spark_session, stop_spark_session


@pytest.fixture(scope="session")
def test_workspace(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("tlc_lakehouse_test")
    raw_dir = root / "raw"
    warehouse_dir = root / "warehouse"
    output_dir = root / "outputs"
    generate_demo_dataset(raw_dir=raw_dir, rows_per_month=1_200, seed=101)
    return {
        "root": root,
        "raw_dir": raw_dir,
        "warehouse_dir": warehouse_dir,
        "output_dir": output_dir,
    }


@pytest.fixture(scope="session")
def test_config(test_workspace: dict[str, Path]) -> PipelineConfig:
    return PipelineConfig(
        mode="demo",
        raw_dir=test_workspace["raw_dir"],
        warehouse_dir=test_workspace["warehouse_dir"],
        output_dir=test_workspace["output_dir"],
        driver_memory="2g",
        shuffle_partitions=4,
        demo_rows_per_month=1_200,
        demo_seed=101,
    )


@pytest.fixture(scope="session")
def spark_session(test_config: PipelineConfig) -> SparkSession:
    spark = create_spark_session(
        app_name="nyc-tlc-lakehouse-pytest",
        warehouse_dir=test_config.warehouse_dir,
        catalog_name=test_config.catalog_name,
        master="local[2]",
        driver_memory=test_config.driver_memory,
        shuffle_partitions=test_config.shuffle_partitions,
    )
    yield spark
    stop_spark_session(spark)


@pytest.fixture(scope="session")
def pipeline_artifacts(
    spark_session: SparkSession,
    test_config: PipelineConfig,
) -> dict:
    pipeline_res = run_lakehouse_pipeline(spark_session, test_config)
    iceberg_res = run_all_iceberg_ops(spark_session, test_config, num_small_files=24)
    summary = write_lakehouse_summary(
        config=test_config,
        gold_metrics=pipeline_res["gold_metrics"],
        backfill_result=pipeline_res["backfill_result"],
        iceberg_audit=iceberg_res["audit"],
    )
    return {
        "pipeline": pipeline_res,
        "iceberg": iceberg_res,
        "summary": summary,
    }
