"""Integration tests for Spark SQL tuning benchmark suite and output contracts."""

from __future__ import annotations

import json

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from benchmarks.run_tuning_bench import run_tuning_benchmarks
from tlc_lakehouse.config import PipelineConfig


@pytest.fixture(scope="session")
def benchmark_outputs(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> dict:
    return run_tuning_benchmarks(
        spark_session,
        test_config,
        compaction_detail=pipeline_artifacts["iceberg"]["compaction_detail"],
        runs_per_variant=1,
    )


def test_tuning_benchmarks_csv_contract_and_groups(
    test_config: PipelineConfig,
    benchmark_outputs: dict,
) -> None:
    csv_path = test_config.output_dir / "tuning_benchmarks.csv"
    assert csv_path.is_file()
    df = pd.read_csv(csv_path)

    assert list(df.columns) == [
        "experiment_group",
        "variant",
        "elapsed_sec",
        "rows_processed",
        "files_scanned",
        "speedup_vs_baseline",
        "notes",
    ]
    assert set(df["experiment_group"].unique()) == {
        "skew_dim_join",
        "skew_salted_join",
        "partition_column_pruning",
        "small_file_compaction",
    }
    assert (df["elapsed_sec"] > 0).all()
    assert (df["rows_processed"] > 0).all()
    assert (df["files_scanned"] > 0).all()


def test_partition_pruning_and_compaction_reduce_files_scanned(
    test_config: PipelineConfig,
    benchmark_outputs: dict,
) -> None:
    df = pd.read_csv(test_config.output_dir / "tuning_benchmarks.csv")

    pruning = df[df["experiment_group"] == "partition_column_pruning"].set_index("variant")
    assert (
        pruning.loc["opt_partition_and_column_pruning", "files_scanned"]
        < pruning.loc["baseline_full_scan_all_cols", "files_scanned"]
    )
    assert (
        pruning.loc["opt_partition_and_column_pruning", "rows_processed"]
        < pruning.loc["baseline_full_scan_all_cols", "rows_processed"]
    )

    comp = df[df["experiment_group"] == "small_file_compaction"].set_index("variant")
    assert (
        comp.loc["opt_iceberg_rewrite_data_files", "files_scanned"]
        < comp.loc["baseline_fragmented_small_files", "files_scanned"]
    )


def test_tuning_explain_plans_capture_physical_operators(
    test_config: PipelineConfig,
    benchmark_outputs: dict,
) -> None:
    plans_path = test_config.output_dir / "tuning_explain_plans.json"
    assert plans_path.is_file()
    plans = json.loads(plans_path.read_text(encoding="utf-8"))
    assert len(plans) == 8

    by_variant = {p["variant"]: p for p in plans}
    for item in plans:
        assert {
            "experiment_group",
            "variant",
            "elapsed_sec",
            "plan_excerpt",
            "key_operator",
        }.issubset(item.keys())
        assert len(item["plan_excerpt"]) > 20

    assert by_variant["baseline_sort_merge_join"]["key_operator"] == "SortMergeJoin"
    assert by_variant["opt_broadcast_hash_join"]["key_operator"] == "BroadcastHashJoin"
