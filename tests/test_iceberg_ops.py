"""Integration tests for Apache Iceberg v2 operational proofs."""

from __future__ import annotations

import json

from pyspark.sql import SparkSession

from tlc_lakehouse.config import PipelineConfig


def test_schema_evolution_adds_tip_tier_and_preserves_history(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    audit = pipeline_artifacts["iceberg"]["audit"]
    evo = audit["schema_evolution"]

    assert evo["added_column"] == "tip_tier"
    assert "tip_tier" not in evo["before_columns"]
    assert "tip_tier" in evo["after_columns"]
    assert evo["verified"] is True

    lab_df = spark_session.table(test_config.table_name("silver_schema_evolution_lab"))
    assert "tip_tier" in lab_df.columns
    assert lab_df.where("tip_tier IS NULL").count() > 0
    assert lab_df.where("tip_tier IS NOT NULL").count() == 100


def test_compaction_reduces_small_file_count(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    comp = pipeline_artifacts["iceberg"]["audit"]["compaction"]
    assert comp["files_before"] >= 20
    assert comp["files_after"] < comp["files_before"]
    assert comp["files_after"] <= 4
    assert comp["query_sec_before"] > 0
    assert comp["query_sec_after"] > 0
    assert comp["speedup"] > 0

    live_files = spark_session.sql(
        f"SELECT COUNT(*) AS c FROM {test_config.table_name('silver_compaction_lab')}.files"
    ).collect()[0]["c"]
    assert live_files == comp["files_after"]


def test_time_travel_rollback_restores_exact_good_row_count(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    tt = pipeline_artifacts["iceberg"]["audit"]["time_travel"]
    assert tt["verified"] is True
    assert tt["corrupted_snapshot_id"] != tt["good_snapshot_id"]
    assert tt["corrupted_row_count"] > tt["rolled_back_row_count"]

    silver = spark_session.table(test_config.table_name("silver_trips_clean"))
    assert silver.count() == tt["rolled_back_row_count"]
    assert silver.where("trip_key LIKE 'corrupted_batch_%'").count() == 0


def test_iceberg_ops_audit_json_contract(
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    audit_path = test_config.output_dir / "iceberg_ops_audit.json"
    assert audit_path.is_file()
    payload = json.loads(audit_path.read_text(encoding="utf-8"))

    assert {"snapshots", "compaction", "schema_evolution", "time_travel"}.issubset(payload.keys())
    assert len(payload["snapshots"]) >= 5
    for snap in payload["snapshots"]:
        assert {
            "snapshot_id",
            "operation",
            "committed_at",
            "added_records",
            "total_records",
            "note",
        }.issubset(snap.keys())
