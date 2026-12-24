"""Integration tests for Bronze/Silver/Gold Iceberg v2 pipeline and output contracts."""

from __future__ import annotations

import json

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from tlc_lakehouse.config import PipelineConfig
from tlc_lakehouse.pipeline import verify_idempotent_backfill


def test_bronze_hidden_partitioning_and_month_counts(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    bronze = spark_session.table(test_config.table_name("bronze_trips"))
    total_bronze = bronze.count()
    assert total_bronze == sum(pipeline_artifacts["pipeline"]["bronze_counts"].values())
    assert total_bronze > 3_600

    # Verify hidden monthly partitions exist in Iceberg partitions metadata table
    parts = spark_session.sql(
        f"SELECT * FROM {test_config.table_name('bronze_trips')}.partitions"
    ).collect()
    assert len(parts) >= 3


def test_quarantine_isolates_all_rule_categories_and_reconciles_counts(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    summary = pipeline_artifacts["summary"]
    assert summary["quarantine_rows"] > 0
    assert summary["silver_clean_rows"] > 0
    assert summary["silver_clean_rows"] + summary["quarantine_rows"] == summary["raw_total_rows"]
    assert 0.0 < summary["quarantine_rate"] < 0.25

    q_df = pd.read_csv(test_config.output_dir / "quarantine_summary.csv")
    expected_cols = ["rule_name", "rejected_rows", "rejected_share", "description"]
    assert list(q_df.columns) == expected_cols
    rules_found = set(q_df["rule_name"].tolist())
    for required_rule in (
        "non_positive_fare_or_total",
        "invalid_trip_distance",
        "invalid_trip_time_or_window",
        "unknown_or_missing_pickup_zone",
    ):
        assert required_rule in rules_found
    assert int(q_df["rejected_rows"].sum()) == summary["quarantine_rows"]


def test_silver_merge_idempotent_backfill_zero_delta(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    backfill = pipeline_artifacts["pipeline"]["backfill_result"]
    assert backfill["backfill_month"] == "2024-02"
    assert backfill["backfill_row_delta"] == 0
    assert backfill["idempotent_merge_verified"] is True

    # Run another explicit backfill on 2024-01 to double-check idempotency
    extra_backfill = verify_idempotent_backfill(spark_session, test_config, backfill_month="2024-01")
    assert extra_backfill["backfill_row_delta"] == 0
    assert extra_backfill["idempotent_merge_verified"] is True


def test_silver_contains_only_clean_q1_records(
    spark_session: SparkSession,
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    silver = spark_session.table(test_config.table_name("silver_trips_clean"))
    bad_count = silver.where(
        "fare_amount <= 0 OR total_amount < 0 OR trip_distance <= 0 OR trip_distance > 200 "
        "OR tpep_dropoff_datetime <= tpep_pickup_datetime "
        "OR pu_borough IS NULL OR pu_borough IN ('Unknown', 'N/A')"
    ).count()
    assert bad_count == 0


def test_gold_borough_kpi_contract(
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    df = pd.read_csv(test_config.output_dir / "ads_borough_kpi.csv")
    assert list(df.columns) == [
        "pickup_month",
        "borough",
        "trips",
        "total_revenue",
        "avg_fare",
        "avg_distance",
        "avg_duration_min",
        "card_tip_pct",
    ]
    assert set(df["pickup_month"].unique()) == {"2024-01", "2024-02", "2024-03"}
    assert int(df["trips"].sum()) == pipeline_artifacts["summary"]["silver_clean_rows"]
    assert (df["total_revenue"] > 0).all()


def test_gold_zone_hourly_demand_contract(
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    df = pd.read_csv(test_config.output_dir / "ads_zone_hourly_demand.csv")
    assert list(df.columns) == [
        "pickup_hour",
        "borough",
        "zone_name",
        "trips",
        "avg_fare",
        "avg_distance",
        "total_revenue",
    ]
    assert df["pickup_hour"].min() >= 0
    assert df["pickup_hour"].max() <= 23
    assert int(df["trips"].sum()) == pipeline_artifacts["summary"]["silver_clean_rows"]


def test_gold_top_zones_skew_contract(
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    df = pd.read_csv(test_config.output_dir / "ads_top_zones_skew.csv")
    assert list(df.columns) == [
        "location_id",
        "borough",
        "zone_name",
        "trips",
        "trip_share",
        "cumulative_share",
        "avg_fare",
    ]
    assert df["trips"].is_monotonic_decreasing
    assert df["cumulative_share"].iloc[-1] == pytest.approx(1.0, abs=1e-4)
    assert df["zone_name"].iloc[0] == pipeline_artifacts["summary"]["top_pickup_zone"]


def test_lakehouse_summary_json_contract(
    test_config: PipelineConfig,
    pipeline_artifacts: dict,
) -> None:
    summary_path = test_config.output_dir / "lakehouse_summary.json"
    assert summary_path.is_file()
    data = json.loads(summary_path.read_text(encoding="utf-8"))

    required_keys = {
        "dataset",
        "generated_at",
        "mode",
        "months_loaded",
        "raw_total_rows",
        "silver_clean_rows",
        "quarantine_rows",
        "quarantine_rate",
        "total_revenue_usd",
        "avg_trip_distance_miles",
        "avg_fare_usd",
        "avg_tip_pct_card",
        "top_pickup_zone",
        "top_zone_share",
        "idempotent_merge_verified",
        "backfill_month",
        "backfill_row_delta",
        "schema_evolution_verified",
        "time_travel_rollback_verified",
    }
    assert required_keys.issubset(data.keys())
    assert data["idempotent_merge_verified"] is True
    assert data["schema_evolution_verified"] is True
    assert data["time_travel_rollback_verified"] is True
