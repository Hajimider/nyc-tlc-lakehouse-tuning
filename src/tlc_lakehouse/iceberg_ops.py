"""Apache Iceberg v2 operational proofs: Schema Evolution, Compaction, Time Travel Rollback."""

from __future__ import annotations

import json
import time
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tlc_lakehouse.config import PipelineConfig


def _snapshot_rows(spark: SparkSession, table_fqn: str) -> list[dict[str, Any]]:
    """Read Iceberg snapshots metadata table into JSON-serializable dicts."""
    rows = (
        spark.sql(
            f"""
            SELECT
                snapshot_id,
                operation,
                committed_at,
                summary['added-records'] AS added_records,
                summary['total-records'] AS total_records
            FROM {table_fqn}.snapshots
            ORDER BY committed_at ASC
            """
        )
        .collect()
    )
    result: list[dict[str, Any]] = []
    for row in rows:
        committed = row["committed_at"]
        committed_str = committed.isoformat() if hasattr(committed, "isoformat") else str(committed)
        result.append(
            {
                "snapshot_id": int(row["snapshot_id"]),
                "operation": str(row["operation"]),
                "committed_at": committed_str,
                "added_records": int(row["added_records"]) if row["added_records"] is not None else 0,
                "total_records": int(row["total_records"]) if row["total_records"] is not None else 0,
            }
        )
    return result


def run_schema_evolution_proof(
    spark: SparkSession,
    config: PipelineConfig,
    sample_limit: int = 50_000,
) -> dict[str, Any]:
    """Prove Iceberg v2 ALTER TABLE ADD COLUMN backward compatibility and forward writes."""
    source_table = config.table_name("silver_trips_clean")
    lab_table = config.table_name("silver_schema_evolution_lab")
    spark.sql(f"DROP TABLE IF EXISTS {lab_table}")

    seed_df = spark.table(source_table).limit(sample_limit)
    seed_df.writeTo(lab_table).using("iceberg").partitionedBy("pickup_month").tableProperty(
        "format-version", "2"
    ).createOrReplace()

    before_columns = list(spark.table(lab_table).columns)
    historical_count = spark.table(lab_table).count()

    # Perform Iceberg v2 metadata-only schema evolution (zero historical data rewrite).
    spark.sql(f"ALTER TABLE {lab_table} ADD COLUMN tip_tier STRING")
    after_columns = list(spark.table(lab_table).columns)

    # Verify historical rows remain readable with NULL tip_tier.
    historical_null_count = (
        spark.table(lab_table).where(F.col("tip_tier").isNull()).count()
    )

    # Append new rows populating tip_tier to verify forward writes.
    new_rows = (
        spark.table(source_table)
        .limit(100)
        .withColumn("trip_key", F.concat(F.lit("schema_evo_"), F.col("trip_key")))
        .withColumn(
            "tip_tier",
            F.when(F.col("tip_pct") >= 20.0, F.lit("generous"))
            .when(F.col("tip_pct") > 0.0, F.lit("standard"))
            .otherwise(F.lit("no_tip")),
        )
    )
    new_rows.writeTo(lab_table).append()

    populated_count = spark.table(lab_table).where(F.col("tip_tier").isNotNull()).count()
    total_after = spark.table(lab_table).count()

    verified = (
        "tip_tier" not in before_columns
        and "tip_tier" in after_columns
        and historical_null_count == historical_count
        and populated_count == new_rows.count()
        and total_after == historical_count + populated_count
    )

    return {
        "added_column": "tip_tier",
        "before_columns": before_columns,
        "after_columns": after_columns,
        "historical_rows_null_tip_tier": int(historical_null_count),
        "new_rows_populated_tip_tier": int(populated_count),
        "verified": bool(verified),
    }


def run_compaction_proof(
    spark: SparkSession,
    config: PipelineConfig,
    num_small_files: int = 72,
    compaction_month: str = "2024-02",
) -> dict[str, Any]:
    """Create fragmented Iceberg small files, benchmark query, run rewrite_data_files, re-benchmark."""
    source_table = config.table_name("silver_trips_clean")
    lab_table = config.table_name("silver_compaction_lab")
    spark.sql(f"DROP TABLE IF EXISTS {lab_table}")

    # Select one full partition (~2.9M rows in full mode; ~12k rows in demo mode).
    month_df = spark.table(source_table).where(F.col("pickup_month") == compaction_month)
    row_count = month_df.count()
    if row_count == 0:
        month_df = spark.table(source_table)
        row_count = month_df.count()

    # Deliberately fragment into `num_small_files` small parquet files:
    # Set write.distribution-mode=none and disable AQE partition coalescing so Iceberg
    # does not collapse all single-month rows back into 1 shuffle partition.
    prev_coalesce = spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled", "true")
    try:
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
        fragmented_df = month_df.repartition(num_small_files)
        (
            fragmented_df.writeTo(lab_table)
            .using("iceberg")
            .partitionedBy("pickup_month")
            .tableProperty("format-version", "2")
            .tableProperty("write.distribution-mode", "none")
            .createOrReplace()
        )
    finally:
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", prev_coalesce)

    files_before = int(spark.sql(f"SELECT COUNT(*) AS c FROM {lab_table}.files").collect()[0]["c"])

    def _run_agg_query() -> tuple[float, int, str]:
        query_df = (
            spark.table(lab_table)
            .groupBy("PULocationID", "pickup_hour")
            .agg(
                F.count("*").alias("trips"),
                F.sum("total_amount").alias("rev"),
                F.avg("trip_distance").alias("avg_dist"),
            )
        )
        t0 = time.perf_counter()
        agg_rows = query_df.collect()
        elapsed = time.perf_counter() - t0
        plan_str = query_df._jdf.queryExecution().executedPlan().toString()
        return elapsed, len(agg_rows), plan_str

    # Measure fragmented table query latency (average of 2 runs for stability).
    t_before_1, _, plan_before = _run_agg_query()
    t_before_2, _, _ = _run_agg_query()
    query_sec_before = round((t_before_1 + t_before_2) / 2.0, 4)

    # Execute Iceberg native binpack compaction.
    spark.sql(
        f"""
        CALL {config.catalog_name}.system.rewrite_data_files(
            table => '{lab_table}',
            strategy => 'binpack',
            options => map(
                'min-input-files', '2',
                'target-file-size-bytes', '134217728'
            )
        )
        """
    ).collect()

    files_after = int(spark.sql(f"SELECT COUNT(*) AS c FROM {lab_table}.files").collect()[0]["c"])

    # Measure compacted table query latency (average of 2 runs).
    t_after_1, _, plan_after = _run_agg_query()
    t_after_2, _, _ = _run_agg_query()
    query_sec_after = round((t_after_1 + t_after_2) / 2.0, 4)
    speedup = round(query_sec_before / max(query_sec_after, 1e-6), 2)

    return {
        "table": lab_table,
        "rows_processed": int(row_count),
        "files_before": files_before,
        "files_after": files_after,
        "query_sec_before": query_sec_before,
        "query_sec_after": query_sec_after,
        "speedup": speedup,
        "plan_before": plan_before,
        "plan_after": plan_after,
    }


def run_time_travel_rollback_proof(
    spark: SparkSession,
    config: PipelineConfig,
    corrupt_batch_size: int = 500,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Simulate a corrupted batch append on silver_trips_clean and rollback via Iceberg snapshot."""
    silver_table = config.table_name("silver_trips_clean")
    snapshots_before = _snapshot_rows(spark, silver_table)
    if not snapshots_before:
        raise RuntimeError(f"No snapshots found on {silver_table}")

    good_snapshot_id = snapshots_before[-1]["snapshot_id"]
    good_row_count = spark.table(silver_table).count()

    # Simulate an accidental corrupted batch append.
    corrupted_df = (
        spark.table(silver_table)
        .limit(corrupt_batch_size)
        .withColumn("trip_key", F.concat(F.lit("corrupted_batch_"), F.monotonically_increasing_id()))
        .withColumn("fare_amount", F.lit(-999.0))
        .withColumn("total_amount", F.lit(-999.0))
    )
    corrupted_df.writeTo(silver_table).append()

    snapshots_after_corrupt = _snapshot_rows(spark, silver_table)
    corrupted_snapshot_id = snapshots_after_corrupt[-1]["snapshot_id"]
    corrupted_row_count = spark.table(silver_table).count()

    # Verify Iceberg time travel read at the historical good snapshot works before rollback.
    time_travel_count = (
        spark.read.option("snapshot-id", str(good_snapshot_id)).table(silver_table).count()
    )

    # Execute instant metadata-level snapshot rollback.
    spark.sql(
        f"""
        CALL {config.catalog_name}.system.rollback_to_snapshot(
            table => '{silver_table}',
            snapshot_id => {good_snapshot_id}
        )
        """
    ).collect()

    rolled_back_row_count = spark.table(silver_table).count()
    corrupted_remaining = (
        spark.table(silver_table)
        .where(F.col("trip_key").startswith("corrupted_batch_"))
        .count()
    )

    verified = (
        corrupted_row_count > good_row_count
        and time_travel_count == good_row_count
        and rolled_back_row_count == good_row_count
        and corrupted_remaining == 0
    )

    # Build human-readable audit log of snapshots (including the rolled-back corrupted snapshot).
    notes_by_index = [
        f"incremental_merge_{m}" for m in config.months
    ] + [f"idempotent_backfill_{config.backfill_month}"]

    audited_snapshots: list[dict[str, Any]] = []
    for idx, snap in enumerate(snapshots_after_corrupt):
        entry = dict(snap)
        if snap["snapshot_id"] == corrupted_snapshot_id:
            entry["note"] = "simulated_corrupted_batch_append (rolled back)"
        elif idx < len(notes_by_index):
            entry["note"] = notes_by_index[idx]
        else:
            entry["note"] = f"silver_commit_{idx + 1}"
        audited_snapshots.append(entry)

    # Append a logical rollback audit record referencing the restored good snapshot.
    audited_snapshots.append(
        {
            "snapshot_id": good_snapshot_id,
            "operation": "rollback_to_snapshot",
            "committed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "added_records": 0,
            "total_records": int(rolled_back_row_count),
            "note": f"rolled_back_from_{corrupted_snapshot_id}_to_healthy_snapshot",
        }
    )

    time_travel_summary = {
        "good_snapshot_id": int(good_snapshot_id),
        "corrupted_snapshot_id": int(corrupted_snapshot_id),
        "good_row_count": int(good_row_count),
        "corrupted_row_count": int(corrupted_row_count),
        "rolled_back_row_count": int(rolled_back_row_count),
        "verified": bool(verified),
    }
    return time_travel_summary, audited_snapshots


def run_all_iceberg_ops(
    spark: SparkSession,
    config: PipelineConfig,
    num_small_files: int = 72,
) -> dict[str, Any]:
    """Execute Time Travel rollback, Schema Evolution, and Compaction, and persist audit JSON."""
    config.ensure_directories()
    time_travel_result, snapshots = run_time_travel_rollback_proof(spark, config)
    schema_evo_result = run_schema_evolution_proof(spark, config)
    compaction_full = run_compaction_proof(
        spark,
        config,
        num_small_files=num_small_files,
        compaction_month=config.backfill_month,
    )

    audit_payload = {
        "snapshots": snapshots,
        "compaction": {
            "files_before": compaction_full["files_before"],
            "files_after": compaction_full["files_after"],
            "query_sec_before": compaction_full["query_sec_before"],
            "query_sec_after": compaction_full["query_sec_after"],
            "speedup": compaction_full["speedup"],
        },
        "schema_evolution": {
            "added_column": schema_evo_result["added_column"],
            "before_columns": schema_evo_result["before_columns"],
            "after_columns": schema_evo_result["after_columns"],
            "verified": schema_evo_result["verified"],
        },
        "time_travel": {
            "good_snapshot_id": time_travel_result["good_snapshot_id"],
            "corrupted_snapshot_id": time_travel_result["corrupted_snapshot_id"],
            "corrupted_row_count": time_travel_result["corrupted_row_count"],
            "rolled_back_row_count": time_travel_result["rolled_back_row_count"],
            "verified": time_travel_result["verified"],
        },
    }

    (config.output_dir / "iceberg_ops_audit.json").write_text(
        json.dumps(audit_payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    return {
        "audit": audit_payload,
        "compaction_detail": compaction_full,
    }
