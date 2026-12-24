"""Spark SQL performance tuning benchmark suite on real Iceberg v2 tables.

Experiments:
1. skew_dim_join:
   - baseline_sort_merge_join (SortMergeJoin with autoBroadcast=-1 & AQE skew disabled)
   - opt_broadcast_hash_join (BroadcastHashJoin via broadcast(dim_taxi_zones))
2. skew_salted_join:
   - baseline_skewed_shuffle_join (large skewed hotspot join on PULocationID without salting)
   - opt_salted_skew_join_8_buckets (8-bucket salted join spreading Manhattan/JFK hot keys)
3. partition_column_pruning:
   - baseline_full_scan_all_cols (non-prunable date_format filter reading all months & columns)
   - opt_partition_and_column_pruning (Iceberg hidden partition pruning + 3-column projection)
4. small_file_compaction:
   - baseline_fragmented_small_files (72+ small Parquet files)
   - opt_iceberg_rewrite_data_files (post-binpack compacted files via rewrite_data_files)
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tlc_lakehouse.config import PipelineConfig

_LOCAL_PATH_RE = re.compile(r"(?:file:/+)?[A-Za-z]:[/\\][^\s,\])\"']+")


def _excerpt_plan(plan_text: str, max_lines: int = 20) -> str:
    sanitized = _LOCAL_PATH_RE.sub("<warehouse_path>", plan_text)
    lines = [line.rstrip() for line in sanitized.splitlines() if line.strip()]
    return "\n".join(lines[:max_lines])


def _detect_key_operator(plan_text: str, fallback: str) -> str:
    for token in (
        "BroadcastHashJoin",
        "SortMergeJoin",
        "ShuffledHashJoin",
        "BatchScan",
        "HashAggregate",
    ):
        if token in plan_text:
            return token
    return fallback


def _time_query(make_df: Callable[[], DataFrame], runs: int = 2) -> tuple[float, str]:
    """Build a fresh DataFrame per run (preventing QueryExecution/shuffle reuse) and average elapsed seconds."""
    timings: list[float] = []
    plan_str = ""
    for _ in range(runs):
        df = make_df()
        t0 = time.perf_counter()
        df.collect()
        timings.append(time.perf_counter() - t0)
        plan_str = df._jdf.queryExecution().executedPlan().toString()
    return round(sum(timings) / len(timings), 4), plan_str


def _count_table_files(spark: SparkSession, table_fqn: str, partition_filter: str | None = None) -> int:
    where_clause = f"WHERE {partition_filter}" if partition_filter else ""
    return int(
        spark.sql(f"SELECT COUNT(*) AS c FROM {table_fqn}.files {where_clause}").collect()[0]["c"]
    )


def _with_spark_conf(spark: SparkSession, overrides: dict[str, str]):
    """Context manager to temporarily apply Spark SQL runtime configs and restore afterwards."""

    class _ConfCtx:
        def __init__(self) -> None:
            self._prev: dict[str, str | None] = {}

        def __enter__(self) -> None:
            for k, v in overrides.items():
                try:
                    self._prev[k] = spark.conf.get(k)
                except Exception:
                    self._prev[k] = None
                spark.conf.set(k, v)

        def __exit__(self, *args: object) -> None:
            for k, old_v in self._prev.items():
                if old_v is None:
                    spark.conf.unset(k)
                else:
                    spark.conf.set(k, old_v)

    return _ConfCtx()


def run_tuning_benchmarks(
    spark: SparkSession,
    config: PipelineConfig,
    compaction_detail: dict[str, Any] | None = None,
    runs_per_variant: int = 2,
) -> dict[str, Any]:
    """Run all Spark SQL tuning benchmark groups and write CSV + explain-plan JSON outputs."""
    config.ensure_directories()
    silver_table = config.table_name("silver_trips_clean")
    bronze_table = config.table_name("bronze_trips")
    zones_table = config.table_name("dim_taxi_zones")

    silver_rows = spark.table(silver_table).count()
    silver_files = _count_table_files(spark, silver_table)
    bronze_rows = spark.table(bronze_table).count()
    bronze_files_all = _count_table_files(spark, bronze_table)

    # Lightweight JVM/Catalyst warmup so JIT does not distort only Experiment 1 baseline.
    spark.table(silver_table).agg(F.count("*")).collect()

    bench_rows: list[dict[str, Any]] = []
    plan_records: list[dict[str, Any]] = []

    def _record(
        experiment_group: str,
        variant: str,
        elapsed_sec: float,
        rows_processed: int,
        files_scanned: int,
        baseline_sec: float,
        notes: str,
        plan_text: str,
        operator_hint: str,
    ) -> None:
        speedup = round(baseline_sec / max(elapsed_sec, 1e-6), 2)
        bench_rows.append(
            {
                "experiment_group": experiment_group,
                "variant": variant,
                "elapsed_sec": round(elapsed_sec, 4),
                "rows_processed": int(rows_processed),
                "files_scanned": int(files_scanned),
                "speedup_vs_baseline": speedup,
                "notes": notes,
            }
        )
        plan_records.append(
            {
                "experiment_group": experiment_group,
                "variant": variant,
                "elapsed_sec": round(elapsed_sec, 4),
                "plan_excerpt": _excerpt_plan(plan_text),
                "key_operator": _detect_key_operator(plan_text, operator_hint),
            }
        )

    # =========================================================================
    # Experiment 1: Hotspot Dimension Join (SortMergeJoin vs BroadcastHashJoin)
    # =========================================================================
    with _with_spark_conf(
        spark,
        {
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.adaptive.skewJoin.enabled": "false",
        },
    ):
        def _make_smj() -> DataFrame:
            return (
                spark.table(silver_table)
                .join(
                    spark.table(zones_table),
                    F.col("PULocationID") == F.col("LocationID"),
                    "inner",
                )
                .groupBy("Borough", "Zone")
                .agg(
                    F.count("*").alias("trips"),
                    F.sum("total_amount").alias("total_revenue"),
                    F.avg("fare_amount").alias("avg_fare"),
                )
            )

        smj_sec, smj_plan = _time_query(_make_smj, runs=runs_per_variant)

    _record(
        experiment_group="skew_dim_join",
        variant="baseline_sort_merge_join",
        elapsed_sec=smj_sec,
        rows_processed=silver_rows,
        files_scanned=silver_files,
        baseline_sec=smj_sec,
        notes="autoBroadcast=-1, AQE off; full shuffle SortMergeJoin on skewed PULocationID",
        plan_text=smj_plan,
        operator_hint="SortMergeJoin",
    )

    with _with_spark_conf(
        spark,
        {
            "spark.sql.autoBroadcastJoinThreshold": "10485760",
            "spark.sql.adaptive.enabled": "true",
        },
    ):
        def _make_bhj() -> DataFrame:
            return (
                spark.table(silver_table)
                .join(
                    F.broadcast(spark.table(zones_table)),
                    F.col("PULocationID") == F.col("LocationID"),
                    "inner",
                )
                .groupBy("Borough", "Zone")
                .agg(
                    F.count("*").alias("trips"),
                    F.sum("total_amount").alias("total_revenue"),
                    F.avg("fare_amount").alias("avg_fare"),
                )
            )

        bhj_sec, bhj_plan = _time_query(_make_bhj, runs=runs_per_variant)

    _record(
        experiment_group="skew_dim_join",
        variant="opt_broadcast_hash_join",
        elapsed_sec=bhj_sec,
        rows_processed=silver_rows,
        files_scanned=silver_files,
        baseline_sec=smj_sec,
        notes="BroadcastHashJoin on 265-row dim_taxi_zones; eliminates fact-side shuffle",
        plan_text=bhj_plan,
        operator_hint="BroadcastHashJoin",
    )

    # =========================================================================
    # Experiment 2: Large-to-Large Hotspot Skewed Join (Unsalted vs 8-Bucket Salted)
    # =========================================================================
    # Manhattan accounts for ~90% of NYC yellow taxi trips (~8.25M rows on 1 key).
    # Joining trips on pu_borough against 16 borough-specific fare pricing bands using
    # a non-equi range predicate (fare_amount >= min_fare AND fare_amount < max_fare)
    # forces all Manhattan rows into a single SortMergeJoin straggler task when unsalted;
    # 8-bucket salting on (pu_borough, salt) splits Manhattan evenly across parallel cores.
    salt_buckets = 8
    bands_table = config.table_name("bench_borough_fare_bands")
    spark.sql(f"DROP TABLE IF EXISTS {bands_table}")
    spark.sql(
        f"""
        CREATE TABLE {bands_table}
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
        AS
        SELECT b.pu_borough, t.fare_tier, t.min_fare, t.max_fare
        FROM (SELECT DISTINCT pu_borough FROM {silver_table}) b
        CROSS JOIN VALUES
            ('B01_00_06',   0.0,    6.0),
            ('B02_06_08',   6.0,    8.0),
            ('B03_08_10',   8.0,   10.0),
            ('B04_10_12',  10.0,   12.0),
            ('B05_12_14',  12.0,   14.0),
            ('B06_14_16',  14.0,   16.0),
            ('B07_16_19',  16.0,   19.0),
            ('B08_19_22',  19.0,   22.0),
            ('B09_22_26',  22.0,   26.0),
            ('B10_26_32',  26.0,   32.0),
            ('B11_32_40',  32.0,   40.0),
            ('B12_40_52',  40.0,   52.0),
            ('B13_52_65',  52.0,   65.0),
            ('B14_65_85',  65.0,   85.0),
            ('B15_85_120', 85.0,  120.0),
            ('B16_120_MAX', 120.0, 100000.0) AS t(fare_tier, min_fare, max_fare)
        """
    )

    with _with_spark_conf(
        spark,
        {
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.adaptive.skewJoin.enabled": "false",
        },
    ):
        # Baseline: unsalted SortMergeJoin on 90%-skewed pu_borough + range band match
        def _make_unsalted() -> DataFrame:
            left_fact = spark.table(silver_table).select(
                "pu_borough", "PULocationID", "pickup_hour", "fare_amount", "total_amount"
            )
            right_bands = spark.table(bands_table)
            return (
                left_fact.join(right_bands, on=["pu_borough"], how="inner")
                .where(
                    (F.col("fare_amount") >= F.col("min_fare"))
                    & (F.col("fare_amount") < F.col("max_fare"))
                )
                .groupBy("pu_borough", "fare_tier")
                .agg(
                    F.count("*").alias("matched_trips"),
                    F.sum("total_amount").alias("total_rev"),
                    F.avg("fare_amount").alias("avg_fare"),
                )
            )

        unsalted_sec, unsalted_plan = _time_query(_make_unsalted, runs=runs_per_variant)

        # Opt: 8-bucket salted join splitting Manhattan's 8.25M hotspot rows across cores
        def _make_salted() -> DataFrame:
            left_fact = spark.table(silver_table).select(
                "pu_borough", "PULocationID", "pickup_hour", "fare_amount", "total_amount"
            )
            right_bands = spark.table(bands_table)
            salted_left = left_fact.withColumn(
                "salt",
                F.pmod(
                    F.abs(F.coalesce(F.col("PULocationID"), F.lit(0)) * F.lit(31) + F.col("pickup_hour")),
                    F.lit(salt_buckets),
                ),
            )
            salted_right = right_bands.withColumn(
                "salt", F.explode(F.sequence(F.lit(0), F.lit(salt_buckets - 1)))
            )
            return (
                salted_left.join(
                    salted_right,
                    on=["pu_borough", "salt"],
                    how="inner",
                )
                .where(
                    (F.col("fare_amount") >= F.col("min_fare"))
                    & (F.col("fare_amount") < F.col("max_fare"))
                )
                .groupBy("pu_borough", "fare_tier")
                .agg(
                    F.count("*").alias("matched_trips"),
                    F.sum("total_amount").alias("total_rev"),
                    F.avg("fare_amount").alias("avg_fare"),
                )
            )

        salted_sec, salted_plan = _time_query(_make_salted, runs=runs_per_variant)

    _record(
        experiment_group="skew_salted_join",
        variant="baseline_skewed_shuffle_join",
        elapsed_sec=unsalted_sec,
        rows_processed=silver_rows,
        files_scanned=silver_files,
        baseline_sec=unsalted_sec,
        notes="Unsalted SortMergeJoin on 90%-skewed Manhattan key x 16 fare bands (1 straggler task)",
        plan_text=unsalted_plan,
        operator_hint="SortMergeJoin",
    )
    _record(
        experiment_group="skew_salted_join",
        variant="opt_salted_skew_join_8_buckets",
        elapsed_sec=salted_sec,
        rows_processed=silver_rows,
        files_scanned=silver_files,
        baseline_sec=unsalted_sec,
        notes=f"{salt_buckets}-bucket salted SortMergeJoin splitting Manhattan hotspot across parallel cores",
        plan_text=salted_plan,
        operator_hint="SortMergeJoin",
    )

    # =========================================================================
    # Experiment 3: Iceberg Hidden Partition Pruning + Parquet Column Projection
    # =========================================================================
    # Baseline: non-sargable date_format filter prevents Iceberg partition pruning;
    # wide projection across all columns prevents Parquet column pruning.
    def _make_full_scan() -> DataFrame:
        return (
            spark.table(bronze_table)
            .where(F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM") == "2024-02")
            .agg(
                F.count("*").alias("trips"),
                F.sum("total_amount").alias("rev"),
                F.avg("total_amount").alias("avg_total"),
                F.avg("fare_amount").alias("avg_fare"),
                F.avg("trip_distance").alias("avg_dist"),
                F.avg("tip_amount").alias("avg_tip"),
                F.avg("tolls_amount").alias("avg_tolls"),
                F.avg("congestion_surcharge").alias("avg_cong"),
                F.avg("airport_fee").alias("avg_air"),
                F.count("store_and_fwd_flag").alias("flag_cnt"),
                F.count("passenger_count").alias("pax_cnt"),
                F.count("RatecodeID").alias("rate_cnt"),
                F.count("DOLocationID").alias("do_cnt"),
            )
        )

    full_scan_sec, full_scan_plan = _time_query(_make_full_scan, runs=runs_per_variant)

    # Opt: Iceberg hidden partition predicate on months(tpep_pickup_datetime) + 3-column projection
    def _make_pruned() -> DataFrame:
        return (
            spark.table(bronze_table)
            .select("tpep_pickup_datetime", "PULocationID", "total_amount")
            .where(
                (F.col("tpep_pickup_datetime") >= F.lit("2024-02-01 00:00:00").cast("timestamp"))
                & (F.col("tpep_pickup_datetime") < F.lit("2024-03-01 00:00:00").cast("timestamp"))
            )
            .agg(
                F.count("*").alias("trips"),
                F.sum("total_amount").alias("rev"),
                F.avg("total_amount").alias("avg_total"),
                F.count("PULocationID").alias("pu_cnt"),
            )
        )

    pruned_sec, pruned_plan = _time_query(_make_pruned, runs=runs_per_variant)

    pruned_rows = (
        spark.table(bronze_table)
        .where(
            (F.col("tpep_pickup_datetime") >= F.lit("2024-02-01 00:00:00").cast("timestamp"))
            & (F.col("tpep_pickup_datetime") < F.lit("2024-03-01 00:00:00").cast("timestamp"))
        )
        .count()
    )
    # Count exact Iceberg data files in the 2024-02 hidden partition (months offset for 2024-02 = 649).
    feb_files = _count_table_files(
        spark,
        bronze_table,
        partition_filter="partition.tpep_pickup_datetime_month = (2024 - 1970) * 12 + 1",
    )
    if feb_files <= 0:
        feb_files = max(1, bronze_files_all // max(len(config.months), 1))

    _record(
        experiment_group="partition_column_pruning",
        variant="baseline_full_scan_all_cols",
        elapsed_sec=full_scan_sec,
        rows_processed=bronze_rows,
        files_scanned=bronze_files_all,
        baseline_sec=full_scan_sec,
        notes="Non-pushdown date_format() filter scanning all 3 months and wide column set",
        plan_text=full_scan_plan,
        operator_hint="BatchScan",
    )
    _record(
        experiment_group="partition_column_pruning",
        variant="opt_partition_and_column_pruning",
        elapsed_sec=pruned_sec,
        rows_processed=pruned_rows,
        files_scanned=feb_files,
        baseline_sec=full_scan_sec,
        notes="Iceberg months(tpep_pickup_datetime) partition pruning (2024-02 only) + 3-column projection",
        plan_text=pruned_plan,
        operator_hint="BatchScan",
    )

    # =========================================================================
    # Experiment 4: Small File Compaction (Fragmented vs Iceberg rewrite_data_files)
    # =========================================================================
    if compaction_detail is not None:
        comp_rows = compaction_detail["rows_processed"]
        _record(
            experiment_group="small_file_compaction",
            variant="baseline_fragmented_small_files",
            elapsed_sec=compaction_detail["query_sec_before"],
            rows_processed=comp_rows,
            files_scanned=compaction_detail["files_before"],
            baseline_sec=compaction_detail["query_sec_before"],
            notes=f"Fragmented Iceberg partition with {compaction_detail['files_before']} small Parquet files",
            plan_text=compaction_detail["plan_before"],
            operator_hint="BatchScan",
        )
        _record(
            experiment_group="small_file_compaction",
            variant="opt_iceberg_rewrite_data_files",
            elapsed_sec=compaction_detail["query_sec_after"],
            rows_processed=comp_rows,
            files_scanned=compaction_detail["files_after"],
            baseline_sec=compaction_detail["query_sec_before"],
            notes=(
                f"After Iceberg binpack rewrite_data_files: "
                f"{compaction_detail['files_before']} -> {compaction_detail['files_after']} files"
            ),
            plan_text=compaction_detail["plan_after"],
            operator_hint="BatchScan",
        )

    # Export CSV & Explain Plan JSON
    bench_df = pd.DataFrame(bench_rows)
    bench_df.to_csv(config.output_dir / "tuning_benchmarks.csv", index=False)
    (config.output_dir / "tuning_explain_plans.json").write_text(
        json.dumps(plan_records, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    return {
        "benchmarks": bench_rows,
        "plans": plan_records,
    }
