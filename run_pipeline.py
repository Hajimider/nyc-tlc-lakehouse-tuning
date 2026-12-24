"""CLI entrypoint for NYC TLC Lakehouse pipeline, Iceberg v2 ops, and Spark SQL benchmarks."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Allow running directly via `python run_pipeline.py` without prior editable install.
_PROJECT_ROOT = Path(__file__).resolve().parent
_SRC_DIR = _PROJECT_ROOT / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from benchmarks.run_tuning_bench import run_tuning_benchmarks  # noqa: E402
from tlc_lakehouse.config import PipelineConfig  # noqa: E402
from tlc_lakehouse.demo_data import generate_demo_dataset  # noqa: E402
from tlc_lakehouse.iceberg_ops import run_all_iceberg_ops  # noqa: E402
from tlc_lakehouse.pipeline import run_lakehouse_pipeline, write_lakehouse_summary  # noqa: E402
from tlc_lakehouse.spark_session import create_spark_session, stop_spark_session  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run NYC TLC Lakehouse (PySpark 3.5 + Apache Iceberg v2) pipeline & tuning benchmarks."
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--demo",
        action="store_true",
        help="Generate deterministic synthetic NYC TLC Q1 2024 data and run end-to-end.",
    )
    mode_group.add_argument(
        "--full",
        action="store_true",
        help="Run on real NYC TLC 2024 Q1 (~9.55M rows) Parquet files in data/raw/.",
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Raw input directory.")
    parser.add_argument("--warehouse-dir", type=Path, default=None, help="Iceberg warehouse path.")
    parser.add_argument("--output-dir", type=Path, default=Path("outputs"), help="Artifacts output dir.")
    parser.add_argument("--driver-memory", type=str, default=None, help="Spark driver memory (e.g. 3g).")
    parser.add_argument("--master", type=str, default="local[4]", help="Spark master URL (default: local[4]).")
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=None,
        help="spark.sql.shuffle.partitions value.",
    )
    parser.add_argument(
        "--demo-rows-per-month",
        type=int,
        default=12_000,
        help="Synthetic rows per month in --demo mode.",
    )
    parser.add_argument(
        "--small-files",
        type=int,
        default=72,
        help="Number of fragmented small files to create for compaction proof.",
    )
    parser.add_argument(
        "--skip-benchmarks",
        action="store_true",
        help="Skip Spark SQL tuning benchmarks.",
    )
    parser.add_argument(
        "--only-benchmarks",
        action="store_true",
        help="Re-run only Spark SQL tuning benchmarks against an existing Iceberg warehouse.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    mode = "full" if args.full else "demo"

    if mode == "demo":
        raw_dir = args.data_dir or Path("data/demo_raw")
        warehouse_dir = args.warehouse_dir or Path("data/demo_warehouse")
        shuffle_partitions = args.shuffle_partitions or 8
        driver_memory = args.driver_memory or "2g"
    else:
        raw_dir = args.data_dir or Path("data/raw")
        warehouse_dir = args.warehouse_dir or Path("data/iceberg_warehouse")
        shuffle_partitions = args.shuffle_partitions or 24
        driver_memory = args.driver_memory or "3g"

    config = PipelineConfig(
        mode=mode,
        raw_dir=raw_dir,
        warehouse_dir=warehouse_dir,
        output_dir=args.output_dir,
        master=args.master,
        driver_memory=driver_memory,
        shuffle_partitions=shuffle_partitions,
        demo_rows_per_month=args.demo_rows_per_month,
    )

    if not args.only_benchmarks:
        if mode == "demo":
            print(f"[1/4] Generating deterministic demo dataset in {config.raw_dir} ...")
            generate_demo_dataset(
                raw_dir=config.raw_dir,
                months=config.months,
                rows_per_month=config.demo_rows_per_month,
                seed=config.demo_seed,
            )
        else:
            print(f"[1/4] Using real NYC TLC 2024 Q1 dataset in {config.raw_dir} ...")

    spark = create_spark_session(
        app_name=f"nyc-tlc-lakehouse-{mode}",
        warehouse_dir=config.warehouse_dir,
        catalog_name=config.catalog_name,
        master=config.master,
        driver_memory=config.driver_memory,
        shuffle_partitions=config.shuffle_partitions,
    )

    try:
        if args.only_benchmarks:
            print("[Benchmarks Only] Running compaction proof + Spark SQL tuning benchmarks ...")
            from tlc_lakehouse.iceberg_ops import run_compaction_proof

            compaction_detail = run_compaction_proof(
                spark,
                config,
                num_small_files=args.small_files,
                compaction_month=config.backfill_month,
            )
            audit_path = config.output_dir / "iceberg_ops_audit.json"
            if audit_path.is_file():
                audit_payload = json.loads(audit_path.read_text(encoding="utf-8"))
                audit_payload["compaction"] = {
                    "files_before": compaction_detail["files_before"],
                    "files_after": compaction_detail["files_after"],
                    "query_sec_before": compaction_detail["query_sec_before"],
                    "query_sec_after": compaction_detail["query_sec_after"],
                    "speedup": compaction_detail["speedup"],
                }
                audit_path.write_text(
                    json.dumps(audit_payload, indent=2, ensure_ascii=False), encoding="utf-8"
                )
            bench_res = run_tuning_benchmarks(
                spark,
                config,
                compaction_detail=compaction_detail,
            )
            print(f"Completed {len(bench_res['benchmarks'])} benchmark variants.")
            return 0

        print("[2/4] Running Bronze -> Quarantine & Silver MERGE INTO -> Backfill -> Gold ...")
        pipeline_res = run_lakehouse_pipeline(spark, config)

        print("[3/4] Running Apache Iceberg v2 Ops (Time Travel, Schema Evolution, Compaction) ...")
        iceberg_res = run_all_iceberg_ops(
            spark,
            config,
            num_small_files=args.small_files,
        )

        summary = write_lakehouse_summary(
            config=config,
            gold_metrics=pipeline_res["gold_metrics"],
            backfill_result=pipeline_res["backfill_result"],
            iceberg_audit=iceberg_res["audit"],
        )

        if not args.skip_benchmarks:
            print("[4/4] Running Spark SQL Performance Tuning Benchmark Suite ...")
            bench_res = run_tuning_benchmarks(
                spark,
                config,
                compaction_detail=iceberg_res["compaction_detail"],
            )
            print(f"Completed {len(bench_res['benchmarks'])} benchmark variants.")
        else:
            print("[4/4] Skipping tuning benchmarks (--skip-benchmarks).")

        print("\n=== Lakehouse Summary ===")
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    raise SystemExit(main())
