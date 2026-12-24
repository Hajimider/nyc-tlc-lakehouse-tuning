"""Configuration for the NYC TLC Lakehouse pipeline and benchmarks."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_MONTHS: tuple[str, ...] = ("2024-01", "2024-02", "2024-03")
DEFAULT_ICEBERG_MAVEN_COORD = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"


@dataclass(slots=True)
class PipelineConfig:
    """Runtime configuration using portable relative paths and environment overrides."""

    mode: str = "demo"
    raw_dir: Path = field(default_factory=lambda: Path(os.environ.get("TLC_DATA_DIR", "data/raw")))
    warehouse_dir: Path = field(
        default_factory=lambda: Path(
            os.environ.get("TLC_WAREHOUSE_DIR", "data/iceberg_warehouse")
        )
    )
    output_dir: Path = field(
        default_factory=lambda: Path(os.environ.get("TLC_OUTPUT_DIR", "outputs"))
    )
    catalog_name: str = "local"
    namespace: str = "lakehouse"
    months: tuple[str, ...] = DEFAULT_MONTHS
    backfill_month: str = "2024-02"
    driver_memory: str = field(
        default_factory=lambda: os.environ.get("SPARK_DRIVER_MEMORY", "3g")
    )
    shuffle_partitions: int = field(
        default_factory=lambda: int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "24"))
    )
    master: str = field(default_factory=lambda: os.environ.get("SPARK_MASTER", "local[4]"))
    demo_rows_per_month: int = 12_000
    demo_seed: int = 42

    @property
    def fq_namespace(self) -> str:
        return f"{self.catalog_name}.{self.namespace}"

    def table_name(self, name: str) -> str:
        return f"{self.fq_namespace}.{name}"

    def ensure_directories(self) -> None:
        self.warehouse_dir.mkdir(parents=True, exist_ok=True)
        self.output_dir.mkdir(parents=True, exist_ok=True)
