"""Unit tests for deterministic synthetic NYC TLC demo dataset generation."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from tlc_lakehouse.demo_data import TLC_PARQUET_SCHEMA, generate_demo_dataset


def test_demo_dataset_creates_all_files_and_matching_schema(tmp_path: Path) -> None:
    out_dir = generate_demo_dataset(tmp_path / "demo_raw", rows_per_month=500, seed=7)

    assert (out_dir / "taxi_zone_lookup.csv").is_file()
    zones = pd.read_csv(out_dir / "taxi_zone_lookup.csv")
    assert list(zones.columns) == ["LocationID", "Borough", "Zone", "service_zone"]
    assert len(zones) >= 40

    for month in ("2024-01", "2024-02", "2024-03"):
        p = out_dir / f"yellow_tripdata_{month}.parquet"
        assert p.is_file()
        pf = pq.ParquetFile(p)
        assert pf.schema_arrow.names == TLC_PARQUET_SCHEMA.names
        assert pf.metadata.num_rows > 500  # includes injected duplicates


def test_demo_dataset_is_deterministic_and_contains_dirty_and_skewed_data(tmp_path: Path) -> None:
    dir_a = generate_demo_dataset(tmp_path / "a", rows_per_month=800, seed=42)
    dir_b = generate_demo_dataset(tmp_path / "b", rows_per_month=800, seed=42)

    df_a = pd.read_parquet(dir_a / "yellow_tripdata_2024-01.parquet")
    df_b = pd.read_parquet(dir_b / "yellow_tripdata_2024-01.parquet")
    pd.testing.assert_frame_equal(df_a, df_b)

    # Verify all dirty-data failure modes are present
    assert (df_a["fare_amount"] <= 0).sum() > 0
    assert ((df_a["trip_distance"] <= 0) | (df_a["trip_distance"] > 200)).sum() > 0
    assert (df_a["tpep_dropoff_datetime"] <= df_a["tpep_pickup_datetime"]).sum() > 0
    assert (df_a["PULocationID"].isin([264, 999])).sum() > 0

    # Verify hotspot skew: top 5 zones account for > 30% of valid pickups
    valid = df_a[~df_a["PULocationID"].isin([264, 999])]
    top5_share = valid["PULocationID"].value_counts().head(5).sum() / len(valid)
    assert top5_share > 0.30
