"""Deterministic synthetic NYC TLC Q1 2024 dataset generator for --demo and CI."""

from __future__ import annotations

import calendar
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Representative NYC taxi zones including top Manhattan/Airport hotspots and Unknown/N/A rows.
DEMO_ZONES: list[tuple[int, str | None, str | None, str | None]] = [
    (132, "Queens", "JFK Airport", "Airports"),
    (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (162, "Manhattan", "Midtown East", "Yellow Zone"),
    (186, "Manhattan", "Penn Station/Madison Sq West", "Yellow Zone"),
    (230, "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (142, "Manhattan", "Lincoln Square East", "Yellow Zone"),
    (170, "Manhattan", "Murray Hill", "Yellow Zone"),
    (239, "Manhattan", "Upper West Side South", "Yellow Zone"),
    (163, "Manhattan", "Midtown North", "Yellow Zone"),
    (234, "Manhattan", "Union Sq", "Yellow Zone"),
    (141, "Manhattan", "Lenox Hill West", "Yellow Zone"),
    (68, "Manhattan", "East Chelsea", "Yellow Zone"),
    (79, "Manhattan", "East Village", "Yellow Zone"),
    (107, "Manhattan", "Gramercy", "Yellow Zone"),
    (48, "Manhattan", "Clinton East", "Yellow Zone"),
    (249, "Manhattan", "West Village", "Yellow Zone"),
    (113, "Manhattan", "Greenwich Village North", "Yellow Zone"),
    (114, "Manhattan", "Greenwich Village South", "Yellow Zone"),
    (13, "Manhattan", "Battery Park City", "Yellow Zone"),
    (87, "Manhattan", "Financial District North", "Yellow Zone"),
    (261, "Manhattan", "World Trade Center", "Yellow Zone"),
    (181, "Brooklyn", "Park Slope", "Boro Zone"),
    (255, "Brooklyn", "Williamsburg (North Side)", "Boro Zone"),
    (256, "Brooklyn", "Williamsburg (South Side)", "Boro Zone"),
    (61, "Brooklyn", "Crown Heights North", "Boro Zone"),
    (33, "Brooklyn", "Brooklyn Heights", "Boro Zone"),
    (7, "Queens", "Astoria", "Boro Zone"),
    (145, "Queens", "Long Island City/Hunters Point", "Boro Zone"),
    (95, "Queens", "Forest Hills", "Boro Zone"),
    (42, "Manhattan", "Central Harlem North", "Boro Zone"),
    (74, "Manhattan", "East Harlem North", "Boro Zone"),
    (116, "Manhattan", "Hamilton Heights", "Boro Zone"),
    (69, "Bronx", "East Concourse/Concourse Village", "Boro Zone"),
    (159, "Bronx", "Melrose South", "Boro Zone"),
    (168, "Bronx", "Mott Haven/Port Morris", "Boro Zone"),
    (1, "EWR", "Newark Airport", "EWR"),
    (206, "Staten Island", "Saint George/New Brighton", "Boro Zone"),
    (264, "Unknown", None, None),
    (265, None, "Outside of NYC", None),
]

TLC_PARQUET_SCHEMA = pa.schema(
    [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", pa.timestamp("us")),
        ("tpep_dropoff_datetime", pa.timestamp("us")),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.large_string()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("congestion_surcharge", pa.float64()),
        ("Airport_fee", pa.float64()),
    ]
)

# Realistic diurnal hourly demand weights (0..23)
_HOUR_WEIGHTS = np.array(
    [
        0.020, 0.014, 0.010, 0.008, 0.009, 0.015,
        0.030, 0.048, 0.058, 0.056, 0.052, 0.053,
        0.056, 0.058, 0.060, 0.062, 0.063, 0.068,
        0.072, 0.065, 0.055, 0.047, 0.039, 0.028,
    ],
    dtype=np.float64,
)
_HOUR_WEIGHTS /= _HOUR_WEIGHTS.sum()


def _valid_zone_ids_and_skew_probs() -> tuple[np.ndarray, np.ndarray]:
    """Generate heavily skewed Zipf-like pickup probabilities mirroring Manhattan/JFK hotspots."""
    valid_zones = [z[0] for z in DEMO_ZONES if z[0] not in (264, 265)]
    ranks = np.arange(1, len(valid_zones) + 1, dtype=np.float64)
    # Power-law concentration: top 5 zones account for ~40-45% of pickups.
    weights = 1.0 / np.power(ranks, 1.15)
    weights[0] *= 1.8  # JFK Airport hotspot
    weights[1] *= 1.5  # Upper East Side South hotspot
    weights[2] *= 1.4  # Midtown Center hotspot
    weights /= weights.sum()
    return np.array(valid_zones, dtype=np.int32), weights


def _build_month_dataframe(
    month: str,
    n_rows: int,
    rng: np.random.Generator,
) -> pd.DataFrame:
    """Create one month of synthetic NYC TLC trip data with known dirty-record slices."""
    year, month_num = (int(x) for x in month.split("-"))
    days_in_month = calendar.monthrange(year, month_num)[1]
    base_ts = pd.Timestamp(year=year, month=month_num, day=1, hour=0, minute=0, second=0)

    valid_ids, pu_probs = _valid_zone_ids_and_skew_probs()
    do_probs = np.sqrt(pu_probs)
    do_probs /= do_probs.sum()

    day_offsets = rng.integers(0, days_in_month, size=n_rows)
    hours = rng.choice(24, size=n_rows, p=_HOUR_WEIGHTS)
    minutes = rng.integers(0, 60, size=n_rows)
    seconds = rng.integers(0, 60, size=n_rows)
    total_secs = day_offsets * 86400 + hours * 3600 + minutes * 60 + seconds
    pickup_dt = base_ts + pd.to_timedelta(total_secs, unit="s")

    pu_ids = rng.choice(valid_ids, size=n_rows, p=pu_probs).astype(np.int32)
    do_ids = rng.choice(valid_ids, size=n_rows, p=do_probs).astype(np.int32)

    is_airport = np.isin(pu_ids, [132, 138])
    trip_distance = np.where(
        is_airport,
        np.round(rng.lognormal(mean=2.45, sigma=0.35, size=n_rows).clip(3.5, 45.0), 2),
        np.round(rng.lognormal(mean=0.75, sigma=0.65, size=n_rows).clip(0.3, 30.0), 2),
    )

    duration_sec = np.clip(
        (trip_distance * rng.uniform(160.0, 320.0, size=n_rows) + rng.uniform(90.0, 420.0, size=n_rows)).astype(
            np.int64
        ),
        60,
        7200,
    )
    dropoff_dt = pickup_dt + pd.to_timedelta(duration_sec, unit="s")

    fare_amount = np.round(3.0 + trip_distance * 2.85 + (duration_sec / 60.0) * 0.45, 2)
    extra = rng.choice([0.0, 1.0, 2.5], size=n_rows, p=[0.55, 0.30, 0.15])
    mta_tax = np.full(n_rows, 0.5, dtype=np.float64)
    improvement_surcharge = np.full(n_rows, 1.0, dtype=np.float64)
    congestion_surcharge = np.where(is_airport, 0.0, 2.5)
    airport_fee = np.where(is_airport, 1.75, 0.0)
    tolls_amount = np.where(is_airport & (rng.random(n_rows) < 0.45), 6.94, 0.0)

    payment_type = rng.choice([1, 2, 3, 4], size=n_rows, p=[0.78, 0.19, 0.02, 0.01]).astype(np.int64)
    card_tip_rate = rng.uniform(0.15, 0.25, size=n_rows)
    tip_amount = np.where(payment_type == 1, np.round(fare_amount * card_tip_rate, 2), 0.0)
    total_amount = np.round(
        fare_amount
        + extra
        + mta_tax
        + tip_amount
        + tolls_amount
        + improvement_surcharge
        + congestion_surcharge
        + airport_fee,
        2,
    )

    df = pd.DataFrame(
        {
            "VendorID": rng.choice([1, 2], size=n_rows, p=[0.26, 0.74]).astype(np.int32),
            "tpep_pickup_datetime": pickup_dt,
            "tpep_dropoff_datetime": dropoff_dt,
            "passenger_count": rng.choice([1, 2, 3, 4], size=n_rows, p=[0.72, 0.17, 0.07, 0.04]).astype(
                np.int64
            ),
            "trip_distance": trip_distance.astype(np.float64),
            "RatecodeID": np.where(is_airport, 2, 1).astype(np.int64),
            "store_and_fwd_flag": pd.Series(["N"] * n_rows, dtype="object"),
            "PULocationID": pu_ids,
            "DOLocationID": do_ids,
            "payment_type": payment_type,
            "fare_amount": fare_amount.astype(np.float64),
            "extra": extra.astype(np.float64),
            "mta_tax": mta_tax,
            "tip_amount": tip_amount.astype(np.float64),
            "tolls_amount": tolls_amount.astype(np.float64),
            "improvement_surcharge": improvement_surcharge,
            "total_amount": total_amount.astype(np.float64),
            "congestion_surcharge": congestion_surcharge.astype(np.float64),
            "Airport_fee": airport_fee.astype(np.float64),
        }
    )

    # Inject deterministic bad records across every quarantine rule (~4.5% total).
    bad_fare_n = max(10, int(n_rows * 0.014))
    bad_dist_n = max(10, int(n_rows * 0.015))
    bad_time_n = max(6, int(n_rows * 0.006))
    bad_zone_n = max(8, int(n_rows * 0.008))
    dup_n = max(4, int(n_rows * 0.002))

    cursor = 0
    # 1. Negative / zero fare or negative total_amount
    idx = slice(cursor, cursor + bad_fare_n)
    df.loc[idx, "fare_amount"] = -12.5
    df.loc[idx, "total_amount"] = -10.0
    cursor += bad_fare_n

    # 2. Non-positive or extreme (> 200 mi) trip distance
    half_dist = bad_dist_n // 2
    df.loc[cursor : cursor + half_dist - 1, "trip_distance"] = 0.0
    df.loc[cursor + half_dist : cursor + bad_dist_n - 1, "trip_distance"] = 245.6
    cursor += bad_dist_n

    # 3. Inverted dropoff <= pickup or timestamp outside 2024 Q1
    half_time = bad_time_n // 2
    inv_slice = slice(cursor, cursor + half_time - 1)
    df.loc[inv_slice, "tpep_dropoff_datetime"] = df.loc[inv_slice, "tpep_pickup_datetime"] - pd.Timedelta(
        minutes=5
    )
    oob_slice = slice(cursor + half_time, cursor + bad_time_n - 1)
    df.loc[oob_slice, "tpep_pickup_datetime"] = pd.Timestamp("2023-12-31 23:45:00")
    df.loc[oob_slice, "tpep_dropoff_datetime"] = pd.Timestamp("2023-12-31 23:55:00")
    cursor += bad_time_n

    # 4. Unknown / unmapped pickup zone (264 = Unknown, 999 = missing from dim table)
    half_zone = bad_zone_n // 2
    df.loc[cursor : cursor + half_zone - 1, "PULocationID"] = 264
    df.loc[cursor + half_zone : cursor + bad_zone_n - 1, "PULocationID"] = 999
    cursor += bad_zone_n

    # 5. Exact duplicate valid records to exercise deduplication + MERGE INTO safety
    dup_rows = df.iloc[cursor : cursor + dup_n].copy()
    df = pd.concat([df, dup_rows], ignore_index=True)

    return df


def generate_demo_dataset(
    raw_dir: str | Path,
    months: tuple[str, ...] = ("2024-01", "2024-02", "2024-03"),
    rows_per_month: int = 12_000,
    seed: int = 42,
) -> Path:
    """Generate deterministic NYC TLC demo parquet files and taxi_zone_lookup.csv."""
    out_dir = Path(raw_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    zones_df = pd.DataFrame(DEMO_ZONES, columns=["LocationID", "Borough", "Zone", "service_zone"])
    zones_df.to_csv(out_dir / "taxi_zone_lookup.csv", index=False)

    rng = np.random.default_rng(seed)
    for month in months:
        month_df = _build_month_dataframe(month=month, n_rows=rows_per_month, rng=rng)
        table = pa.Table.from_pandas(month_df, schema=TLC_PARQUET_SCHEMA, preserve_index=False)
        pq.write_table(table, out_dir / f"yellow_tripdata_{month}.parquet")

    return out_dir
