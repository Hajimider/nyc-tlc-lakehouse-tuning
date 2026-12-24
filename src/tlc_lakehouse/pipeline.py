"""End-to-end PySpark 3.5 + Apache Iceberg v2 Lakehouse pipeline (Bronze -> Silver -> Gold)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from tlc_lakehouse.config import PipelineConfig

QUARANTINE_RULE_DESCRIPTIONS: dict[str, str] = {
    "non_positive_fare_or_total": "Fare amount <= 0, null fare, or negative/null total_amount",
    "invalid_trip_distance": "Trip distance <= 0, null, or extreme outlier > 200 miles",
    "invalid_trip_time_or_window": (
        "Dropoff <= pickup timestamp or pickup outside 2024-01-01 to 2024-03-31"
    ),
    "unknown_or_missing_pickup_zone": (
        "Missing PULocationID or mapped to Unknown/N/A taxi zone (e.g. 264/265)"
    ),
    "duplicate_trip_record": "Exact duplicate trip_key detected within source monthly batch",
}

Q1_START_TS = "2024-01-01 00:00:00"
Q1_END_TS = "2024-04-01 00:00:00"


def _spark_path(path: Path) -> str:
    return path.resolve().as_posix()


def _normalize_raw_trip_df(df: DataFrame, source_month: str) -> DataFrame:
    """Standardize column casing and timestamp types across monthly TLC parquet files."""
    col_lookup = {c.lower(): c for c in df.columns}
    airport_col = col_lookup.get("airport_fee", "Airport_fee")

    return df.select(
        F.col("VendorID").cast("int").alias("VendorID"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("tpep_pickup_datetime"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("tpep_dropoff_datetime"),
        F.col("passenger_count").cast("bigint").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
        F.col("RatecodeID").cast("bigint").alias("RatecodeID"),
        F.col("store_and_fwd_flag").cast("string").alias("store_and_fwd_flag"),
        F.col("PULocationID").cast("int").alias("PULocationID"),
        F.col("DOLocationID").cast("int").alias("DOLocationID"),
        F.col("payment_type").cast("bigint").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("extra").cast("double").alias("extra"),
        F.col("mta_tax").cast("double").alias("mta_tax"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("tolls_amount").cast("double").alias("tolls_amount"),
        F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col(airport_col).cast("double").alias("airport_fee"),
        F.lit(source_month).alias("source_month"),
        F.current_timestamp().alias("ingested_at"),
    )


def initialize_namespace_and_tables(spark: SparkSession, config: PipelineConfig) -> None:
    """Create Iceberg namespace and core Bronze/Quarantine/Silver v2 tables cleanly."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.fq_namespace}")

    for tbl in (
        "bronze_trips",
        "dim_taxi_zones",
        "quarantine_trips",
        "silver_trips_clean",
        "gold_borough_kpi",
        "gold_zone_hourly_demand",
        "gold_top_zones_skew",
    ):
        spark.sql(f"DROP TABLE IF EXISTS {config.table_name(tbl)}")

    spark.sql(
        f"""
        CREATE TABLE {config.table_name('bronze_trips')} (
            VendorID INT,
            tpep_pickup_datetime TIMESTAMP,
            tpep_dropoff_datetime TIMESTAMP,
            passenger_count BIGINT,
            trip_distance DOUBLE,
            RatecodeID BIGINT,
            store_and_fwd_flag STRING,
            PULocationID INT,
            DOLocationID INT,
            payment_type BIGINT,
            fare_amount DOUBLE,
            extra DOUBLE,
            mta_tax DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            improvement_surcharge DOUBLE,
            total_amount DOUBLE,
            congestion_surcharge DOUBLE,
            airport_fee DOUBLE,
            source_month STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (months(tpep_pickup_datetime))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'snappy'
        )
        """
    )

    spark.sql(
        f"""
        CREATE TABLE {config.table_name('quarantine_trips')} (
            source_month STRING,
            quarantine_rule STRING,
            VendorID INT,
            tpep_pickup_datetime TIMESTAMP,
            tpep_dropoff_datetime TIMESTAMP,
            PULocationID INT,
            DOLocationID INT,
            trip_distance DOUBLE,
            fare_amount DOUBLE,
            total_amount DOUBLE,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (source_month)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'snappy'
        )
        """
    )

    spark.sql(
        f"""
        CREATE TABLE {config.table_name('silver_trips_clean')} (
            trip_key STRING,
            pickup_month STRING,
            pickup_hour INT,
            VendorID INT,
            tpep_pickup_datetime TIMESTAMP,
            tpep_dropoff_datetime TIMESTAMP,
            trip_duration_min DOUBLE,
            passenger_count BIGINT,
            trip_distance DOUBLE,
            RatecodeID BIGINT,
            PULocationID INT,
            DOLocationID INT,
            pu_borough STRING,
            pu_zone STRING,
            do_borough STRING,
            do_zone STRING,
            payment_type BIGINT,
            fare_amount DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            total_amount DOUBLE,
            tip_pct DOUBLE,
            source_month STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (pickup_month)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.merge.mode' = 'copy-on-write',
            'write.parquet.compression-codec' = 'snappy'
        )
        """
    )


def load_dim_taxi_zones(spark: SparkSession, config: PipelineConfig) -> int:
    """Load taxi_zone_lookup.csv into local.lakehouse.dim_taxi_zones."""
    zones_path = config.raw_dir / "taxi_zone_lookup.csv"
    if not zones_path.is_file():
        raise FileNotFoundError(f"Zone lookup CSV not found: {zones_path}")

    zones_df = (
        spark.read.option("header", "true")
        .csv(_spark_path(zones_path))
        .select(
            F.col("LocationID").cast("int").alias("LocationID"),
            F.trim(F.col("Borough")).alias("Borough"),
            F.trim(F.col("Zone")).alias("Zone"),
            F.trim(F.col("service_zone")).alias("service_zone"),
        )
    )
    zones_df.writeTo(config.table_name("dim_taxi_zones")).using("iceberg").tableProperty(
        "format-version", "2"
    ).createOrReplace()
    return zones_df.count()


def load_bronze_month(spark: SparkSession, config: PipelineConfig, month: str) -> int:
    """Append one monthly parquet file into hidden-partitioned bronze_trips."""
    parquet_path = config.raw_dir / f"yellow_tripdata_{month}.parquet"
    if not parquet_path.is_file():
        raise FileNotFoundError(f"Monthly parquet file not found: {parquet_path}")

    raw_df = spark.read.parquet(_spark_path(parquet_path))
    norm_df = _normalize_raw_trip_df(raw_df, source_month=month)
    # Fanout writer avoids sorting millions of rows in memory when a handful of records spill across months.
    norm_df.writeTo(config.table_name("bronze_trips")).option("fanout-enabled", "true").append()
    return spark.table(config.table_name("bronze_trips")).where(
        F.col("source_month") == month
    ).count()


def _prepare_month_classified(
    spark: SparkSession,
    config: PipelineConfig,
    month: str,
) -> tuple[DataFrame, DataFrame]:
    """Apply quality gate + deterministic deduplication for one Bronze source month."""
    bronze = spark.table(config.table_name("bronze_trips")).where(F.col("source_month") == month)
    zones = spark.table(config.table_name("dim_taxi_zones"))

    pu_zones = zones.select(
        F.col("LocationID").alias("_pu_loc_id"),
        F.col("Borough").alias("pu_borough"),
        F.col("Zone").alias("pu_zone"),
    )
    do_zones = zones.select(
        F.col("LocationID").alias("_do_loc_id"),
        F.col("Borough").alias("do_borough"),
        F.col("Zone").alias("do_zone"),
    )

    enriched = (
        bronze.join(F.broadcast(pu_zones), bronze["PULocationID"] == pu_zones["_pu_loc_id"], "left")
        .join(F.broadcast(do_zones), bronze["DOLocationID"] == do_zones["_do_loc_id"], "left")
        .drop("_pu_loc_id", "_do_loc_id")
    )

    rule_non_positive_fare = (
        F.col("fare_amount").isNull()
        | (F.col("fare_amount") <= 0.0)
        | F.col("total_amount").isNull()
        | (F.col("total_amount") < 0.0)
    )
    rule_invalid_distance = (
        F.col("trip_distance").isNull()
        | (F.col("trip_distance") <= 0.0)
        | (F.col("trip_distance") > 200.0)
    )
    rule_invalid_time = (
        F.col("tpep_pickup_datetime").isNull()
        | F.col("tpep_dropoff_datetime").isNull()
        | (F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime"))
        | (F.col("tpep_pickup_datetime") < F.lit(Q1_START_TS).cast("timestamp"))
        | (F.col("tpep_pickup_datetime") >= F.lit(Q1_END_TS).cast("timestamp"))
    )
    rule_unknown_zone = (
        F.col("PULocationID").isNull()
        | F.col("pu_borough").isNull()
        | F.col("pu_borough").isin("Unknown", "N/A", "")
        | F.col("pu_zone").isNull()
        | (F.col("pu_zone") == "")
    )

    classified = enriched.withColumn(
        "quarantine_rule",
        F.when(rule_non_positive_fare, F.lit("non_positive_fare_or_total"))
        .when(rule_invalid_distance, F.lit("invalid_trip_distance"))
        .when(rule_invalid_time, F.lit("invalid_trip_time_or_window"))
        .when(rule_unknown_zone, F.lit("unknown_or_missing_pickup_zone"))
        .otherwise(F.lit(None).cast("string")),
    )

    rule_bad = classified.where(F.col("quarantine_rule").isNotNull()).select(
        "source_month",
        "quarantine_rule",
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "fare_amount",
        "total_amount",
        "ingested_at",
    )

    valid_with_key = classified.where(F.col("quarantine_rule").isNull()).withColumn(
        "trip_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("VendorID").cast("string"), F.lit("-1")),
                F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM-dd HH:mm:ss.SSSSSS"),
                F.date_format(F.col("tpep_dropoff_datetime"), "yyyy-MM-dd HH:mm:ss.SSSSSS"),
                F.coalesce(F.col("PULocationID").cast("string"), F.lit("-1")),
                F.coalesce(F.col("DOLocationID").cast("string"), F.lit("-1")),
                F.coalesce(F.col("trip_distance").cast("string"), F.lit("")),
                F.coalesce(F.col("fare_amount").cast("string"), F.lit("")),
                F.coalesce(F.col("total_amount").cast("string"), F.lit("")),
                F.coalesce(F.col("payment_type").cast("string"), F.lit("-1")),
                F.coalesce(F.col("passenger_count").cast("string"), F.lit("-1")),
            ),
            256,
        ),
    )

    dedup_win = Window.partitionBy("trip_key").orderBy(F.col("ingested_at").asc())
    ranked = valid_with_key.withColumn("_rn", F.row_number().over(dedup_win))

    dup_bad = (
        ranked.where(F.col("_rn") > 1)
        .withColumn("quarantine_rule", F.lit("duplicate_trip_record"))
        .select(
            "source_month",
            "quarantine_rule",
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_distance",
            "fare_amount",
            "total_amount",
            "ingested_at",
        )
    )

    quarantine_df = rule_bad.unionByName(dup_bad)

    silver_df = (
        ranked.where(F.col("_rn") == 1)
        .select(
            F.col("trip_key"),
            F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM").alias("pickup_month"),
            F.hour(F.col("tpep_pickup_datetime")).cast("int").alias("pickup_hour"),
            F.col("VendorID"),
            F.col("tpep_pickup_datetime"),
            F.col("tpep_dropoff_datetime"),
            F.round(
                (
                    F.unix_timestamp(F.col("tpep_dropoff_datetime"))
                    - F.unix_timestamp(F.col("tpep_pickup_datetime"))
                )
                / 60.0,
                2,
            ).alias("trip_duration_min"),
            F.col("passenger_count"),
            F.col("trip_distance"),
            F.col("RatecodeID"),
            F.col("PULocationID"),
            F.col("DOLocationID"),
            F.col("pu_borough"),
            F.col("pu_zone"),
            F.coalesce(F.col("do_borough"), F.lit("Unknown")).alias("do_borough"),
            F.coalesce(F.col("do_zone"), F.lit("Unknown")).alias("do_zone"),
            F.col("payment_type"),
            F.col("fare_amount"),
            F.coalesce(F.col("tip_amount"), F.lit(0.0)).alias("tip_amount"),
            F.coalesce(F.col("tolls_amount"), F.lit(0.0)).alias("tolls_amount"),
            F.col("total_amount"),
            F.when(
                (F.col("payment_type") == 1) & (F.col("fare_amount") > 0.0),
                F.round(F.coalesce(F.col("tip_amount"), F.lit(0.0)) / F.col("fare_amount") * 100.0, 2),
            )
            .otherwise(F.lit(None).cast("double"))
            .alias("tip_pct"),
            F.col("source_month"),
            F.col("ingested_at"),
        )
    )

    return quarantine_df, silver_df


def merge_month_into_silver(
    spark: SparkSession,
    config: PipelineConfig,
    month: str,
    write_quarantine: bool = True,
) -> dict[str, int]:
    """Run quality gate + Iceberg MERGE INTO for one monthly batch."""
    quarantine_df, silver_df = _prepare_month_classified(spark, config, month)

    # Spill staging batch to disk rather than pinning millions of rows in JVM heap.
    silver_staged = silver_df.persist(StorageLevel.DISK_ONLY)
    try:
        quarantined_count = 0
        if write_quarantine:
            quarantine_df.writeTo(config.table_name("quarantine_trips")).append()
            quarantined_count = (
                spark.table(config.table_name("quarantine_trips"))
                .where(F.col("source_month") == month)
                .count()
            )

        staging_count = silver_staged.count()
        view_name = f"stg_silver_{month.replace('-', '_')}"
        silver_staged.createOrReplaceTempView(view_name)

        silver_table = config.table_name("silver_trips_clean")
        spark.sql(
            f"""
            MERGE INTO {silver_table} AS target
            USING {view_name} AS source
            ON target.pickup_month = source.pickup_month
               AND target.trip_key = source.trip_key
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        spark.catalog.dropTempView(view_name)
    finally:
        silver_staged.unpersist()

    return {
        "month": month,
        "staged_clean_rows": staging_count,
        "quarantined_rows": quarantined_count,
    }


def verify_idempotent_backfill(
    spark: SparkSession,
    config: PipelineConfig,
    backfill_month: str | None = None,
) -> dict[str, Any]:
    """Re-run MERGE INTO for a historical month and verify zero row delta."""
    month = backfill_month or config.backfill_month
    silver_table = config.table_name("silver_trips_clean")
    before_count = spark.table(silver_table).count()
    merge_month_into_silver(spark, config, month=month, write_quarantine=False)
    after_count = spark.table(silver_table).count()
    delta = after_count - before_count
    return {
        "backfill_month": month,
        "before_rows": before_count,
        "after_rows": after_count,
        "backfill_row_delta": delta,
        "idempotent_merge_verified": delta == 0,
    }


def build_gold_layer_and_export(
    spark: SparkSession,
    config: PipelineConfig,
) -> dict[str, Any]:
    """Build Gold Iceberg tables and export desensitized CSV aggregates to outputs/."""
    config.ensure_directories()
    silver = spark.table(config.table_name("silver_trips_clean"))
    quarantine = spark.table(config.table_name("quarantine_trips"))
    raw_total_rows = spark.table(config.table_name("bronze_trips")).count()
    silver_clean_rows = silver.count()
    quarantine_rows = quarantine.count()

    # 1. Gold Borough KPI
    gold_borough = (
        silver.groupBy(F.col("pickup_month"), F.col("pu_borough").alias("borough"))
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(
                F.avg(F.when(F.col("payment_type") == 1, F.col("tip_pct"))),
                2,
            ).alias("card_tip_pct"),
        )
        .orderBy("pickup_month", F.desc("trips"))
    )
    gold_borough.writeTo(config.table_name("gold_borough_kpi")).using("iceberg").tableProperty(
        "format-version", "2"
    ).createOrReplace()
    gold_borough.toPandas().to_csv(config.output_dir / "ads_borough_kpi.csv", index=False)

    # 2. Gold Zone Hourly Demand
    gold_zone_hourly = (
        silver.groupBy(
            F.col("pickup_hour"),
            F.col("pu_borough").alias("borough"),
            F.col("pu_zone").alias("zone_name"),
        )
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy("pickup_hour", F.desc("trips"))
    )
    gold_zone_hourly.writeTo(config.table_name("gold_zone_hourly_demand")).using(
        "iceberg"
    ).tableProperty("format-version", "2").createOrReplace()
    gold_zone_hourly.toPandas().to_csv(
        config.output_dir / "ads_zone_hourly_demand.csv", index=False
    )

    # 3. Gold Top Zones Skew
    zone_counts = silver.groupBy(
        F.col("PULocationID").alias("location_id"),
        F.col("pu_borough").alias("borough"),
        F.col("pu_zone").alias("zone_name"),
    ).agg(
        F.count("*").alias("trips"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    )
    cum_win = Window.orderBy(F.desc("trips"), F.asc("location_id")).rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    gold_top_zones = (
        zone_counts.withColumn("trip_share", F.round(F.col("trips") / F.lit(float(silver_clean_rows)), 6))
        .withColumn(
            "cumulative_share",
            F.round(F.sum("trips").over(cum_win) / F.lit(float(silver_clean_rows)), 6),
        )
        .select(
            "location_id",
            "borough",
            "zone_name",
            "trips",
            "trip_share",
            "cumulative_share",
            "avg_fare",
        )
        .orderBy(F.desc("trips"), F.asc("location_id"))
    )
    gold_top_zones.writeTo(config.table_name("gold_top_zones_skew")).using(
        "iceberg"
    ).tableProperty("format-version", "2").createOrReplace()
    top_zones_pdf = gold_top_zones.toPandas()
    top_zones_pdf.to_csv(config.output_dir / "ads_top_zones_skew.csv", index=False)

    # 4. Quarantine Summary
    quarantine_agg = (
        quarantine.groupBy(F.col("quarantine_rule").alias("rule_name"))
        .agg(F.count("*").alias("rejected_rows"))
        .orderBy(F.desc("rejected_rows"))
        .toPandas()
    )
    denom = float(raw_total_rows) if raw_total_rows > 0 else 1.0
    quarantine_agg["rejected_share"] = (quarantine_agg["rejected_rows"] / denom).round(6)
    quarantine_agg["description"] = quarantine_agg["rule_name"].map(
        lambda r: QUARANTINE_RULE_DESCRIPTIONS.get(r, "Quality rule violation")
    )
    quarantine_agg = quarantine_agg[["rule_name", "rejected_rows", "rejected_share", "description"]]
    quarantine_agg.to_csv(config.output_dir / "quarantine_summary.csv", index=False)

    # 5. Summary scalar metrics
    agg_row = silver.agg(
        F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
        F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
        F.round(F.avg(F.when(F.col("payment_type") == 1, F.col("tip_pct"))), 2).alias(
            "avg_tip_pct_card"
        ),
    ).collect()[0]

    top_zone_name = str(top_zones_pdf.iloc[0]["zone_name"]) if len(top_zones_pdf) else "Unknown"
    top_zone_share = float(top_zones_pdf.iloc[0]["trip_share"]) if len(top_zones_pdf) else 0.0

    return {
        "raw_total_rows": int(raw_total_rows),
        "silver_clean_rows": int(silver_clean_rows),
        "quarantine_rows": int(quarantine_rows),
        "quarantine_rate": round(quarantine_rows / denom, 6),
        "total_revenue_usd": float(agg_row["total_revenue_usd"] or 0.0),
        "avg_trip_distance_miles": float(agg_row["avg_trip_distance_miles"] or 0.0),
        "avg_fare_usd": float(agg_row["avg_fare_usd"] or 0.0),
        "avg_tip_pct_card": float(agg_row["avg_tip_pct_card"] or 0.0),
        "top_pickup_zone": top_zone_name,
        "top_zone_share": round(top_zone_share, 6),
    }


def write_lakehouse_summary(
    config: PipelineConfig,
    gold_metrics: dict[str, Any],
    backfill_result: dict[str, Any],
    iceberg_audit: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble and persist outputs/lakehouse_summary.json matching dashboard contract."""
    schema_verified = bool(
        iceberg_audit and iceberg_audit.get("schema_evolution", {}).get("verified", False)
    )
    time_travel_verified = bool(
        iceberg_audit and iceberg_audit.get("time_travel", {}).get("verified", False)
    )
    dataset_label = (
        "NYC TLC Yellow Taxi 2024 Q1 (Official Parquet)"
        if config.mode == "full"
        else "NYC TLC Yellow Taxi 2024 Q1 (Synthetic Demo)"
    )

    summary = {
        "dataset": dataset_label,
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "mode": config.mode,
        "months_loaded": list(config.months),
        "raw_total_rows": gold_metrics["raw_total_rows"],
        "silver_clean_rows": gold_metrics["silver_clean_rows"],
        "quarantine_rows": gold_metrics["quarantine_rows"],
        "quarantine_rate": gold_metrics["quarantine_rate"],
        "total_revenue_usd": gold_metrics["total_revenue_usd"],
        "avg_trip_distance_miles": gold_metrics["avg_trip_distance_miles"],
        "avg_fare_usd": gold_metrics["avg_fare_usd"],
        "avg_tip_pct_card": gold_metrics["avg_tip_pct_card"],
        "top_pickup_zone": gold_metrics["top_pickup_zone"],
        "top_zone_share": gold_metrics["top_zone_share"],
        "idempotent_merge_verified": bool(backfill_result["idempotent_merge_verified"]),
        "backfill_month": str(backfill_result["backfill_month"]),
        "backfill_row_delta": int(backfill_result["backfill_row_delta"]),
        "schema_evolution_verified": schema_verified,
        "time_travel_rollback_verified": time_travel_verified,
    }
    config.ensure_directories()
    (config.output_dir / "lakehouse_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return summary


def run_lakehouse_pipeline(spark: SparkSession, config: PipelineConfig) -> dict[str, Any]:
    """Execute Bronze -> Quarantine & Silver MERGE INTO -> Backfill -> Gold export."""
    config.ensure_directories()
    initialize_namespace_and_tables(spark, config)
    zones_loaded = load_dim_taxi_zones(spark, config)

    bronze_counts: dict[str, int] = {}
    merge_stats: list[dict[str, int]] = []
    for month in config.months:
        bronze_counts[month] = load_bronze_month(spark, config, month)
        merge_stats.append(merge_month_into_silver(spark, config, month, write_quarantine=True))

    backfill_result = verify_idempotent_backfill(spark, config, config.backfill_month)
    gold_metrics = build_gold_layer_and_export(spark, config)

    return {
        "zones_loaded": zones_loaded,
        "bronze_counts": bronze_counts,
        "merge_stats": merge_stats,
        "backfill_result": backfill_result,
        "gold_metrics": gold_metrics,
    }
