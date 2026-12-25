# 数据字典（Bronze / Silver / Gold / Quarantine）

本文档与 [src/tlc_lakehouse/pipeline.py](../src/tlc_lakehouse/pipeline.py)、[src/tlc_lakehouse/iceberg_ops.py](../src/tlc_lakehouse/iceberg_ops.py) 及真实 **NYC TLC 2024 Q1（9,554,778 行）** 实跑产物 `outputs/` 完全对齐。Catalog 与命名空间为 `local.lakehouse`，全部表采用 Apache Iceberg v2 格式（Parquet + Snappy）。

## 1. 分层与表清单

| 分层 | 物理表名 | 实测行数 | 写入策略 | 分区键 |
| --- | --- | ---: | --- | --- |
| Bronze | `local.lakehouse.bronze_trips` | `9,554,778` | 按月 `append`（`fanout-enabled = true`） | `months(tpep_pickup_datetime)`（隐藏分区） |
| Dim | `local.lakehouse.dim_taxi_zones` | `265` | `createOrReplace` | 无分区 |
| Quarantine | `local.lakehouse.quarantine_trips` | `375,492` | 按月 `append` | `source_month` |
| Silver | `local.lakehouse.silver_trips_clean` | `9,179,286` | `MERGE INTO`（`copy-on-write`） | `pickup_month` |
| Gold | `local.lakehouse.gold_borough_kpi` | `18` | `createOrReplace` | 无分区 |
| Gold | `local.lakehouse.gold_zone_hourly_demand` | `5,619` | `createOrReplace` | 无分区 |
| Gold | `local.lakehouse.gold_top_zones_skew` | `259` | `createOrReplace` | 无分区 |

> 实验隔离表（不污染主表）：`local.lakehouse.silver_schema_evolution_lab`（Schema 演化验证，25 列）、`local.lakehouse.silver_compaction_lab`（小文件合并验证，2,891,854 行）、`local.lakehouse.bench_borough_fare_bands`（加盐 Join 基准右表）。

## 2. Bronze 层与维表

### 2.1 `local.lakehouse.bronze_trips`

来源：NYC TLC Yellow Taxi Trip Records（`yellow_tripdata_2024-01/02/03.parquet`）。写入前统一 `Airport_fee` / `airport_fee` 大小写并标准化时间戳与数值类型。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `VendorID` | INT | 供应商编码 |
| `tpep_pickup_datetime` | TIMESTAMP | 上车时间（隐藏分区源列） |
| `tpep_dropoff_datetime` | TIMESTAMP | 下车时间 |
| `passenger_count` | BIGINT | 乘客人数 |
| `trip_distance` | DOUBLE | 行程距离（英里） |
| `RatecodeID` | BIGINT | 计费费率代码 |
| `store_and_fwd_flag` | STRING | 离线缓存转发标志 |
| `PULocationID` | INT | 上车区域 ID |
| `DOLocationID` | INT | 下车区域 ID |
| `payment_type` | BIGINT | 支付方式（`1` = 信用卡） |
| `fare_amount` | DOUBLE | 基础车费（美元） |
| `extra` | DOUBLE | 额外费用（美元） |
| `mta_tax` | DOUBLE | MTA 税费（美元） |
| `tip_amount` | DOUBLE | 小费金额（美元） |
| `tolls_amount` | DOUBLE | 过路费（美元） |
| `improvement_surcharge` | DOUBLE | 改善附加费（美元） |
| `total_amount` | DOUBLE | 总金额（美元） |
| `congestion_surcharge` | DOUBLE | 拥堵附加费（美元） |
| `airport_fee` | DOUBLE | 机场附加费（美元，统一小写命名） |
| `source_month` | STRING | 来源 Parquet 文件月份（`YYYY-MM`） |
| `ingested_at` | TIMESTAMP | 入湖时间戳 |

### 2.2 `local.lakehouse.dim_taxi_zones`

来源：`taxi_zone_lookup.csv`（265 行）。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `LocationID` | INT | 区域主键 |
| `Borough` | STRING | 行政区（Manhattan、Queens、Brooklyn、Bronx、EWR、Staten Island、Unknown、N/A） |
| `Zone` | STRING | 具体街区或机场名称 |
| `service_zone` | STRING | 服务区类别 |

## 3. Silver 层（`local.lakehouse.silver_trips_clean`）

主键/幂等关联键：`(pickup_month, trip_key)`。主表保持 24 列契约；Schema 演化新增的 `tip_tier` 列仅在独立实验表 `silver_schema_evolution_lab` 上验证（24 → 25 列）。

| 序号 | 字段 | 类型 | 说明 |
| :---: | --- | --- | --- |
| 1 | `trip_key` | STRING | 10 个业务字段拼接后的 SHA-256 哈希，用于去重与 `MERGE INTO` |
| 2 | `pickup_month` | STRING | 分区键，按真实上车时间格式化为 `YYYY-MM` |
| 3 | `pickup_hour` | INT | 上车小时（`0`–`23`） |
| 4 | `VendorID` | INT | 供应商编码 |
| 5 | `tpep_pickup_datetime` | TIMESTAMP | 上车时间 |
| 6 | `tpep_dropoff_datetime` | TIMESTAMP | 下车时间 |
| 7 | `trip_duration_min` | DOUBLE | 行程时长（分钟，保留 2 位小数） |
| 8 | `passenger_count` | BIGINT | 乘客人数 |
| 9 | `trip_distance` | DOUBLE | 行程距离（英里） |
| 10 | `RatecodeID` | BIGINT | 计费费率代码 |
| 11 | `PULocationID` | INT | 上车区域 ID |
| 12 | `DOLocationID` | INT | 下车区域 ID |
| 13 | `pu_borough` | STRING | 上车行政区 |
| 14 | `pu_zone` | STRING | 上车区域名称 |
| 15 | `do_borough` | STRING | 下车行政区（缺失填 `Unknown`） |
| 16 | `do_zone` | STRING | 下车区域名称（缺失填 `Unknown`） |
| 17 | `payment_type` | BIGINT | 支付方式代码 |
| 18 | `fare_amount` | DOUBLE | 基础车费（美元） |
| 19 | `tip_amount` | DOUBLE | 小费（美元，空值填 `0.0`） |
| 20 | `tolls_amount` | DOUBLE | 过路费（美元，空值填 `0.0`） |
| 21 | `total_amount` | DOUBLE | 总金额（美元） |
| 22 | `tip_pct` | DOUBLE | 信用卡小费率（百分点口径 `tip_amount / fare_amount * 100`，非信用卡或车费 `<= 0` 为 `NULL`） |
| 23 | `source_month` | STRING | 来源批次月份 |
| 24 | `ingested_at` | TIMESTAMP | 入湖时间戳 |
| (演化) | `tip_tier` | STRING | 仅在 `silver_schema_evolution_lab` 验证（`generous` / `standard` / `no_tip`） |

`trip_key` 参与字段（`|` 分隔，先 `coalesce` 兜底）：`VendorID`、`tpep_pickup_datetime`、`tpep_dropoff_datetime`、`PULocationID`、`DOLocationID`、`trip_distance`、`fare_amount`、`total_amount`、`payment_type`、`passenger_count`。

## 4. Quarantine 层（`local.lakehouse.quarantine_trips`）

### 4.1 表结构

字段：`source_month`（分区键）、`quarantine_rule`、`VendorID`、`tpep_pickup_datetime`、`tpep_dropoff_datetime`、`PULocationID`、`DOLocationID`、`trip_distance`、`fare_amount`、`total_amount`、`ingested_at`。

### 4.2 五条质量隔离规则与实测命中数

规则按以下优先级互斥判定（前 4 条在行级判定，第 5 条在通过前 4 条后按 `trip_key` 窗口去重判定）：

| 优先级 | `rule_name` | 判定条件 | 实测拦截数 | 占原始总量 |
| :---: | --- | --- | ---: | ---: |
| 1 | `non_positive_fare_or_total` | `fare_amount IS NULL OR <= 0` 或 `total_amount IS NULL OR < 0` | `139,596` | `1.4610%` |
| 2 | `invalid_trip_distance` | `trip_distance IS NULL OR <= 0 OR > 200` | `204,096` | `2.1361%` |
| 3 | `invalid_trip_time_or_window` | 任一时间为空、`dropoff <= pickup`，或上车时间不在 `[2024-01-01, 2024-04-01)` | `364` | `0.0038%` |
| 4 | `unknown_or_missing_pickup_zone` | `PULocationID` 为空，或对应 `pu_borough` 为空/`Unknown`/`N/A`（如 264/265） | `31,435` | `0.3290%` |
| 5 | `duplicate_trip_record` | 同批次 `source_month` 内 `trip_key` `row_number() > 1` | `1` | `0.0000%` |

合计：`375,492` 行；对账校验：`9,179,286 + 375,492 = 9,554,778`（零差额）。

## 5. `outputs/` 静态产物契约（共 8 个文件）

静态门户（`portal/index.html`，由 `scripts/build_portal.py` 编译）仅读取以下 8 个文件，不启动 SparkSession。

### 5.1 `outputs/lakehouse_summary.json`

| 字段 | 类型 | 单位/口径 | 实测示例 |
| --- | --- | --- | --- |
| `dataset` | STRING | 数据集标识 | `"NYC TLC Yellow Taxi 2024 Q1 (Official Parquet)"` |
| `generated_at` | STRING | UTC ISO-8601 | `"2026-12-24T14:36:33+00:00"` |
| `mode` | STRING | `full` / `demo` | `"full"` |
| `months_loaded` | ARRAY[STRING] | 已加载月份 | `["2024-01", "2024-02", "2024-03"]` |
| `raw_total_rows` | INT | 行 | `9554778` |
| `silver_clean_rows` | INT | 行 | `9179286` |
| `quarantine_rows` | INT | 行 | `375492` |
| `quarantine_rate` | FLOAT | `0–1` 比例 | `0.039299` |
| `total_revenue_usd` | FLOAT | USD | `252366995.46` |
| `avg_trip_distance_miles` | FLOAT | 英里 | `3.296` |
| `avg_fare_usd` | FLOAT | USD | `18.71` |
| `avg_tip_pct_card` | FLOAT | 百分点（`0–100`） | `25.59` |
| `top_pickup_zone` | STRING | 区域名 | `"Midtown Center"` |
| `top_zone_share` | FLOAT | `0–1` 比例 | `0.048155` |
| `idempotent_merge_verified` | BOOL | 校验标志 | `true` |
| `backfill_month` | STRING | `YYYY-MM` | `"2024-02"` |
| `backfill_row_delta` | INT | 回刷前后行数差 | `0` |
| `schema_evolution_verified` | BOOL | 校验标志 | `true` |
| `time_travel_rollback_verified` | BOOL | 校验标志 | `true` |

### 5.2 `outputs/ads_borough_kpi.csv`（18 行）

对应表 `gold_borough_kpi`。列：`pickup_month`、`borough`、`trips`、`total_revenue`（USD）、`avg_fare`（USD）、`avg_distance`（英里）、`avg_duration_min`（分钟）、`card_tip_pct`（百分点 `0–100`）。

### 5.3 `outputs/ads_zone_hourly_demand.csv`（5,619 行）

对应表 `gold_zone_hourly_demand`。列：`pickup_hour`（`0–23`）、`borough`、`zone_name`、`trips`、`avg_fare`、`avg_distance`、`total_revenue`。

### 5.4 `outputs/ads_top_zones_skew.csv`（259 行）

对应表 `gold_top_zones_skew`。列：`location_id`、`borough`、`zone_name`、`trips`、`trip_share`（`0–1` 比例）、`cumulative_share`（`0–1` 累计比例）、`avg_fare`。

### 5.5 `outputs/quarantine_summary.csv`（5 行）

列：`rule_name`、`rejected_rows`、`rejected_share`（`rejected_rows / raw_total_rows`，`0–1` 比例）、`description`。

### 5.6 `outputs/tuning_benchmarks.csv`（8 行）

4 组实验 × 2 个方案（`skew_dim_join`、`skew_salted_join`、`partition_column_pruning`、`small_file_compaction`）。列：`experiment_group`、`variant`、`elapsed_sec`、`rows_processed`、`files_scanned`、`speedup_vs_baseline`、`notes`。

### 5.7 `outputs/tuning_explain_plans.json`（8 项数组）

元素字段：`experiment_group`、`variant`、`elapsed_sec`、`plan_excerpt`（本地路径已脱敏为 `<warehouse_path>`）、`key_operator`。

### 5.8 `outputs/iceberg_ops_audit.json`

| 顶层字段 | 子字段说明 |
| --- | --- |
| `snapshots` | 数组：`snapshot_id`、`operation`、`committed_at`、`added_records`、`total_records`、`note` |
| `compaction` | `files_before`、`files_after`、`query_sec_before`、`query_sec_after`、`speedup` |
| `schema_evolution` | `added_column`、`before_columns`（24 项）、`after_columns`（25 项）、`verified` |
| `time_travel` | `good_snapshot_id`、`corrupted_snapshot_id`、`corrupted_row_count`、`rolled_back_row_count`、`verified` |

## 6. 指标口径区分

- **比例字段（`0–1`）**：`quarantine_rate`、`top_zone_share`、`trip_share`、`cumulative_share`、`rejected_share`。看板按乘 `100` 展示为百分比。
- **百分点字段（`0–100`）**：`avg_tip_pct_card`、`card_tip_pct`（源于 `Silver.tip_pct`）。看板直接按百分号格式化，不做二次乘 `100`，避免小数值筛选（如仅选 Bronx 月份）时口径误判。
- **加速比**：`speedup_vs_baseline = baseline_elapsed_sec / variant_elapsed_sec`，保留 2 位小数。
