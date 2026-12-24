# Spark SQL 性能调优与 Apache Iceberg v2 运维实验报告

本文基于真实 **NYC TLC Yellow Taxi 2024 Q1（9,554,778 行原始数据，9,179,286 行清洗入湖）** 在 **PySpark 3.5.9 + Apache Iceberg 1.6.1** 上的实跑数据编写，所有耗时、文件数与物理算子均取自 [outputs/tuning_benchmarks.csv](../outputs/tuning_benchmarks.csv)、[outputs/tuning_explain_plans.json](../outputs/tuning_explain_plans.json)、[outputs/ads_top_zones_skew.csv](../outputs/ads_top_zones_skew.csv) 与 [outputs/iceberg_ops_audit.json](../outputs/iceberg_ops_audit.json)。

## 1. 实验环境与基准口径

| 项目 | 配置 |
| --- | --- |
| 计算引擎 | PySpark 3.5.9（`local[4]`，默认 `spark.sql.shuffle.partitions = 24`） |
| 表格式与存储 | Apache Iceberg 1.6.1 v2（Parquet + Snappy，本地 Catalog `local.lakehouse`） |
| 预热与计时 | 基准前执行一次轻量 `count(*)` 触发 JVM/Catalyst 预热；每个变体独立重建 DataFrame 并执行 2 次取均值 |
| 物理计划采集 | 通过 `queryExecution().executedPlan().toString()` 截取并脱敏本地路径 |
| 加速比公式 | `speedup_vs_baseline = baseline_elapsed_sec / variant_elapsed_sec` |

## 2. 数据倾斜画像

倾斜不是人为构造的假设，而是 NYC TLC 真实业务分布的特征（来源：[outputs/ads_borough_kpi.csv](../outputs/ads_borough_kpi.csv)、[outputs/ads_top_zones_skew.csv](../outputs/ads_top_zones_skew.csv)）：

| 行政区 | 有效行程数 | 行程占比 | 总营收（USD） | 营收占比 |
| --- | ---: | ---: | ---: | ---: |
| Manhattan | `8,280,452` | `90.21%` | `$191,403,847.74` | `75.84%` |
| Queens | `790,471` | `8.61%` | `$57,357,290.54` | `22.73%` |
| Brooklyn | `86,880` | `0.95%` | `$2,831,634.76` | `1.12%` |
| Bronx | `21,124` | `0.23%` | `$747,635.90` | `0.30%` |
| EWR | `183` | `0.00%` | `$17,720.94` | `0.01%` |
| Staten Island | `176` | `0.00%` | `$8,865.58` | `0.00%` |

区域粒度同样集中：全量 259 个活跃上车区中，Top 1 `Midtown Center` 占 `4.82%`（`442,024` 笔），Top 10 累计占 `38.22%`（`3,507,917` 笔），Top 20 累计占 `63.68%`（`5,845,546` 笔），Top 30 累计占 `81.10%`。时段峰谷差达到 `12.65` 倍（`18:00` 峰值 `664,894` 笔，`04:00` 低谷 `52,549` 笔）。

## 3. 四组调优实验与物理执行计划对照

### 3.1 实验 1：大小表关联（`skew_dim_join`）—— `2.91x`

- **查询场景**：9,179,286 行 `silver_trips_clean` 关联 265 行 `dim_taxi_zones`，按 `Borough`、`Zone` 聚合笔数、总营收和平均车费。
- **对照设计**：
  - 基线（`baseline_sort_merge_join`）：`autoBroadcastJoinThreshold = -1`，关闭 AQE 与 Skew Join。
  - 优化（`opt_broadcast_hash_join`）：恢复广播阈值 `10MB` 与 AQE，显式 `broadcast(dim_taxi_zones)`。
- **实测结果**：`4.6115s` → `1.5858s`，扫描文件数均为 `11`，加速比 **`2.91x`**。
- **物理执行计划变化**：
  - 基线核心链路：`BatchScan(silver)` → `Exchange hashpartitioning(PULocationID, 24)` → `Sort`；维表侧同样 `Exchange` + `Sort`；最终执行 `SortMergeJoin [PULocationID], [LocationID]`。全表 918 万行被迫走网络/磁盘 Shuffle 和排序，且热点 `PULocationID` 会集中落入少数分区。
  - 优化核心链路：`BatchScan(dim_taxi_zones)` → `BroadcastExchange HashedRelationBroadcastMode`；事实表侧直接在 `BatchScan` 后的同一 Stage 完成 `BroadcastHashJoin [PULocationID], [LocationID], Inner, BuildRight`，随后由 `AQEShuffleRead coalesced` 合并聚合分区。
- **结论**：事实表关联小维表时，只要维表远小于广播阈值，消除事实表侧 Shuffle 和 Sort 的收益非常稳定。

### 3.2 实验 2：大键倾斜 Join 加盐打散（`skew_salted_join`）—— `1.21x`

- **查询场景**：`silver_trips_clean` 按 `pu_borough` 关联价格区间表 `bench_borough_fare_bands`（每区 16 档），并附带非等值区间条件 `fare_amount >= min_fare AND fare_amount < max_fare`，随后按 `(pu_borough, fare_tier)` 聚合。
- **对照设计**：
  - 两者均关闭自动广播、AQE 与 Skew Join，模拟无法广播右表时的真实大表 Shuffle Join。
  - 基线（`baseline_skewed_shuffle_join`）：直接按 `pu_borough` 做 `SortMergeJoin`。曼哈顿 `8,280,452` 行（`90.21%`）全部哈希进同一个分区，形成单 Task 长尾。
  - 优化（`opt_salted_skew_join_8_buckets`）：事实表侧生成确定性盐值 `salt = pmod(abs(coalesce(PULocationID, 0) * 31 + pickup_hour), 8)`；右表通过 `explode(sequence(0, 7))` 复制 8 份；关联键改为 `[pu_borough, salt]`。
- **实测结果**：`7.3128s` → `6.0637s`，扫描文件数均为 `11`，加速比 **`1.21x`**。
- **物理执行计划变化**：
  - 基线：`Exchange hashpartitioning(pu_borough, 24)` → `Sort` → `SortMergeJoin [pu_borough], [pu_borough]`。由于 Join 输出已按 `pu_borough` 分区，下游 `HashAggregate(keys=[pu_borough, fare_tier])` 直接在同一 Stage `*(5)` 完成最终聚合。
  - 优化：左表在 Scan 后增加盐值投影，右表出现 `Generate explode(...)`；`Exchange hashpartitioning(pu_borough, salt, 24)` 将曼哈顿拆到 8 个并行 Task；**但输出不再按 `pu_borough` 同区聚集，因此在最终 `HashAggregate` 前多了一次 `Exchange hashpartitioning(pu_borough, fare_tier, 24)`**。
- **为什么单机只有 `1.21x`**：
  1. **并发与资源竞争**：`local[4]` 只有 4 个逻辑核，所有 Task 共享同一台机器的 JVM 堆、CPU 缓存和本地盘 I/O。把 1 个重 Task 拆成 8 份只能提高核利用率，无法获得多台机器的聚合带宽和内存隔离。
  2. **额外 Shuffle 代价**：按 `(pu_borough, salt)` 关联后，最终按 `(pu_borough, fare_tier)` 聚合多了一轮 `Exchange`（部分聚合后的数据量很小，但仍有调度开销）。
  3. **真实分布式集群下的差异**：在多节点集群上，未加盐的单 Task 容易触发 Executor 内存溢写（disk spill）、GC 停顿甚至 OOM；8 桶或更大桶数加盐能把 90% 的热点流量摊到多个节点并行执行，长尾耗时和稳定性改善会远比单机明显。
- **实践取舍**：生产中应先判断右表能否广播；不能广播且确认存在单键长尾时，再优先尝试 AQE Skew Join（自动拆分倾斜分区）；若业务涉及非等值区间或 AQE 未能命中，再引入加盐打散，并注意控制桶数以防右表过度膨胀。

### 3.3 实验 3：Iceberg 隐藏分区与 Parquet 列裁剪（`partition_column_pruning`）—— `4.63x`

- **查询场景**：统计 `bronze_trips` 中 `2024-02` 的订单数、总金额与均值。
- **表分区定义**：`PARTITIONED BY (months(tpep_pickup_datetime))`（Iceberg 隐藏分区，无需业务维护冗余分区列）。
- **对照设计**：
  - 基线（`baseline_full_scan_all_cols`）：使用 `date_format(tpep_pickup_datetime, 'yyyy-MM') = '2024-02'` 过滤，并同时聚合 12 列。
  - 优化（`opt_partition_and_column_pruning`）：改写为半开时间戳范围谓词 `>= '2024-02-01 00:00:00'` 且 `< '2024-03-01 00:00:00'`，仅 `select("tpep_pickup_datetime", "PULocationID", "total_amount")`。
- **实测结果**：
  - 耗时：`2.5581s` → `0.5525s`（**`4.63x`**，4 组中最高）
  - 扫描行数：`9,554,778` → `3,007,533`（减少 `68.52%`）
  - 扫描文件数：`14` → `3`（减少 `78.57%`）
- **物理执行计划变化**：
  - 基线 `BatchScan` 下推栏仅显示 `[filters=tpep_pickup_datetime IS NOT NULL]`，`date_format()` 留在上层 `Filter` 算子中执行，Catalyst/Iceberg 无法把字符串函数反推回月分区，只能读完 3 个月共 14 个文件的 12 列。
  - 优化 `BatchScan` 下推栏直接显示 `[filters=tpep_pickup_datetime IS NOT NULL, tpep_pickup_datetime >= 1706745600000000, tpep_pickup_datetime < 1709251200000000]`（微秒时间戳分别对应 `2024-02-01T00:00:00Z` 和 `2024-03-01T00:00:00Z`），读取列数从 12 列降至 3 列，精准裁剪出 2 月对应的 3 个文件。
- **常见坑**：在 SQL 里对分区时间列套用 `date_format()`、`year()`/`month()` 等非 SARGable 函数，会悄无声息地失效分区裁剪。查询应尽量写成开闭区间范围比较。

### 3.4 实验 4：小文件合并 Compaction（`small_file_compaction`）—— `2.71x`

- **查询场景**：在实验表 `local.lakehouse.silver_compaction_lab` 上加载完整的 `2024-02` 分区（`2,891,854` 行），执行 `groupBy("PULocationID", "pickup_hour")` 聚合。
- **对照设计**：
  - 基线：通过 `repartition(72)` + `write.distribution-mode = none` + 临时关闭 AQE `coalescePartitions`，制造 72 个碎裂 Parquet 文件。
  - 优化：调用 `CALL local.system.rewrite_data_files(table => ..., strategy => 'binpack', options => map('min-input-files', '2', 'target-file-size-bytes', '134217728'))`。
- **实测结果**：文件数 `72` → `2`，查询耗时 `2.0869s` → `0.7704s`，加速比 **`2.71x`**。
- **物理执行计划变化**：两者的执行计划树完全一致（`BatchScan` → Partial `HashAggregate` → `Exchange hashpartitioning(PULocationID, pickup_hour, 24)` → `AQEShuffleRead coalesced` → Final `HashAggregate`）。
- **结论**：算子结构没有变化，说明 `2.71x` 加速全部来自存储层文件规整。文件数减少 97.2% 后，Iceberg Manifest 扫描、Spark FileScan Task 调度、OS/Hadoop 文件句柄打开及 Parquet Footer 解析开销都大幅下降。在对象存储（S3/OSS）上，由于每次 GET 请求都有数十毫秒首包延迟，小文件合并的收益通常会进一步放大。

## 4. Iceberg v2 运维验证

### 4.1 跨月数据与 `MERGE INTO` 幂等回刷

官方月度 Parquet 文件中存在少量跨月记录，例如 `source_month = 2024-02` 批次清洗出 `2,891,843` 行，而最终 `pickup_month = 2024-02` 分区共有 `2,891,854` 行（差出的 11 行来自其他月文件）。因此：

- `bronze_trips` 写入开启 `fanout-enabled = true`，避免在内存中对数百万行做跨月全局排序。
- `silver_trips_clean` 回刷时按 `(pickup_month, trip_key)` 作为 `MERGE INTO` 匹配键，同时带上分区键以便 Iceberg 做目标分区裁剪。
- 对 `2024-02` 重复执行回刷后，Snapshot 由 `append`（`8434092082335858772`，`9,179,286` 行）演进到 `overwrite`（`9115902777056039585`，`9,179,286` 行），前后行数差 **`0`**。

### 4.2 Snapshot 演进与误写秒级回滚

| 序号 | Snapshot ID | 操作 | 新增记录 | 表累计记录 | 备注 |
| :---: | --- | --- | ---: | ---: | --- |
| 1 | `4949232103905049449` | `append` | `2,859,243` | `2,859,243` | `incremental_merge_2024-01` |
| 2 | `4902211805960949489` | `append` | `2,891,843` | `5,751,086` | `incremental_merge_2024-02` |
| 3 | `8434092082335858772` | `append` | `3,428,200` | `9,179,286` | `incremental_merge_2024-03` |
| 4 | `9115902777056039585` | `overwrite` | `2,891,843` | `9,179,286` | `idempotent_backfill_2024-02` |
| 5 | `870688738125817194` | `append` | `500` | `9,179,786` | `simulated_corrupted_batch_append (rolled back)` |
| 6 | `9115902777056039585` | `rollback_to_snapshot` | `0` | `9,179,286` | 回滚恢复至健康快照 |

通过 `spark.read.option("snapshot-id", ...)` 验证历史可读后，调用 `rollback_to_snapshot` 将元数据指针切回 `9115902777056039585`，污染批次残留计数归零。整个回滚仅更新元数据文件，不重写数据文件。

### 4.3 Metadata-only Schema 演化

在 `silver_schema_evolution_lab` 上执行 `ALTER TABLE ... ADD COLUMN tip_tier STRING`，列数由 `24` 变为 `25`：历史记录无需回写，读取时 `tip_tier` 自动返回 `NULL`；新写入记录正常落库并可读。

## 5. 后续可扩展方向

- 若迁移至多节点 YARN/K8s + 对象存储环境，补充 AQE Skew Join 与手工加盐的对比组，以及 128MB/256MB 目标文件大小的扫描延迟曲线。
- 在批处理尾部加入 `expire_snapshots` 与 `remove_orphan_files`，定期回收历史小文件与过期元数据并控制存储成本。
- 对于需要高频 `MERGE INTO` 的场景，可对比 `copy-on-write`（读性能好，本项目采用）与 `merge-on-read`（写放大低）的读写延迟权衡。
