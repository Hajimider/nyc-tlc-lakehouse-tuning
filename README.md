# nyc-tlc-lakehouse-tuning

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Stack](https://img.shields.io/badge/PySpark_3.5-Apache_Iceberg_1.6-E25A1C)
![Dataset](https://img.shields.io/badge/NYC_TLC_2024_Q1-9.55M_Rows-0F5E9C)
![Pytest](https://img.shields.io/badge/Pytest-17_passed-15803D)
![Ruff](https://img.shields.io/badge/Ruff-checked-475569)

基于 PySpark 3.5.9 与 Apache Iceberg 1.6.1（v2 表格式）构建的 NYC TLC 2024 Q1 黄色出租车湖仓批处理流水线与 Spark SQL 性能调优项目。项目在官方真实 **9,554,778 行** Parquet 数据上跑通 Bronze → Quarantine / Silver（`MERGE INTO`）→ Gold 全链路，记录了 4 组调优基准的物理执行计划对比、3 项 Iceberg 运维验证结果，并配套纯静态 Streamlit 看板。

## 项目定位与工程问题

真实网约车流水接入湖仓时，常见工程问题集中在四处：

1. **按月分区与查询扫描放大**：月度原始 Parquet 存在少量跨月时间戳记录，写入时需开启 `fanout-enabled`；查询侧若对时间字段套用 `date_format()`，会阻断 Iceberg 分区裁剪并触发全量列扫描。
2. **地域高度倾斜引发 Shuffle 长尾**：2024 Q1 有效行程中曼哈顿占 **90.21%**（8,280,452 行），仅 `Midtown Center` 单区就占 **4.82%**。直接按区域或行政区做 Shuffle Join 容易让单个 Task 成为瓶颈。
3. **小文件元数据膨胀**：高并发或碎裂写入产生的 Parquet 小文件会增加 Iceberg 文件规划、Task 调度和 Footer 读取开销，需要定期执行 `rewrite_data_files` 合并。
4. **脏数据污染与误写回滚**：距离异常、车费非正、未知区域、时间窗口错误及重复记录若直接过滤会失去排查依据；批处理误写历史分区时，需要表级快照机制实现低成本回滚。

## 真实 955 万行实测速览

数据来源：NYC TLC Yellow Taxi 2024 Q1（`2024-01`、`2024-02`、`2024-03`），汇总产物见 [outputs/lakehouse_summary.json](outputs/lakehouse_summary.json)、[outputs/quarantine_summary.csv](outputs/quarantine_summary.csv) 与 [outputs/ads_top_zones_skew.csv](outputs/ads_top_zones_skew.csv)。

| 指标 | 实测值 | 口径说明 |
| --- | ---: | --- |
| 原始行程总量（Bronze） | `9,554,778` | 官方 Q1 三个月 Parquet 原始记录 |
| 清洗后有效行程（Silver） | `9,179,286` | 有效保留率 `96.07%` |
| 隔离坏数据（Quarantine） | `375,492` | 隔离率 `3.93%`（5 条规则，与原始总量严格对账，差值为 `0`） |
| 有效总营收 | `$252.37M` | 精确值 `$252,366,995.46` |
| 平均车费 | `$18.71` | 有效行程 `fare_amount` 均值 |
| 平均行程距离 | `3.296 mi` | 有效行程 `trip_distance` 均值 |
| 信用卡平均小费率 | `25.59%` | 仅统计 `payment_type = 1` 且 `fare_amount > 0` |
| Top 1 上车热点 | `Midtown Center` | `442,024` 笔，占全量 `4.82%`（精确 `0.048155`） |
| Top 10 上车热点累计占比 | `38.22%` | 合计 `3,507,917` 笔（精确 `0.382156`） |
| 曼哈顿行程占比 | `90.21%` | `8,280,452` 笔，营收占比 `75.84%`（`$191.40M`） |

隔离规则分布如下：

| 规则名 | 拦截行数 | 占原始总量 | 说明 |
| --- | ---: | ---: | --- |
| `invalid_trip_distance` | `204,096` | `2.14%` | 距离 `<= 0`、为空或 `> 200` 英里 |
| `non_positive_fare_or_total` | `139,596` | `1.46%` | 基础车费 `<= 0`/为空，或总金额为负/为空 |
| `unknown_or_missing_pickup_zone` | `31,435` | `0.33%` | 缺失 `PULocationID` 或映射到 Unknown/N/A（如 264/265） |
| `invalid_trip_time_or_window` | `364` | `0.0038%` | 下车时间不晚于上车时间，或不在 2024 Q1 窗口 |
| `duplicate_trip_record` | `1` | `0.0000%` | 同批次 `trip_key` 完全重复 |

## Spark SQL 4 组调优实测对比

基准运行于 `local[4]`、Iceberg v2 物理表上，每组变体取 2 次独立执行均值，数据直接来自 [outputs/tuning_benchmarks.csv](outputs/tuning_benchmarks.csv)。详细算子与执行计划分析见 [docs/tuning_report.md](docs/tuning_report.md)。

| 实验组 | 基线方案 | 优化方案 | 处理行数 | 扫描文件变化 | 基线耗时 | 优化耗时 | 加速比 |
| --- | --- | --- | ---: | :---: | ---: | ---: | ---: |
| `skew_dim_join` | `SortMergeJoin`（禁广播、关 AQE） | `BroadcastHashJoin`（广播 265 行维表） | `9,179,286` | `11 → 11` | `4.6115s` | `1.5858s` | **`2.91x`** |
| `skew_salted_join` | 非加盐 `SortMergeJoin`（曼哈顿单键倾斜） | 8 桶加盐 `SortMergeJoin` | `9,179,286` | `11 → 11` | `7.3128s` | `6.0637s` | **`1.21x`** |
| `partition_column_pruning` | `date_format()` 过滤 + 宽列扫描 | 隐藏分区时间戳范围下推 + 3 列裁剪 | `9,554,778 → 3,007,533` | `14 → 3` | `2.5581s` | `0.5525s` | **`4.63x`** |
| `small_file_compaction` | 72 个碎裂 Parquet 小文件 | `rewrite_data_files`（binpack 合并） | `2,891,854` | `72 → 2` | `2.0869s` | `0.7704s` | **`2.71x`** |

## Apache Iceberg v2 运维实证汇总

完整快照与校验记录见 [outputs/iceberg_ops_audit.json](outputs/iceberg_ops_audit.json)。

| 运维能力 | 实验对象 | 实测结果 | 验收状态 |
| --- | --- | --- | :---: |
| `MERGE INTO` 幂等回刷 | `local.lakehouse.silver_trips_clean`（`2024-02`） | 重跑 `2,891,843` 行，前后总行数均 `9,179,286`，`delta = 0` | 通过 |
| Schema 演化 | `local.lakehouse.silver_schema_evolution_lab` | `ALTER TABLE ADD COLUMN tip_tier STRING`，`24 → 25` 列，不重写历史文件 | 通过 |
| Snapshot Time Travel 回滚 | `local.lakehouse.silver_trips_clean` | 注入 `500` 条异常批次后 `9,179,286 → 9,179,786`，回滚至健康快照恢复 `9,179,286` | 通过 |
| Compaction 小文件合并 | `local.lakehouse.silver_compaction_lab`（`2024-02`） | `72 → 2` 文件，聚合查询 `2.0869s → 0.7704s`（`2.71x`） | 通过 |

## 湖仓架构流程

```mermaid
flowchart LR
    RAW["NYC TLC Parquet (2024-01~03) + taxi_zone_lookup.csv"] --> BRONZE["Bronze: local.lakehouse.bronze_trips (months 隐藏分区, 9,554,778)"]
    RAW --> DIM["Dim: local.lakehouse.dim_taxi_zones (265 行)"]
    BRONZE --> GATE{"5 条质量门禁 + trip_key 去重"}
    DIM --> GATE
    GATE -->|"异常 375,492 (3.93%)"| QUAR["Quarantine: local.lakehouse.quarantine_trips"]
    GATE -->|"有效 9,179,286 (96.07%)"| SILVER["Silver: local.lakehouse.silver_trips_clean (MERGE INTO 幂等回刷)"]
    SILVER --> OPS["Iceberg v2 运维验证 (Schema 演化 / Compaction / Rollback)"]
    SILVER --> GOLD["Gold ADS 表 (borough_kpi / zone_hourly / top_zones_skew)"]
    SILVER --> BENCH["4 组 Spark SQL 调优基准 + EXPLAIN 物理计划"]
    BRONZE --> BENCH
    QUAR --> OUT["outputs/ (8 个静态 JSON/CSV 产物)"]
    OPS --> OUT
    GOLD --> OUT
    BENCH --> OUT
    OUT --> DASH["Streamlit 静态看板 (dashboard.py, 零 Spark/Java 依赖)"]
```

## 快速运行指南

### 1. 零 Spark/Java 依赖直启静态看板

仓库已包含真实 955 万行实跑生成的 8 个静态产物文件，直接安装轻量依赖即可查看 4 个看板页面：

```bash
pip install streamlit altair pandas
streamlit run dashboard.py
```

看板页面覆盖：湖仓总览与热点倾斜、Spark SQL 调优实测、Iceberg 运维与审计、数据质量与坏数据隔离。

### 2. 秒级合成数据端到端跑通（`--demo`）

无需下载官方大数据文件，需本地具备 Java 17 与 Python 3.10+：

```bash
pip install -r requirements.txt
python run_pipeline.py --demo --demo-rows-per-month 3000 --small-files 24
```

### 3. 官方 955 万行全量复现（`--full`）

将以下 4 个官方文件放入 `data/raw/`：

- `yellow_tripdata_2024-01.parquet`
- `yellow_tripdata_2024-02.parquet`
- `yellow_tripdata_2024-03.parquet`
- `taxi_zone_lookup.csv`

然后执行（可通过环境变量或 CLI 参数调整内存与并发）：

```bash
python run_pipeline.py --full --driver-memory 3g --shuffle-partitions 24 --small-files 72
```

仅重跑调优基准与 Compaction（复用已有 Iceberg 仓库）：

```bash
python run_pipeline.py --full --only-benchmarks --small-files 72
```

批处理封装脚本（默认读取 `.env` 并校验 8 个输出契约）：

```bash
RUN_MODE=full ./scripts/run_lakehouse_batch.sh
RUN_MODE=demo ./scripts/run_lakehouse_batch.sh
RUN_MODE=benchmarks ./scripts/run_lakehouse_batch.sh
```

### 4. 测试与 CI

```bash
ruff check .
pytest -q
```

GitHub Actions 工作流（[.github/workflows/ci.yml](.github/workflows/ci.yml)）在 Ubuntu + Java 17 + Python 3.11 环境下执行：下载 Iceberg 1.6.1 Runtime JAR、`ruff check .`、`--demo` 端到端跑通（3,000 行/月、24 个小文件），以及 17 项 `pytest` 契约与逻辑测试。

## 目录结构

```text
nyc-tlc-lakehouse-tuning/
├── .github/workflows/ci.yml      # Ruff + --demo + pytest CI
├── .streamlit/config.toml        # 看板主题配置
├── benchmarks/
│   └── run_tuning_bench.py       # 4 组 Spark SQL 调优基准脚本
├── docs/
│   ├── data_dictionary.md        # 表结构、5 条隔离规则与 outputs/ 契约
│   └── tuning_report.md          # 调优实验与物理执行计划复盘报告
├── outputs/                      # 8 个真实 955 万行实跑静态产物
├── scripts/
│   ├── crontab.example           # 月度批处理与基准回归定时示例
│   └── run_lakehouse_batch.sh    # 对齐 run_pipeline.py CLI 的批处理脚本
├── src/tlc_lakehouse/
│   ├── config.py                 # 路径与 Spark 参数配置
│   ├── demo_data.py              # 确定性合成数据生成
│   ├── iceberg_ops.py            # Schema 演化、Compaction、Time Travel 回滚
│   ├── pipeline.py               # Bronze / Quarantine / Silver / Gold 全链路
│   └── spark_session.py          # Spark + Iceberg Catalog 初始化
├── tests/                        # 17 项单元与集成测试
├── dashboard.py                  # 纯静态 Streamlit 4 页监控看板
├── pyproject.toml                # 项目依赖与 pytest / ruff 配置
├── requirements.txt              # 运行与开发依赖清单
└── run_pipeline.py               # 流水线与基准统一 CLI 入口
```

## 客观边界与局限

- **单机 `local[4]` 与多节点集群的差异**：当前调优耗时测自本地单机 Hadoop/Iceberg Catalog，没有跨节点网络 Shuffle、远端对象存储（S3/OSS）高延迟 List/Open 请求及独立 Executor 内存争用。像 8 桶加盐 Join 这类针对长尾任务的优化，在单机上的加速比（`1.21x`）会明显低于分布式集群；而广播 Join、隐藏分区裁剪和 Compaction 在真实对象存储上通常还会叠加更显著的 I/O 收益。
- **批处理边界**：项目聚焦离线月度批处理与历史分区幂等回刷，未接入 Kafka/Structured Streaming 实时流式写入。
- **测试表隔离**：Schema 演化与 Compaction 实验在独立实验表（`silver_schema_evolution_lab`、`silver_compaction_lab`）上执行，以保留 `silver_trips_clean` 的原始 24 列契约和快照审计链。
- **小文件与快照清理**：本仓库验证了 `rewrite_data_files` 与 `rollback_to_snapshot`，生产环境还需配合 `expire_snapshots` 和 `remove_orphan_files` 定期回收历史物理文件。
