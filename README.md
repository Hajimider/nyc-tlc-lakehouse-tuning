<div align="center">

# NYC TLC 湖仓流水线与 Spark SQL 性能调优

955 万行真实行程数据下的 Iceberg v2 分层建模、物理执行计划对比与运维验证

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![PySpark 3.5 / Iceberg 1.6](https://img.shields.io/badge/PySpark%203.5-Iceberg%201.6-E25A1C)](src/tlc_lakehouse/spark_session.py)
[![NYC TLC 2024 Q1](https://img.shields.io/badge/NYC%20TLC%202024%20Q1-9.55M%20Rows-0F5E9C)](outputs/lakehouse_summary.json)
[![Pytest](https://img.shields.io/badge/Pytest-17%20passed-2EA043?logo=pytest&logoColor=white)](tests/)
[![Ruff](https://img.shields.io/badge/Ruff-checked-261230?logo=ruff&logoColor=white)](pyproject.toml)
[![Live Portal](https://img.shields.io/badge/Live%20Portal-GitHub%20Pages-222222?logo=githubpages&logoColor=white)](https://hajimider.github.io/nyc-tlc-lakehouse-tuning/)

[在线静态门户](https://hajimider.github.io/nyc-tlc-lakehouse-tuning/) · [结果速览](#结果速览) · [快速运行](#快速运行) · [静态门户视图](#静态门户视图) · [湖仓架构与质量门禁](#湖仓架构与质量门禁) · [调优实测与运维验证](#spark-sql-4-组调优实测) · [目录结构](#目录结构) · [局限](#局限) · [参考与数据来源](#参考与数据来源)

</div>

---

城市出行流水规模到千万级后，直接建表跑聚合通常会遇到三类实际障碍：地域高度集中让 Shuffle 任务出现长尾，对时间字段套用格式化函数会阻断分区裁剪，碎裂的 Parquet 小文件也会抬高元数据规划与读取开销。

本项目基于 PySpark 3.5.9 与 Apache Iceberg 1.6.1（v2 表格式），在 NYC TLC 2024 Q1 官方 **9,554,778 行**黄色出租车 Parquet 数据上跑通 Bronze → Quarantine / Silver（`MERGE INTO`）→ Gold 流水线，记录了 4 组调优基准的物理执行计划对比与 4 项 Iceberg 运维验证结果。展示层提供零 Spark/Java 依赖的 Streamlit 看板与单文件 Apache ECharts 静态交互门户（[在线访问](https://hajimider.github.io/nyc-tlc-lakehouse-tuning/)，源码 [`portal/index.html`](portal/index.html)，由 [`scripts/build_portal.py`](scripts/build_portal.py) 编译），两者均直读 `outputs/` 静态产物。

![NYC TLC 湖仓与 Spark SQL 调优静态门户总览：规模指标、月度行程走势与热点上车区域帕累托](docs/portal_overview.png)

静态门户（[`portal/index.html`](portal/index.html)）首屏展示原始入湖规模、24 小时分行政区出行曲线、月度营收/行程对照与 Top 20 上车区域倾斜帕累托分布；其余三个视图覆盖 Spark SQL 调优基准对照、Iceberg v2 运维审计时间轴与数据质量隔离门禁。

## 结果速览

数据来源为 NYC TLC Yellow Taxi 2024 Q1（`2024-01`、`2024-02`、`2024-03`），汇总见 [`outputs/lakehouse_summary.json`](outputs/lakehouse_summary.json)、[`outputs/quarantine_summary.csv`](outputs/quarantine_summary.csv) 与 [`outputs/ads_top_zones_skew.csv`](outputs/ads_top_zones_skew.csv)：

| 指标 | 实测值 | 口径说明 |
| :--- | ---: | :--- |
| 原始行程总量（Bronze） | `9,554,778` | 官方 Q1 三个月 Parquet 原始记录 |
| 清洗后有效行程（Silver） | `9,179,286` | 有效保留率 `96.07%` |
| 隔离坏数据（Quarantine） | `375,492` | 隔离率 `3.93%`（5 条规则，与原始总量对账差值为 `0`） |
| 有效总营收 / 平均车费 | `$252.37M` / `$18.71` | 精确总营收 `$252,366,995.46` |
| 平均行程距离 / 信用卡小费率 | `3.296 mi` / `25.59%` | 小费率仅统计 `payment_type = 1` 且 `fare_amount > 0` |
| 曼哈顿行程占比 / 营收占比 | `90.21%` / `75.84%` | `8,280,452` 笔，营收 `$191.40M`（精确 `$191,403,847.74`） |
| Top 1 / Top 10 上车热点占比 | `4.82%` / `38.22%` | `Midtown Center`（`442,024` 笔）；前 10 合计 `3,507,917` 笔 |
| 4 组调优实测加速比 | `1.21x` – `4.63x` | 隐藏分区与列裁剪最高（`2.5581s → 0.5525s`） |

- 5 条隔离规则拦截明细：距离异常 `204,096`（`2.14%`）、车费或总额非正 `139,596`（`1.46%`）、未知或缺失上车区域 `31,435`（`0.33%`）、时间窗口异常 `364`（`0.0038%`）、同批次 `trip_key` 重复 `1`。
- 月度原始 Parquet 含少量跨月时间戳记录（如 `2024-02` 分区较该月源文件清洗结果多 11 行），写入 Bronze 表时已开启 `fanout-enabled = true`。

> [!NOTE]
> 所有基准耗时均测自单机 `local[4]` + 本地 Iceberg Catalog，不包含跨节点网络 Shuffle、远端对象存储（S3/OSS）高延迟 List/Open 请求及多 Executor 资源争用。像 8 桶加盐 Join 在单机上的加速比（`1.21x`）会低于分布式集群；而广播 Join、隐藏分区裁剪与小文件合并在真实对象存储上通常还会叠加更显著的 I/O 收益。

## 快速运行

仓库已附带 955 万行实跑生成的 8 个静态产物与单文件门户，无需 Java 或 Spark 即可直接查看：

```bash
# 浏览器直接打开 portal/index.html，或重新编译门户
python scripts/build_portal.py

# 启动轻量 Streamlit 静态看板
pip install streamlit altair pandas
streamlit run dashboard.py
```

<details>
<summary>展开查看：合成 Demo 跑通、官方 955 万行复现与 CI 测试</summary>

<br>

**1. 合成数据端到端跑通（需 Java 17 与 Python 3.10+）**

```bash
pip install -r requirements.txt
python run_pipeline.py --demo --demo-rows-per-month 3000 --small-files 24
```

**2. 官方 955 万行全量复现**

将 `yellow_tripdata_2024-01.parquet`、`yellow_tripdata_2024-02.parquet`、`yellow_tripdata_2024-03.parquet` 和 `taxi_zone_lookup.csv` 放入 `data/raw/` 后执行：

```bash
python run_pipeline.py --full --driver-memory 3g --shuffle-partitions 24 --small-files 72

# 仅重跑调优基准与 Compaction（复用已有 Iceberg 仓库）
python run_pipeline.py --full --only-benchmarks --small-files 72

# 批处理封装脚本（默认读取 .env 并校验 8 个输出契约）
RUN_MODE=full ./scripts/run_lakehouse_batch.sh
```

**3. 静态检查与自动化测试**

```bash
ruff check .
pytest -q
```

GitHub Actions 工作流（[`.github/workflows/ci.yml`](.github/workflows/ci.yml)）在 Ubuntu + Java 17 + Python 3.11 下下载 Iceberg 1.6.1 Runtime JAR，依次运行 `ruff check .`、`--demo` 端到端流水线与 17 项 `pytest` 测试。

</details>

## 静态门户视图

静态门户（[`portal/index.html`](portal/index.html)）采用左侧窄轨导航的 4 视图结构，除首屏总览外其余 3 个视图如下（`1440×900` 实截）：

<table>
  <tr>
    <td width="100%" valign="top">
      <img src="docs/portal_tuning.png" alt="Spark SQL 调优对照：4 组实验耗时、加速比与三步物理执行计划对照" width="100%" style="height: auto;" />
      <p align="center"><b>02 · Spark SQL 调优对照</b><br>并排对比 4 组实验基线与优化耗时（<code>1.21x</code>–<code>4.63x</code> 加速比），底部可切换实验查看延迟变化、扫描文件数与物理算子演进。</p>
    </td>
  </tr>
  <tr>
    <td width="100%" valign="top">
      <img src="docs/portal_iceberg.png" alt="Iceberg v2 运维审计与时间轴：小文件合并、Schema 演化、幂等回刷与快照回滚" width="100%" style="height: auto;" />
      <p align="center"><b>03 · Iceberg v2 运维审计与时间轴</b><br>左图展示 <code>rewrite_data_files</code> 合并前后的文件数（<code>72 → 2</code>）与耗时（<code>2.09s → 0.77s</code>）；右侧核验 <code>tip_tier</code> 列演化（<code>24 → 25</code> 列）、<code>2024-02</code> 幂等回刷（<code>delta = 0</code>）及 6 条快照演进时间轴。</p>
    </td>
  </tr>
  <tr>
    <td width="100%" valign="top">
      <img src="docs/portal_quality.png" alt="数据质量隔离门禁与对账：有效入湖率、5 条互斥规则拦截分布与核验明细表" width="100%" style="height: auto;" />
      <p align="center"><b>04 · 数据质量隔离门禁与对账</b><br>顶部验证 <code>9,179,286 + 375,492 = 9,554,778</code> 零差额对账；中排展示有效入湖占比与 5 条规则拦截分布（支持线性/对数刻度切换），下方附完整拦截明细表。</p>
    </td>
  </tr>
</table>

## 湖仓架构与质量门禁

```mermaid
flowchart LR
    RAW["NYC TLC Parquet (2024-01~03) + taxi_zone_lookup.csv"] --> BRONZE["Bronze: local.lakehouse.bronze_trips<br/>(months 隐藏分区, 9,554,778)"]
    RAW --> DIM["Dim: local.lakehouse.dim_taxi_zones (265 行)"]
    BRONZE --> GATE{"5 条质量门禁 + trip_key 去重"}
    DIM --> GATE
    GATE -->|"异常 375,492 (3.93%)"| QUAR["Quarantine: local.lakehouse.quarantine_trips"]
    GATE -->|"有效 9,179,286 (96.07%)"| SILVER["Silver: local.lakehouse.silver_trips_clean<br/>(MERGE INTO 幂等回刷)"]
    SILVER --> OPS["Iceberg v2 运维验证<br/>(Schema 演化 / Compaction / Rollback)"]
    SILVER --> GOLD["Gold ADS 表<br/>(borough_kpi / zone_hourly / top_zones_skew)"]
    SILVER --> BENCH["4 组 Spark SQL 调优基准<br/>+ EXPLAIN 物理计划"]
    BRONZE --> BENCH
    QUAR --> OUT["outputs/ (8 个静态 JSON/CSV 产物)"]
    OPS --> OUT
    GOLD --> OUT
    BENCH --> OUT
    OUT --> DASH["Streamlit 看板 & ECharts 静态门户"]
```

完整表结构、字段口径与 `outputs/` 文件契约见 [`docs/data_dictionary.md`](docs/data_dictionary.md)。

### 5 条坏数据隔离规则明细

数据源自 [`outputs/quarantine_summary.csv`](outputs/quarantine_summary.csv)，按 `rejected_rows` 降序排列。规则在 [`src/tlc_lakehouse/pipeline.py`](src/tlc_lakehouse/pipeline.py) 中按「判定优先级」列短路互斥执行，每条异常记录仅归入首个命中的规则（前 4 条为行级判定，第 5 条在通过前 4 条后按同批次 `trip_key` 窗口去重判定）：

| `rule_name` | 判定优先级 | 判定条件 | 拦截行数 | 占原始总量 | 占隔离总量 |
| :--- | :---: | :--- | ---: | ---: | ---: |
| `invalid_trip_distance` | 2 | `trip_distance` 为空、`<= 0` 或 `> 200` 英里 | `204,096` | `2.1361%` | `54.35%` |
| `non_positive_fare_or_total` | 1 | `fare_amount` 为空或 `<= 0`，或 `total_amount` 为空或 `< 0` | `139,596` | `1.4610%` | `37.18%` |
| `unknown_or_missing_pickup_zone` | 4 | `PULocationID` 缺失，或映射至 `Unknown` / `N/A`（如 `264`、`265`） | `31,435` | `0.3290%` | `8.37%` |
| `invalid_trip_time_or_window` | 3 | 时间为空、`dropoff <= pickup`，或上车时间不在 `[2024-01-01, 2024-04-01)` | `364` | `0.0038%` | `0.10%` |
| `duplicate_trip_record` | 5 | 同 `source_month` 批次内 `trip_key` 的 `row_number() > 1` | `1` | `0.0000%` | `0.00%` |
| **合计 / 对账** | — | `9,179,286 (Silver) + 375,492 (Quarantine) = 9,554,778 (Bronze)` | **`375,492`** | **`3.9299%`** | **`100.00%`** |

### Spark SQL 核心代码示例

**1. Silver 层分区对齐 `MERGE INTO` 幂等回刷**（摘自 [`src/tlc_lakehouse/pipeline.py`](src/tlc_lakehouse/pipeline.py#L367-L374)）：

关联条件同时带上分区键 `pickup_month` 与 10 字段 SHA-256 哈希 `trip_key`，避免全表扫描并保证历史月份重跑时 `delta = 0`。

```sql
MERGE INTO local.lakehouse.silver_trips_clean AS target
USING stg_silver_2024_02 AS source
ON target.pickup_month = source.pickup_month
   AND target.trip_key = source.trip_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

**2. 隐藏分区裁剪对照：禁用函数阻断 vs 时间戳范围下推**（摘自 [`benchmarks/run_tuning_bench.py`](benchmarks/run_tuning_bench.py#L345-L386)）：

`bronze_trips` 定义为 `PARTITIONED BY (months(tpep_pickup_datetime))`。基线对分区列套用 `date_format()` 后，Catalyst 只能把条件留在上层 `Filter` 中（扫描 14 个文件 / `9,554,778` 行）；改写为半开时间戳区间并只读 3 列后，`BatchScan` 下推微秒级范围过滤，仅扫描 `2024-02` 的 3 个文件 / `3,007,533` 行：

```python
# 基线：date_format() 阻断分区裁剪 + 宽列聚合（2.5581s，14 个文件）
spark.table(bronze_table).where(
    F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM") == "2024-02"
)

# 优化：半开时间戳范围下推 + 3 列裁剪（0.5525s，3 个文件，4.63x）
spark.table(bronze_table).select(
    "tpep_pickup_datetime", "PULocationID", "total_amount"
).where(
    (F.col("tpep_pickup_datetime") >= F.lit("2024-02-01 00:00:00").cast("timestamp"))
    & (F.col("tpep_pickup_datetime") < F.lit("2024-03-01 00:00:00").cast("timestamp"))
)
```

对应的 `BatchScan` 下推过滤摘录（来自 [`outputs/tuning_explain_plans.json`](outputs/tuning_explain_plans.json)）：

```text
基线: [filters=tpep_pickup_datetime IS NOT NULL, groupedBy=]
优化: [filters=tpep_pickup_datetime IS NOT NULL, tpep_pickup_datetime >= 1706745600000000, tpep_pickup_datetime < 1709251200000000, groupedBy=]
```

**3. Iceberg 原生 binpack 小文件合并**（摘自 [`src/tlc_lakehouse/iceberg_ops.py`](src/tlc_lakehouse/iceberg_ops.py#L162-L173)）：

```sql
CALL local.system.rewrite_data_files(
    table => 'local.lakehouse.silver_compaction_lab',
    strategy => 'binpack',
    options => map(
        'min-input-files', '2',
        'target-file-size-bytes', '134217728'
    )
)
```

## Spark SQL 4 组调优实测

每组变体独立重建 DataFrame 并取 2 次执行均值，数据源自 [`outputs/tuning_benchmarks.csv`](outputs/tuning_benchmarks.csv)；完整物理执行计划复盘见 [`docs/tuning_report.md`](docs/tuning_report.md)：

| 实验组 | 基线方案 | 优化方案 | 处理行数 | 扫描文件 | 基线耗时 | 优化耗时 | 加速比 |
| :--- | :--- | :--- | ---: | :---: | ---: | ---: | ---: |
| `skew_dim_join` | `SortMergeJoin`（禁广播、关 AQE） | `BroadcastHashJoin`（广播 265 行维表） | `9,179,286` | `11 → 11` | `4.6115s` | `1.5858s` | **`2.91x`** |
| `skew_salted_join` | 非加盐 `SortMergeJoin`（曼哈顿单键倾斜） | 8 桶加盐 `SortMergeJoin` | `9,179,286` | `11 → 11` | `7.3128s` | `6.0637s` | **`1.21x`** |
| `partition_column_pruning` | `date_format()` 过滤 + 宽列扫描 | 隐藏分区时间戳范围下推 + 3 列裁剪 | `9,554,778 → 3,007,533` | `14 → 3` | `2.5581s` | `0.5525s` | **`4.63x`** |
| `small_file_compaction` | 72 个碎裂 Parquet 小文件 | `rewrite_data_files`（binpack 合并） | `2,891,854` | `72 → 2` | `2.0869s` | `0.7704s` | **`2.71x`** |

- `skew_dim_join` 将事实表与 265 行维表的关联转为 `BroadcastHashJoin`，消除了 918 万行侧的 Shuffle 与 Sort。
- `skew_salted_join` 在 `local[4]` 上把曼哈顿 `8,280,452` 行（`90.21%`）拆到 8 桶并行执行，但由于单机核数有限且最终按 `(pu_borough, fare_tier)` 聚合多了一轮 `Exchange`，加速比收敛在 `1.21x`；在多节点集群上主要改善单 Task 溢写与 OOM 风险。
- `partition_column_pruning` 将扫描行数减少 `68.52%`、扫描文件数减少 `78.57%`，是 4 组中收益最高的一组。
- `small_file_compaction` 的执行计划树前后完全一致，`2.71x` 加速完全来自文件规整（`72 → 2`，减少 `97.2%`）带来的 Manifest 与 FileScan 开销下降。

### Apache Iceberg v2 运维验证

完整快照与校验记录见 [`outputs/iceberg_ops_audit.json`](outputs/iceberg_ops_audit.json)：

| 运维能力 | 实验对象 | 实测结果 | 状态 |
| :--- | :--- | :--- | :---: |
| `MERGE INTO` 幂等回刷 | `local.lakehouse.silver_trips_clean`（`2024-02`） | 重跑 `2,891,843` 行，前后总行数均 `9,179,286`，`delta = 0` | 通过 |
| Schema 演化 | `local.lakehouse.silver_schema_evolution_lab` | `ALTER TABLE ADD COLUMN tip_tier STRING`，`24 → 25` 列，不重写历史文件 | 通过 |
| Snapshot Time Travel 回滚 | `local.lakehouse.silver_trips_clean` | 注入 `500` 条异常批次后 `9,179,286 → 9,179,786`，回滚至 `9115902777056039585` 恢复 `9,179,286` | 通过 |
| Compaction 小文件合并 | `local.lakehouse.silver_compaction_lab`（`2024-02`） | `72 → 2` 文件，聚合查询 `2.0869s → 0.7704s`（`2.71x`） | 通过 |

## 目录结构

```text
nyc-tlc-lakehouse-tuning/
├── .github/workflows/ci.yml      # Ruff + --demo + pytest CI
├── .streamlit/config.toml        # 看板主题配置
├── benchmarks/
│   └── run_tuning_bench.py       # 4 组 Spark SQL 调优基准脚本
├── docs/
│   ├── data_dictionary.md        # 表结构、5 条隔离规则与 outputs/ 契约
│   ├── tuning_report.md          # 调优实验与物理执行计划复盘报告
│   ├── portal_overview.png       # 静态门户总览视图截图
│   ├── portal_tuning.png         # Spark SQL 调优对照视图截图
│   ├── portal_iceberg.png        # Iceberg v2 运维审计视图截图
│   └── portal_quality.png        # 数据质量隔离门禁视图截图
├── outputs/                      # 8 个真实 955 万行实跑静态产物
├── scripts/
│   ├── build_portal.py           # 纯标准库 Apache ECharts 单文件门户编译器
│   ├── crontab.example           # 月度批处理与基准回归定时示例
│   └── run_lakehouse_batch.sh    # 对齐 run_pipeline.py CLI 的批处理脚本
├── portal/
│   └── index.html                # 编译后的单文件 ECharts 交互门户
├── src/tlc_lakehouse/
│   ├── config.py                 # 路径与 Spark 参数配置
│   ├── demo_data.py              # 确定性合成数据生成
│   ├── iceberg_ops.py            # Schema 演化、Compaction、Time Travel 回滚
│   ├── pipeline.py               # Bronze / Quarantine / Silver / Gold 全链路
│   └── spark_session.py          # Spark + Iceberg Catalog 初始化
├── tests/                        # 17 项单元与集成测试
├── dashboard.py                  # 纯静态 Streamlit 4 页监控看板
└── run_pipeline.py               # 流水线与基准统一 CLI 入口
```

## 局限

- **单机与分布式集群差异**：基准耗时采自单机 `local[4]`，未模拟多节点网络 Shuffle 与远端对象存储高延迟 I/O。
- **批处理边界**：聚焦离线月度批处理与历史分区幂等回刷，未接入 Kafka / Structured Streaming 实时流式写入。
- **实验表隔离**：Schema 演化与 Compaction 在独立实验表上执行，以保留 `silver_trips_clean` 的原始 24 列契约与快照审计链。
- **快照与孤立文件回收**：项目验证了 `rewrite_data_files` 与 `rollback_to_snapshot`，生产环境还需配合 `expire_snapshots` 和 `remove_orphan_files` 定期清理历史物理文件。

## 参考与数据来源

- 主数据集：[NYC TLC Trip Record Data（Yellow Taxi 2024 Q1）](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)与官方 `taxi_zone_lookup.csv`
- 核心引擎与表格式：[Apache Spark SQL](https://spark.apache.org/sql/) · [Apache Iceberg](https://iceberg.apache.org/)
- 展示与工程工具：[Apache ECharts](https://echarts.apache.org/) · [Streamlit](https://streamlit.io/) · [Altair](https://altair-viz.github.io/) · [Pandas](https://pandas.pydata.org/)
- 仓库配套文档：[`docs/data_dictionary.md`](docs/data_dictionary.md) · [`docs/tuning_report.md`](docs/tuning_report.md)
