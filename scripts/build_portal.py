"""编译 NYC TLC 湖仓静态监控与调优控制台（portal/index.html）。

读取 outputs/ 下全部 8 个真实产物文件，动态聚合指标并内嵌 JSON 数据，
生成零 Spark、零 Java 依赖且可直接部署于 GitHub Pages 的单页控制台。
"""

from __future__ import annotations

import argparse
import csv
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUTS_DIR = PROJECT_ROOT / "outputs"
DEFAULT_PORTAL_FILE = PROJECT_ROOT / "portal" / "index.html"

REQUIRED_FILES = (
    "lakehouse_summary.json",
    "ads_borough_kpi.csv",
    "ads_zone_hourly_demand.csv",
    "ads_top_zones_skew.csv",
    "quarantine_summary.csv",
    "tuning_benchmarks.csv",
    "tuning_explain_plans.json",
    "iceberg_ops_audit.json",
)


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _safe_json_for_script(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return raw.replace("</", "<\\/").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")


def _extract_plan_signals(plan_excerpt: str) -> dict[str, Any]:
    scan_cols = re.findall(r"BatchScan\s+[^\[]+\[([^\]]+)\]", plan_excerpt)
    max_scanned_cols = 0
    for col_group in scan_cols:
        cols = [c.strip() for c in col_group.split(",") if c.strip()]
        max_scanned_cols = max(max_scanned_cols, len(cols))

    return {
        "adaptive_plan": "AdaptiveSparkPlan" in plan_excerpt,
        "broadcast_join": "BroadcastHashJoin" in plan_excerpt,
        "sort_merge_join": "SortMergeJoin" in plan_excerpt,
        "uses_salt_explode": "explode(" in plan_excerpt and "salt" in plan_excerpt,
        "partition_range_filter": ">=" in plan_excerpt and "<" in plan_excerpt,
        "non_pushdown_date_format": "date_format(" in plan_excerpt,
        "scanned_columns_count": max_scanned_cols,
    }


def load_portal_payload(outputs_dir: Path) -> dict[str, Any]:
    """读取全部 8 个真实输出文件并构造前端渲染数据包。"""
    missing = [name for name in REQUIRED_FILES if not (outputs_dir / name).is_file()]
    if missing:
        missing_text = ", ".join(missing)
        raise FileNotFoundError(f"Missing required files in outputs/: {missing_text}")

    summary = _read_json(outputs_dir / "lakehouse_summary.json")
    borough_rows_raw = _read_csv_rows(outputs_dir / "ads_borough_kpi.csv")
    hourly_rows_raw = _read_csv_rows(outputs_dir / "ads_zone_hourly_demand.csv")
    skew_rows_raw = _read_csv_rows(outputs_dir / "ads_top_zones_skew.csv")
    quarantine_rows_raw = _read_csv_rows(outputs_dir / "quarantine_summary.csv")
    benchmark_rows_raw = _read_csv_rows(outputs_dir / "tuning_benchmarks.csv")
    explain_plans_raw = _read_json(outputs_dir / "tuning_explain_plans.json")
    iceberg_ops_raw = _read_json(outputs_dir / "iceberg_ops_audit.json")

    # 1. 行政区月度指标与曼哈顿占比（全部动态计算）
    borough_monthly: list[dict[str, Any]] = []
    borough_totals: dict[str, dict[str, float]] = defaultdict(
        lambda: {"trips": 0.0, "revenue": 0.0}
    )
    months_set: set[str] = set()
    for row in borough_rows_raw:
        month = row["pickup_month"]
        borough = row["borough"]
        trips = int(float(row["trips"]))
        revenue = round(float(row["total_revenue"]), 2)
        months_set.add(month)
        borough_totals[borough]["trips"] += trips
        borough_totals[borough]["revenue"] += revenue
        borough_monthly.append(
            {
                "pickup_month": month,
                "borough": borough,
                "trips": trips,
                "total_revenue": revenue,
                "avg_fare": round(float(row["avg_fare"]), 2),
                "avg_distance": round(float(row["avg_distance"]), 2),
                "avg_duration_min": round(float(row["avg_duration_min"]), 2),
                "card_tip_pct": round(float(row["card_tip_pct"]), 2),
            }
        )

    borough_order = [
        b
        for b, _ in sorted(
            borough_totals.items(),
            key=lambda item: item[1]["trips"],
            reverse=True,
        )
    ]
    total_clean_from_borough = sum(v["trips"] for v in borough_totals.values())
    manhattan_trips = int(borough_totals.get("Manhattan", {}).get("trips", 0))
    manhattan_share = (
        manhattan_trips / total_clean_from_borough if total_clean_from_borough > 0 else 0.0
    )

    # 2. 24 小时分行政区出行曲线聚合
    hourly_by_borough: dict[str, list[int]] = {b: [0] * 24 for b in borough_order}
    hourly_rev_by_borough: dict[str, list[float]] = {b: [0.0] * 24 for b in borough_order}
    for row in hourly_rows_raw:
        hour = int(float(row["pickup_hour"]))
        borough = row["borough"]
        if borough not in hourly_by_borough:
            hourly_by_borough[borough] = [0] * 24
            hourly_rev_by_borough[borough] = [0.0] * 24
            borough_order.append(borough)
        if 0 <= hour < 24:
            hourly_by_borough[borough][hour] += int(float(row["trips"]))
            hourly_rev_by_borough[borough][hour] = round(
                hourly_rev_by_borough[borough][hour] + float(row["total_revenue"]),
                2,
            )

    hourly_totals = [
        sum(hourly_by_borough[b][h] for b in borough_order) for h in range(24)
    ]
    peak_hour = max(range(24), key=lambda h: hourly_totals[h]) if hourly_totals else 0

    # 3. Top 20 热点区域帕累托数据
    skew_parsed: list[dict[str, Any]] = []
    for row in skew_rows_raw:
        skew_parsed.append(
            {
                "location_id": int(float(row["location_id"])),
                "borough": row["borough"],
                "zone_name": row["zone_name"],
                "trips": int(float(row["trips"])),
                "trip_share": float(row["trip_share"]),
                "cumulative_share": float(row["cumulative_share"]),
                "avg_fare": round(float(row["avg_fare"]), 2),
            }
        )
    skew_parsed.sort(key=lambda item: item["trips"], reverse=True)
    top20_zones = skew_parsed[:20]

    # 4. 数据质量隔离规则（零差额核验与精确占比）
    raw_total_rows = int(summary["raw_total_rows"])
    silver_clean_rows = int(summary["silver_clean_rows"])
    quarantine_total_rows = int(summary["quarantine_rows"])

    quarantine_rules: list[dict[str, Any]] = []
    quarantine_sum_check = 0
    for row in quarantine_rows_raw:
        rejected_rows = int(float(row["rejected_rows"]))
        quarantine_sum_check += rejected_rows
        exact_raw_share = rejected_rows / raw_total_rows if raw_total_rows > 0 else 0.0
        exact_q_share = (
            rejected_rows / quarantine_total_rows if quarantine_total_rows > 0 else 0.0
        )
        quarantine_rules.append(
            {
                "rule_name": row["rule_name"],
                "rejected_rows": rejected_rows,
                "reported_share": float(row["rejected_share"]),
                "exact_raw_share": exact_raw_share,
                "share_of_quarantine": exact_q_share,
                "description": row["description"],
            }
        )
    quarantine_rules.sort(key=lambda item: item["rejected_rows"], reverse=True)
    reconciliation_delta = raw_total_rows - (silver_clean_rows + quarantine_sum_check)

    # 5. Spark SQL 调优基准与执行计划特征对齐（绝不暴露原始 EXPLAIN 文本墙）
    plan_signals_map: dict[tuple[str, str], dict[str, bool]] = {}
    for item in explain_plans_raw:
        key = (str(item.get("experiment_group", "")), str(item.get("variant", "")))
        plan_signals_map[key] = _extract_plan_signals(str(item.get("plan_excerpt", "")))

    benchmarks: list[dict[str, Any]] = []
    for row in benchmark_rows_raw:
        group = row["experiment_group"]
        variant = row["variant"]
        benchmarks.append(
            {
                "experiment_group": group,
                "variant": variant,
                "role": "baseline" if variant.startswith("baseline_") else "optimized",
                "elapsed_sec": round(float(row["elapsed_sec"]), 4),
                "rows_processed": int(float(row["rows_processed"])),
                "files_scanned": int(float(row["files_scanned"])),
                "speedup_vs_baseline": round(float(row["speedup_vs_baseline"]), 2),
                "notes": row["notes"],
                "plan_signals": plan_signals_map.get((group, variant), {}),
            }
        )

    # 6. Iceberg v2 运维审计（快照 ID 字符串化防止 JS 64 位整数精度截断）
    snapshots_clean: list[dict[str, Any]] = []
    for snap in iceberg_ops_raw.get("snapshots", []):
        snapshots_clean.append(
            {
                "snapshot_id": str(snap.get("snapshot_id", "")),
                "operation": str(snap.get("operation", "")),
                "committed_at": str(snap.get("committed_at", "")),
                "added_records": int(snap.get("added_records", 0)),
                "total_records": int(snap.get("total_records", 0)),
                "note": str(snap.get("note", "")),
            }
        )

    compaction_raw = iceberg_ops_raw.get("compaction", {})
    files_before = int(compaction_raw.get("files_before", 0))
    files_after = int(compaction_raw.get("files_after", 0))
    sec_before = float(compaction_raw.get("query_sec_before", 0.0))
    sec_after = float(compaction_raw.get("query_sec_after", 0.0))
    compaction_clean = {
        "files_before": files_before,
        "files_after": files_after,
        "file_reduction_pct": (
            (files_before - files_after) / files_before if files_before > 0 else 0.0
        ),
        "query_sec_before": round(sec_before, 4),
        "query_sec_after": round(sec_after, 4),
        "latency_reduction_pct": (
            (sec_before - sec_after) / sec_before if sec_before > 0 else 0.0
        ),
        "speedup": round(float(compaction_raw.get("speedup", 1.0)), 2),
    }

    schema_raw = iceberg_ops_raw.get("schema_evolution", {})
    before_cols = list(schema_raw.get("before_columns", []))
    after_cols = list(schema_raw.get("after_columns", []))
    schema_clean = {
        "added_column": str(schema_raw.get("added_column", "")),
        "before_count": len(before_cols),
        "after_count": len(after_cols),
        "before_columns": before_cols,
        "after_columns": after_cols,
        "verified": bool(schema_raw.get("verified", False)),
    }

    time_travel_raw = iceberg_ops_raw.get("time_travel", {})
    time_travel_clean = {
        "good_snapshot_id": str(time_travel_raw.get("good_snapshot_id", "")),
        "corrupted_snapshot_id": str(time_travel_raw.get("corrupted_snapshot_id", "")),
        "corrupted_row_count": int(time_travel_raw.get("corrupted_row_count", 0)),
        "rolled_back_row_count": int(time_travel_raw.get("rolled_back_row_count", 0)),
        "verified": bool(time_travel_raw.get("verified", False)),
    }

    return {
        "meta": {
            "source_files_count": len(REQUIRED_FILES),
            "hourly_source_rows": len(hourly_rows_raw),
            "total_zones_count": len(skew_parsed),
            "explain_plans_count": len(explain_plans_raw),
            "engine_stack": "Spark 3.5.9 + Iceberg 1.6.1",
        },
        "summary": {
            "dataset": summary.get("dataset", ""),
            "generated_at": summary.get("generated_at", ""),
            "mode": summary.get("mode", ""),
            "months_loaded": summary.get("months_loaded", sorted(months_set)),
            "raw_total_rows": raw_total_rows,
            "silver_clean_rows": silver_clean_rows,
            "quarantine_rows": quarantine_total_rows,
            "quarantine_rate": float(summary.get("quarantine_rate", 0.0)),
            "clean_pass_rate": (
                silver_clean_rows / raw_total_rows if raw_total_rows > 0 else 0.0
            ),
            "total_revenue_usd": round(float(summary.get("total_revenue_usd", 0.0)), 2),
            "avg_trip_distance_miles": round(
                float(summary.get("avg_trip_distance_miles", 0.0)), 3
            ),
            "avg_fare_usd": round(float(summary.get("avg_fare_usd", 0.0)), 2),
            "avg_tip_pct_card": round(float(summary.get("avg_tip_pct_card", 0.0)), 2),
            "top_pickup_zone": summary.get("top_pickup_zone", ""),
            "top_zone_share": float(summary.get("top_zone_share", 0.0)),
            "manhattan_trips": manhattan_trips,
            "manhattan_share": manhattan_share,
            "idempotent_merge_verified": bool(
                summary.get("idempotent_merge_verified", False)
            ),
            "backfill_month": str(summary.get("backfill_month", "")),
            "backfill_row_delta": int(summary.get("backfill_row_delta", 0)),
            "schema_evolution_verified": bool(
                summary.get("schema_evolution_verified", False)
            ),
            "time_travel_rollback_verified": bool(
                summary.get("time_travel_rollback_verified", False)
            ),
        },
        "overview": {
            "months": sorted(months_set),
            "borough_order": borough_order,
            "borough_monthly": borough_monthly,
            "hourly": {
                "hours": list(range(24)),
                "by_borough": hourly_by_borough,
                "revenue_by_borough": hourly_rev_by_borough,
                "peak_hour": peak_hour,
                "peak_hour_trips": hourly_totals[peak_hour] if hourly_totals else 0,
            },
            "top20_zones": top20_zones,
            "top20_cumulative_share": (
                top20_zones[-1]["cumulative_share"] if top20_zones else 0.0
            ),
        },
        "tuning": {
            "benchmarks": benchmarks,
        },
        "iceberg_ops": {
            "snapshots": snapshots_clean,
            "compaction": compaction_clean,
            "schema_evolution": schema_clean,
            "time_travel": time_travel_clean,
        },
        "quality": {
            "raw_total_rows": raw_total_rows,
            "silver_clean_rows": silver_clean_rows,
            "quarantine_rows": quarantine_total_rows,
            "quarantine_sum_check": quarantine_sum_check,
            "reconciliation_delta": reconciliation_delta,
            "rules": quarantine_rules,
        },
    }


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NYC TLC 湖仓监控与 Spark SQL 调优控制台</title>
  <style>
    :root {
      --bg-canvas: #0B1120;
      --bg-sidebar: #070D19;
      --bg-card: #111827;
      --bg-card-elevated: #0F172A;
      --bg-hover: rgba(30, 41, 59, 0.72);
      --border-subtle: #1E293B;
      --border-strong: #334155;
      --text-primary: #F1F5F9;
      --text-secondary: #94A3B8;
      --text-muted: #64748B;
      --accent-cyan: #06B6D4;
      --accent-blue: #3B82F6;
      --accent-green: #10B981;
      --accent-amber: #F59E0B;
      --accent-rose: #F43F5E;
      --accent-violet: #8B5CF6;
      --radius-lg: 14px;
      --radius-md: 10px;
      --radius-sm: 6px;
      --sidebar-w: 248px;
      --topbar-h: 68px;
      --shadow-card: 0 8px 28px rgba(2, 6, 23, 0.42);
    }

    * {
      box-sizing: border-box;
      margin: 0;
      padding: 0;
    }

    html, body {
      min-height: 100%;
      background-color: var(--bg-canvas);
      color: var(--text-primary);
      font-family: Inter, -apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", "Segoe UI", sans-serif;
      font-size: 14px;
      line-height: 1.55;
      -webkit-font-smoothing: antialiased;
    }

    .tabular-nums {
      font-variant-numeric: tabular-nums;
    }

    .mono {
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-variant-numeric: tabular-nums;
    }

    /* App Shell */
    .app-shell {
      display: flex;
      min-height: 100vh;
    }

    /* Sidebar */
    .sidebar {
      position: fixed;
      top: 0;
      left: 0;
      bottom: 0;
      width: var(--sidebar-w);
      background: var(--bg-sidebar);
      border-right: 1px solid var(--border-subtle);
      display: flex;
      flex-direction: column;
      z-index: 40;
    }

    .brand-header {
      height: var(--topbar-h);
      padding: 0 20px;
      display: flex;
      align-items: center;
      gap: 12px;
      border-bottom: 1px solid var(--border-subtle);
    }

    .brand-logo {
      width: 34px;
      height: 34px;
      border-radius: 9px;
      background: linear-gradient(135deg, rgba(6, 182, 212, 0.22), rgba(59, 130, 246, 0.26));
      border: 1px solid rgba(6, 182, 212, 0.45);
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      box-shadow: 0 0 18px rgba(6, 182, 212, 0.18);
    }

    .brand-title {
      font-size: 14px;
      font-weight: 700;
      letter-spacing: 0.01em;
      color: var(--text-primary);
    }

    .brand-sub {
      font-size: 11px;
      color: var(--text-muted);
      margin-top: 1px;
    }

    .nav-section {
      padding: 18px 12px;
      flex: 1;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .nav-group-label {
      font-size: 11px;
      font-weight: 600;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      color: var(--text-muted);
      padding: 4px 10px 8px;
    }

    .nav-btn {
      width: 100%;
      border: 1px solid transparent;
      background: transparent;
      color: var(--text-secondary);
      border-radius: var(--radius-md);
      padding: 11px 12px;
      display: flex;
      align-items: center;
      gap: 11px;
      cursor: pointer;
      font-size: 13.5px;
      font-weight: 500;
      text-align: left;
      position: relative;
      transition: background 0.18s ease, color 0.18s ease, border-color 0.18s ease;
    }

    .nav-btn:hover {
      background: rgba(30, 41, 59, 0.55);
      color: var(--text-primary);
    }

    .nav-btn.active {
      background: linear-gradient(90deg, rgba(6, 182, 212, 0.16), rgba(59, 130, 246, 0.08));
      border-color: rgba(6, 182, 212, 0.34);
      color: #F8FAFC;
      font-weight: 600;
    }

    .nav-btn.active::before {
      content: "";
      position: absolute;
      left: 0;
      top: 8px;
      bottom: 8px;
      width: 3px;
      border-radius: 0 3px 3px 0;
      background: var(--accent-cyan);
      box-shadow: 0 0 10px rgba(6, 182, 212, 0.8);
    }

    .nav-icon {
      width: 18px;
      height: 18px;
      flex-shrink: 0;
      opacity: 0.85;
    }

    .nav-btn.active .nav-icon {
      color: var(--accent-cyan);
      opacity: 1;
    }

    .sidebar-footer {
      padding: 14px 16px;
      border-top: 1px solid var(--border-subtle);
      background: rgba(11, 17, 32, 0.6);
      font-size: 11.5px;
      color: var(--text-muted);
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .sidebar-meta-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
    }

    .sidebar-meta-val {
      color: var(--text-secondary);
      font-weight: 500;
    }

    .status-dot {
      display: inline-block;
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--accent-green);
      box-shadow: 0 0 8px rgba(16, 185, 129, 0.8);
      margin-right: 6px;
    }

    /* Main Area */
    .main-area {
      margin-left: var(--sidebar-w);
      flex: 1;
      min-width: 0;
      display: flex;
      flex-direction: column;
    }

    /* Topbar */
    .topbar {
      position: sticky;
      top: 0;
      z-index: 30;
      min-height: var(--topbar-h);
      padding: 12px 26px;
      background: rgba(11, 17, 32, 0.86);
      backdrop-filter: blur(12px);
      border-bottom: 1px solid var(--border-subtle);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
    }

    .topbar-left {
      display: flex;
      flex-direction: column;
      gap: 4px;
      min-width: 0;
    }

    .topbar-title-row {
      display: flex;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
    }

    .topbar-title {
      font-size: 16px;
      font-weight: 700;
      color: var(--text-primary);
      letter-spacing: -0.01em;
    }

    .cluster-pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 11.5px;
      font-weight: 500;
      color: #BAE6FD;
      background: rgba(6, 182, 212, 0.1);
      border: 1px solid rgba(6, 182, 212, 0.3);
    }

    .topbar-badges {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .verify-badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 5px 11px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
      border: 1px solid transparent;
    }

    .verify-badge.pass {
      color: #6EE7B7;
      background: rgba(16, 185, 129, 0.12);
      border-color: rgba(16, 185, 129, 0.35);
    }

    .verify-badge.fail {
      color: #FDA4AF;
      background: rgba(244, 63, 94, 0.14);
      border-color: rgba(244, 63, 94, 0.38);
    }

    .verify-badge svg {
      width: 13px;
      height: 13px;
    }

    /* Main Content */
    .content-wrap {
      padding: 22px 26px 36px;
      max-width: 1620px;
      width: 100%;
    }

    .tab-panel {
      display: none;
      flex-direction: column;
      gap: 18px;
      animation: fadeIn 0.2s ease;
    }

    .tab-panel.active {
      display: flex;
    }

    @keyframes fadeIn {
      from { opacity: 0; transform: translateY(4px); }
      to { opacity: 1; transform: translateY(0); }
    }

    .section-head {
      display: flex;
      align-items: flex-end;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
    }

    .section-title {
      font-size: 15px;
      font-weight: 650;
      color: var(--text-primary);
    }

    .section-desc {
      font-size: 12.5px;
      color: var(--text-secondary);
      margin-top: 2px;
    }

    /* Grids */
    .kpi-grid-6 {
      display: grid;
      grid-template-columns: repeat(6, minmax(0, 1fr));
      gap: 14px;
    }

    .kpi-grid-4 {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 14px;
    }

    .kpi-grid-3 {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 14px;
    }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 16px;
    }

    .grid-12 {
      display: grid;
      grid-template-columns: repeat(12, minmax(0, 1fr));
      gap: 16px;
    }

    .col-7 { grid-column: span 7; }
    .col-5 { grid-column: span 5; }
    .col-6 { grid-column: span 6; }
    .col-12 { grid-column: span 12; }

    /* Cards */
    .card {
      background: var(--bg-card);
      border: 1px solid var(--border-subtle);
      border-radius: var(--radius-lg);
      padding: 18px 20px;
      box-shadow: var(--shadow-card);
      position: relative;
      overflow: hidden;
    }

    .kpi-card {
      background: linear-gradient(180deg, rgba(17, 24, 39, 0.96), rgba(15, 23, 42, 0.92));
      border: 1px solid var(--border-subtle);
      border-radius: var(--radius-lg);
      padding: 15px 16px;
      position: relative;
      overflow: hidden;
      transition: border-color 0.2s ease, transform 0.2s ease;
    }

    .kpi-card::before {
      content: "";
      position: absolute;
      top: 0;
      left: 0;
      right: 0;
      height: 2px;
      background: var(--kpi-accent, var(--accent-cyan));
      opacity: 0.85;
    }

    .kpi-card:hover {
      border-color: rgba(51, 65, 85, 0.95);
      transform: translateY(-1px);
    }

    .kpi-label {
      font-size: 12px;
      color: var(--text-secondary);
      font-weight: 500;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
    }

    .kpi-value {
      font-size: 24px;
      font-weight: 700;
      color: var(--text-primary);
      margin-top: 8px;
      letter-spacing: -0.02em;
      line-height: 1.2;
    }

    .kpi-sub {
      font-size: 11.5px;
      color: var(--text-muted);
      margin-top: 6px;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .card-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 14px;
      flex-wrap: wrap;
    }

    .card-title {
      font-size: 14px;
      font-weight: 650;
      color: var(--text-primary);
      display: flex;
      align-items: center;
      gap: 8px;
    }

    .card-subtitle {
      font-size: 12px;
      color: var(--text-muted);
      margin-top: 2px;
    }

    .chart-box {
      width: 100%;
      height: 330px;
    }

    .chart-box-tall {
      width: 100%;
      height: 365px;
    }

    .chart-box-sm {
      width: 100%;
      height: 280px;
    }

    /* Segmented Controls / Pills */
    .seg-group {
      display: inline-flex;
      background: var(--bg-card-elevated);
      border: 1px solid var(--border-subtle);
      border-radius: 8px;
      padding: 3px;
      gap: 3px;
      flex-wrap: wrap;
    }

    .seg-btn {
      border: none;
      background: transparent;
      color: var(--text-secondary);
      font-size: 12px;
      font-weight: 500;
      padding: 5px 11px;
      border-radius: 6px;
      cursor: pointer;
      transition: background 0.15s ease, color 0.15s ease;
    }

    .seg-btn:hover {
      color: var(--text-primary);
    }

    .seg-btn.active {
      background: rgba(6, 182, 212, 0.18);
      color: #E0F2FE;
      font-weight: 600;
      box-shadow: inset 0 0 0 1px rgba(6, 182, 212, 0.4);
    }

    /* Tags & Chips */
    .tag {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 3px 9px;
      border-radius: 6px;
      font-size: 11.5px;
      font-weight: 600;
    }

    .tag-cyan { background: rgba(6, 182, 212, 0.14); color: #67E8F9; border: 1px solid rgba(6, 182, 212, 0.3); }
    .tag-blue { background: rgba(59, 130, 246, 0.14); color: #93C5FD; border: 1px solid rgba(59, 130, 246, 0.3); }
    .tag-green { background: rgba(16, 185, 129, 0.14); color: #6EE7B7; border: 1px solid rgba(16, 185, 129, 0.32); }
    .tag-amber { background: rgba(245, 158, 11, 0.14); color: #FCD34D; border: 1px solid rgba(245, 158, 11, 0.32); }
    .tag-rose { background: rgba(244, 63, 94, 0.14); color: #FDA4AF; border: 1px solid rgba(244, 63, 94, 0.34); }
    .tag-slate { background: rgba(148, 163, 184, 0.12); color: #CBD5E1; border: 1px solid rgba(148, 163, 184, 0.25); }

    /* Tuning Compare Cards */
    .compare-card {
      background: var(--bg-card-elevated);
      border: 1px solid var(--border-subtle);
      border-radius: 12px;
      padding: 16px 18px;
      display: flex;
      flex-direction: column;
      gap: 12px;
    }

    .compare-card.baseline {
      border-top: 2px solid var(--accent-amber);
    }

    .compare-card.optimized {
      border-top: 2px solid var(--accent-green);
      background: linear-gradient(180deg, rgba(16, 185, 129, 0.05), rgba(15, 23, 42, 0.96));
    }

    .compare-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }

    .compare-title {
      font-size: 14px;
      font-weight: 650;
      color: var(--text-primary);
    }

    .compare-elapsed {
      font-size: 16px;
      font-weight: 700;
    }

    .step-list {
      list-style: none;
      display: flex;
      flex-direction: column;
      gap: 9px;
    }

    .step-item {
      display: flex;
      align-items: flex-start;
      gap: 10px;
      font-size: 13px;
      color: #CBD5E1;
      background: rgba(11, 17, 32, 0.55);
      border: 1px solid rgba(30, 41, 59, 0.85);
      border-radius: 8px;
      padding: 9px 11px;
    }

    .step-num {
      width: 20px;
      height: 20px;
      border-radius: 50%;
      font-size: 11px;
      font-weight: 700;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      margin-top: 1px;
    }

    .baseline .step-num {
      background: rgba(245, 158, 11, 0.16);
      color: #FCD34D;
      border: 1px solid rgba(245, 158, 11, 0.35);
    }

    .optimized .step-num {
      background: rgba(16, 185, 129, 0.16);
      color: #6EE7B7;
      border: 1px solid rgba(16, 185, 129, 0.38);
    }

    .compare-takeaway {
      font-size: 12.5px;
      color: var(--text-secondary);
      padding-top: 8px;
      border-top: 1px dashed var(--border-subtle);
    }

    /* Tables */
    .table-wrap {
      width: 100%;
      overflow-x: auto;
    }

    table.data-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
    }

    table.data-table thead th {
      text-align: left;
      padding: 10px 12px;
      color: var(--text-secondary);
      font-weight: 600;
      background: rgba(15, 23, 42, 0.85);
      border-bottom: 1px solid var(--border-strong);
      white-space: nowrap;
    }

    table.data-table tbody td {
      padding: 10px 12px;
      border-bottom: 1px solid var(--border-subtle);
      color: var(--text-primary);
      vertical-align: middle;
    }

    table.data-table tbody tr:hover {
      background: rgba(30, 41, 59, 0.38);
    }

    .num-right {
      text-align: right;
    }

    /* Banner Strip */
    .compaction-banner {
      background: linear-gradient(90deg, rgba(6, 182, 212, 0.11), rgba(16, 185, 129, 0.08), rgba(17, 24, 39, 0.95));
      border: 1px solid rgba(6, 182, 212, 0.32);
      border-radius: var(--radius-lg);
      padding: 16px 20px;
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 16px;
    }

    .banner-item {
      display: flex;
      flex-direction: column;
      gap: 4px;
      padding-right: 14px;
      border-right: 1px solid rgba(51, 65, 85, 0.55);
    }

    .banner-item:last-child {
      border-right: none;
      padding-right: 0;
    }

    .banner-label {
      font-size: 11.5px;
      color: var(--text-secondary);
    }

    .banner-value {
      font-size: 20px;
      font-weight: 700;
      color: var(--text-primary);
      display: flex;
      align-items: baseline;
      gap: 8px;
      flex-wrap: wrap;
    }

    .banner-sub {
      font-size: 11.5px;
      color: var(--text-muted);
    }

    /* Timeline */
    .timeline {
      position: relative;
      padding-left: 26px;
      display: flex;
      flex-direction: column;
      gap: 14px;
    }

    .timeline::before {
      content: "";
      position: absolute;
      left: 8px;
      top: 10px;
      bottom: 10px;
      width: 2px;
      background: linear-gradient(180deg, var(--accent-blue), var(--accent-cyan), var(--accent-rose), var(--accent-green));
      opacity: 0.45;
    }

    .tl-item {
      position: relative;
      background: var(--bg-card-elevated);
      border: 1px solid var(--border-subtle);
      border-radius: 11px;
      padding: 13px 16px;
      transition: border-color 0.18s ease;
    }

    .tl-item::before {
      content: "";
      position: absolute;
      left: -23px;
      top: 18px;
      width: 11px;
      height: 11px;
      border-radius: 50%;
      background: var(--accent-cyan);
      border: 2px solid var(--bg-canvas);
      box-shadow: 0 0 0 3px rgba(6, 182, 212, 0.22);
    }

    .tl-item.tl-corrupted {
      border-color: rgba(244, 63, 94, 0.55);
      background: linear-gradient(90deg, rgba(244, 63, 94, 0.11), rgba(15, 23, 42, 0.96));
    }

    .tl-item.tl-corrupted::before {
      background: var(--accent-rose);
      box-shadow: 0 0 0 4px rgba(244, 63, 94, 0.28);
    }

    .tl-item.tl-rollback {
      border-color: rgba(16, 185, 129, 0.55);
      background: linear-gradient(90deg, rgba(16, 185, 129, 0.11), rgba(15, 23, 42, 0.96));
    }

    .tl-item.tl-rollback::before {
      background: var(--accent-green);
      box-shadow: 0 0 0 4px rgba(16, 185, 129, 0.28);
    }

    .tl-item.tl-overwrite::before {
      background: var(--accent-blue);
      box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.24);
    }

    .tl-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }

    .tl-title-group {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .tl-step-title {
      font-size: 13.5px;
      font-weight: 650;
      color: var(--text-primary);
    }

    .tl-meta {
      margin-top: 8px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
      font-size: 12px;
      color: var(--text-secondary);
    }

    .tl-metrics {
      display: flex;
      align-items: center;
      gap: 16px;
      flex-wrap: wrap;
    }

    /* Schema & Audit Cards */
    .audit-stack {
      display: flex;
      flex-direction: column;
      gap: 14px;
    }

    .audit-kv-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 10px;
      margin-top: 10px;
    }

    .kv-box {
      background: var(--bg-card-elevated);
      border: 1px solid var(--border-subtle);
      border-radius: 8px;
      padding: 10px 12px;
    }

    .kv-label {
      font-size: 11px;
      color: var(--text-muted);
    }

    .kv-val {
      font-size: 14px;
      font-weight: 650;
      color: var(--text-primary);
      margin-top: 3px;
      word-break: break-all;
    }

    .col-chips {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      margin-top: 10px;
    }

    .col-chip {
      font-size: 11px;
      padding: 2px 7px;
      border-radius: 5px;
      background: rgba(30, 41, 59, 0.7);
      border: 1px solid var(--border-subtle);
      color: var(--text-secondary);
    }

    .col-chip.added {
      background: rgba(16, 185, 129, 0.16);
      border-color: rgba(16, 185, 129, 0.45);
      color: #6EE7B7;
      font-weight: 650;
    }

    /* Reconciliation Strip */
    .reconcile-strip {
      background: linear-gradient(90deg, rgba(16, 185, 129, 0.08), rgba(17, 24, 39, 0.96));
      border: 1px solid rgba(16, 185, 129, 0.3);
      border-radius: var(--radius-lg);
      padding: 15px 20px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
    }

    .reconcile-eq {
      display: flex;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
      font-size: 13px;
    }

    .eq-box {
      background: var(--bg-card-elevated);
      border: 1px solid var(--border-subtle);
      border-radius: 8px;
      padding: 7px 12px;
      display: flex;
      flex-direction: column;
    }

    .eq-box span:first-child {
      font-size: 11px;
      color: var(--text-muted);
    }

    .eq-box strong {
      font-size: 15px;
      margin-top: 1px;
    }

    .eq-op {
      font-size: 16px;
      font-weight: 700;
      color: var(--text-muted);
    }

    .chart-fallback {
      height: 100%;
      display: flex;
      align-items: center;
      justify-content: center;
      text-align: center;
      color: var(--text-muted);
      border: 1px dashed var(--border-strong);
      border-radius: 10px;
      padding: 20px;
      font-size: 13px;
    }

    /* Responsive */
    @media (max-width: 1360px) {
      .kpi-grid-6 {
        grid-template-columns: repeat(3, minmax(0, 1fr));
      }
    }

    @media (max-width: 1120px) {
      .col-7, .col-5, .col-6 {
        grid-column: span 12;
      }
      .grid-2, .compaction-banner, .kpi-grid-4 {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
      .banner-item {
        border-right: none;
        padding-right: 0;
      }
    }

    @media (max-width: 860px) {
      .sidebar {
        position: static;
        width: 100%;
        height: auto;
        border-right: none;
        border-bottom: 1px solid var(--border-subtle);
      }
      .app-shell {
        flex-direction: column;
      }
      .main-area {
        margin-left: 0;
      }
      .nav-section {
        flex-direction: row;
        overflow-x: auto;
        padding: 10px 12px;
      }
      .nav-group-label, .sidebar-footer {
        display: none;
      }
      .nav-btn {
        width: auto;
        white-space: nowrap;
      }
      .kpi-grid-6, .kpi-grid-4, .kpi-grid-3, .grid-2, .compaction-banner {
        grid-template-columns: 1fr;
      }
    }
  </style>
</head>
<body>
  <div class="app-shell">
    <aside class="sidebar">
      <div class="brand-header">
        <div class="brand-logo" aria-hidden="true">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="#06B6D4" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <polygon points="12 2 2 7 12 12 22 7 12 2"></polygon>
            <polyline points="2 17 12 22 22 17"></polyline>
            <polyline points="2 12 12 17 22 12"></polyline>
          </svg>
        </div>
        <div>
          <div class="brand-title">NYC TLC Lakehouse</div>
          <div class="brand-sub">湖仓监控与调优控制台</div>
        </div>
      </div>

      <nav class="nav-section" aria-label="控制台视图导航">
        <div class="nav-group-label">监控视图</div>
        <button class="nav-btn active" data-tab="overview" type="button">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <rect x="3" y="3" width="7" height="7" rx="1"></rect>
            <rect x="14" y="3" width="7" height="7" rx="1"></rect>
            <rect x="14" y="14" width="7" height="7" rx="1"></rect>
            <rect x="3" y="14" width="7" height="7" rx="1"></rect>
          </svg>
          <span>湖仓总览与倾斜</span>
        </button>
        <button class="nav-btn" data-tab="tuning" type="button">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <polyline points="22 12 18 12 15 21 9 3 6 12 2 12"></polyline>
          </svg>
          <span>Spark SQL 调优基准</span>
        </button>
        <button class="nav-btn" data-tab="iceberg" type="button">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <ellipse cx="12" cy="5" rx="9" ry="3"></ellipse>
            <path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3"></path>
            <path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"></path>
          </svg>
          <span>Iceberg v2 运维审计</span>
        </button>
        <button class="nav-btn" data-tab="quality" type="button">
          <svg class="nav-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"></path>
            <polyline points="9 12 11 14 15 10"></polyline>
          </svg>
          <span>数据质量隔离门禁</span>
        </button>
      </nav>

      <div class="sidebar-footer" id="sidebar-footer"></div>
    </aside>

    <div class="main-area">
      <header class="topbar">
        <div class="topbar-left">
          <div class="topbar-title-row">
            <h1 class="topbar-title">NYC TLC 湖仓监控与 Spark SQL 调优控制台</h1>
            <span class="cluster-pill tabular-nums" id="cluster-meta-pill"></span>
          </div>
        </div>
        <div class="topbar-badges" id="topbar-badges"></div>
      </header>

      <main class="content-wrap">
        <!-- Tab 1: Overview & Skew -->
        <section id="tab-overview" class="tab-panel active">
          <div class="kpi-grid-6" id="overview-kpis"></div>

          <div class="grid-12">
            <div class="card col-7">
              <div class="card-header">
                <div>
                  <div class="card-title">24 小时分行政区出行需求曲线</div>
                  <div class="card-subtitle" id="hourly-subtitle"></div>
                </div>
                <span class="tag tag-cyan">点击图例可筛选行政区</span>
              </div>
              <div id="chart-hourly" class="chart-box"></div>
            </div>

            <div class="card col-5">
              <div class="card-header">
                <div>
                  <div class="card-title" id="borough-chart-title">各行政区月度营收对比</div>
                  <div class="card-subtitle">按月份统计清洗入湖后的行政区经营规模</div>
                </div>
                <div class="seg-group" id="borough-metric-toggle">
                  <button class="seg-btn active" data-metric="total_revenue" type="button">月度营收</button>
                  <button class="seg-btn" data-metric="trips" type="button">月度行程</button>
                </div>
              </div>
              <div id="chart-borough" class="chart-box"></div>
            </div>

            <div class="card col-12">
              <div class="card-header">
                <div>
                  <div class="card-title">Top 20 热点上车区域倾斜帕累托分布</div>
                  <div class="card-subtitle" id="pareto-subtitle"></div>
                </div>
                <div id="pareto-tags" style="display:flex;gap:8px;flex-wrap:wrap;"></div>
              </div>
              <div id="chart-pareto" class="chart-box-tall"></div>
            </div>
          </div>
        </section>

        <!-- Tab 2: Spark SQL Tuning Benchmarks -->
        <section id="tab-tuning" class="tab-panel">
          <div class="kpi-grid-4" id="tuning-kpis"></div>

          <div class="grid-2">
            <div class="card">
              <div class="card-header">
                <div>
                  <div class="card-title">4 组实验查询耗时前后对比</div>
                  <div class="card-subtitle">单位：秒（数值越低表示查询响应越快）</div>
                </div>
                <span class="tag tag-slate">Baseline vs Tuned</span>
              </div>
              <div id="chart-bench-elapsed" class="chart-box"></div>
            </div>

            <div class="card">
              <div class="card-header">
                <div>
                  <div class="card-title">相对基线查询加速比</div>
                  <div class="card-subtitle">虚线标注 1.00x 基线水平（倍数越高收益越显著）</div>
                </div>
                <span class="tag tag-cyan">实测加速倍数</span>
              </div>
              <div id="chart-bench-speedup" class="chart-box"></div>
            </div>
          </div>

          <div class="card">
            <div class="card-header">
              <div>
                <div class="card-title">优化方案前后对照解析</div>
                <div class="card-subtitle">点击切换实验组，查看基线瓶颈、优化措施、三步执行流程及扫描开销变化</div>
              </div>
              <div class="seg-group" id="tuning-group-tabs"></div>
            </div>

            <div class="kpi-grid-3" id="tuning-delta-strip" style="margin-bottom:16px;"></div>
            <div class="grid-2" id="tuning-compare-cards"></div>
          </div>

          <div class="card">
            <div class="card-header">
              <div>
                <div class="card-title">Spark SQL 基准实测明细表</div>
                <div class="card-subtitle">涵盖 4 组实验共 8 项变体的耗时、处理行数、扫描文件数与加速比</div>
              </div>
            </div>
            <div class="table-wrap">
              <table class="data-table" id="tuning-summary-table"></table>
            </div>
          </div>
        </section>

        <!-- Tab 3: Iceberg v2 Ops Audit -->
        <section id="tab-iceberg" class="tab-panel">
          <div class="compaction-banner" id="compaction-banner"></div>

          <div class="grid-12">
            <div class="card col-7">
              <div class="card-header">
                <div>
                  <div class="card-title">小文件合并（Compaction）前后双维对照</div>
                  <div class="card-subtitle">通过 Iceberg 原生 binpack 文件重写同步压降文件碎片与查询延迟</div>
                </div>
                <span class="tag tag-green">rewrite_data_files</span>
              </div>
              <div id="chart-compaction" class="chart-box"></div>
            </div>

            <div class="col-5 audit-stack">
              <div class="card" id="schema-evolution-card"></div>
              <div class="card" id="idempotent-backfill-card"></div>
            </div>

            <div class="card col-12">
              <div class="card-header">
                <div>
                  <div class="card-title">Iceberg Snapshot 演进与 Time Travel 回滚时间轴</div>
                  <div class="card-subtitle" id="timeline-subtitle"></div>
                </div>
                <div style="display:flex;gap:8px;flex-wrap:wrap;">
                  <span class="tag tag-rose">红色：误写异常批次</span>
                  <span class="tag tag-green">绿色：秒级回滚恢复</span>
                </div>
              </div>
              <div class="timeline" id="snapshot-timeline"></div>
            </div>
          </div>
        </section>

        <!-- Tab 4: Data Quality Quarantine Gate -->
        <section id="tab-quality" class="tab-panel">
          <div class="reconcile-strip" id="reconcile-strip"></div>

          <div class="grid-12">
            <div class="card col-5">
              <div class="card-header">
                <div>
                  <div class="card-title">有效入湖与异常隔离占比</div>
                  <div class="card-subtitle">Silver 有效记录与 Quarantine 隔离记录零差额对账</div>
                </div>
                <span class="tag tag-green" id="reconcile-badge"></span>
              </div>
              <div id="chart-quality-donut" class="chart-box"></div>
            </div>

            <div class="card col-7">
              <div class="card-header">
                <div>
                  <div class="card-title">5 条互斥门禁规则拦截量分布</div>
                  <div class="card-subtitle">占比按原始总行程精确计算至小数点后 4 位</div>
                </div>
                <div class="seg-group" id="quality-scale-toggle">
                  <button class="seg-btn active" data-scale="linear" type="button">线性刻度</button>
                  <button class="seg-btn" data-scale="log" type="button">对数刻度</button>
                </div>
              </div>
              <div id="chart-quality-rules" class="chart-box"></div>
            </div>

            <div class="card col-12">
              <div class="card-header">
                <div>
                  <div class="card-title">质量隔离规则明细与拦截核验表</div>
                  <div class="card-subtitle">规则按短路互斥优先级执行，每条异常记录仅归属首个触发规则</div>
                </div>
              </div>
              <div class="table-wrap">
                <table class="data-table" id="quality-rules-table"></table>
              </div>
            </div>
          </div>
        </section>
      </main>
    </div>
  </div>

  <script id="portal-data" type="application/json">__PORTAL_DATA_JSON__</script>
  <script>
    (function () {
      "use strict";

      const DATA = JSON.parse(document.getElementById("portal-data").textContent);

      const COLORS = {
        cyan: "#06B6D4",
        blue: "#3B82F6",
        green: "#10B981",
        amber: "#F59E0B",
        rose: "#F43F5E",
        violet: "#8B5CF6",
        slate: "#64748B",
        slateLight: "#94A3B8",
        grid: "#1E293B",
        text: "#E2E8F0",
        tooltipBg: "rgba(7, 13, 25, 0.96)",
        tooltipBorder: "#334155"
      };

      const BOROUGH_COLORS = {
        "Manhattan": "#06B6D4",
        "Queens": "#3B82F6",
        "Brooklyn": "#F59E0B",
        "Bronx": "#8B5CF6",
        "EWR": "#F43F5E",
        "Staten Island": "#10B981"
      };

      const GROUP_LABELS = {
        skew_dim_join: "维表广播 Join",
        skew_salted_join: "8 桶加盐防倾斜",
        partition_column_pruning: "分区与列裁剪",
        small_file_compaction: "小文件合并"
      };

      const RULE_CN_META = {
        invalid_trip_distance: {
          label: "行程距离越界或缺失",
          logic: "行程距离小于等于 0、为空值，或超过上限阈值"
        },
        non_positive_fare_or_total: {
          label: "基础车费或总金额非正",
          logic: "基础车费小于等于 0 或为空，或总金额为负值/空值"
        },
        unknown_or_missing_pickup_zone: {
          label: "上车区域缺失或未知",
          logic: "PULocationID 为空，或映射至 Unknown / N/A 未知行政区域"
        },
        invalid_trip_time_or_window: {
          label: "起止时间倒挂或越出窗口",
          logic: "下车时间早于或等于上车时间，或上车时间超出统计季度窗口"
        },
        duplicate_trip_record: {
          label: "月度批次主键重复",
          logic: "同月原始输入批次内检测到完全重复的行程主键 trip_key"
        }
      };

      function formatSnapshotTitle(snap) {
        const note = String(snap.note || "");
        if (note.indexOf("incremental_merge_") === 0) {
          const month = note.replace("incremental_merge_", "");
          return "增量写入 " + month + " 清洗行程（MERGE INTO 提交）";
        }
        if (note.indexOf("idempotent_backfill_") === 0) {
          const month = note.replace("idempotent_backfill_", "");
          return month + " 幂等重刷演练（覆盖重写，总行数保持不变）";
        }
        if (note.indexOf("corrupted") !== -1) {
          return "演练注入异常污染批次（+" + fmtInt(snap.added_records) + " 条测试误写记录）";
        }
        if (snap.operation === "rollback_to_snapshot") {
          return "执行 Iceberg Time Travel 回滚，秒级恢复至健康快照";
        }
        return note || snap.operation;
      }

      function fmtInt(n) {
        return Math.round(Number(n || 0)).toLocaleString("en-US");
      }

      function fmtCompact(n, prefix) {
        const val = Number(n || 0);
        const abs = Math.abs(val);
        const p = prefix || "";
        if (abs >= 1e9) return p + (val / 1e9).toFixed(2) + "B";
        if (abs >= 1e6) return p + (val / 1e6).toFixed(2) + "M";
        if (abs >= 1e3) return p + (val / 1e3).toFixed(1) + "K";
        return p + fmtInt(val);
      }

      function fmtPct(ratio, digits) {
        return (Number(ratio || 0) * 100).toFixed(digits === undefined ? 2 : digits) + "%";
      }

      function fmtUtcShort(isoStr) {
        if (!isoStr) return "—";
        return String(isoStr).replace("T", " ").replace(/\.\d+/, "").replace("+00:00", " UTC");
      }

      function escapeHtml(str) {
        return String(str)
          .replace(/&/g, "&amp;")
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;")
          .replace(/"/g, "&quot;");
      }

      const state = {
        activeTab: "overview",
        boroughMetric: "total_revenue",
        tuningGroup: null,
        qualityScale: "linear",
        echartsReady: false,
        charts: {}
      };

      /* ---------- Static DOM Rendering (Zero Hardcoded Business Numbers) ---------- */

      function renderHeaderAndSidebar() {
        const s = DATA.summary;
        const m = DATA.meta;
        const quarterLabel = s.months_loaded && s.months_loaded.length === 3
          ? s.months_loaded[0].slice(0, 4) + " Q1"
          : (s.months_loaded || []).join(" / ");

        document.getElementById("cluster-meta-pill").textContent =
          "NYC TLC " + quarterLabel + " · " + fmtCompact(s.raw_total_rows) + " Rows · " + m.engine_stack;

        const badges = [
          { label: "MERGE 幂等", ok: s.idempotent_merge_verified },
          { label: "Schema 演化", ok: s.schema_evolution_verified && DATA.iceberg_ops.schema_evolution.verified },
          { label: "Time Travel 回滚", ok: s.time_travel_rollback_verified && DATA.iceberg_ops.time_travel.verified }
        ];
        document.getElementById("topbar-badges").innerHTML = badges.map(function (b) {
          const icon = b.ok
            ? '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"></polyline></svg>'
            : '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"></line><line x1="6" y1="6" x2="18" y2="18"></line></svg>';
          return '<span class="verify-badge ' + (b.ok ? "pass" : "fail") + '">' + icon + escapeHtml(b.label) + "</span>";
        }).join("");

        document.getElementById("sidebar-footer").innerHTML =
          '<div class="sidebar-meta-row"><span><span class="status-dot"></span>静态快照模式</span><span class="sidebar-meta-val mono">' + escapeHtml(s.mode) + "</span></div>" +
          '<div class="sidebar-meta-row"><span>覆盖月份</span><span class="sidebar-meta-val mono">' + escapeHtml((s.months_loaded || []).join(", ")) + "</span></div>" +
          '<div class="sidebar-meta-row"><span>数据源产物</span><span class="sidebar-meta-val tabular-nums">' + fmtInt(m.source_files_count) + " 个实测文件</span></div>" +
          '<div class="sidebar-meta-row"><span>生成时间</span><span class="sidebar-meta-val mono" style="font-size:10.5px;">' + escapeHtml(fmtUtcShort(s.generated_at)) + "</span></div>";
      }

      function renderOverviewStatic() {
        const s = DATA.summary;
        const ov = DATA.overview;
        const kpis = [
          {
            label: "原始行程总量",
            value: fmtInt(s.raw_total_rows),
            sub: "官方 Parquet 月度汇总（" + (s.months_loaded || []).length + " 个月）",
            accent: COLORS.blue
          },
          {
            label: "有效入湖行程",
            value: fmtInt(s.silver_clean_rows),
            sub: "门禁有效通过率 " + fmtPct(s.clean_pass_rate, 2),
            accent: COLORS.green
          },
          {
            label: "坏数据隔离量",
            value: fmtInt(s.quarantine_rows),
            sub: "隔离占比 " + fmtPct(s.quarantine_rate, 2) + "（5 条互斥规则）",
            accent: COLORS.rose
          },
          {
            label: "有效总营收",
            value: fmtCompact(s.total_revenue_usd, "$"),
            sub: "精确 $" + Number(s.total_revenue_usd).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }),
            accent: COLORS.cyan
          },
          {
            label: "刷卡小费率",
            value: Number(s.avg_tip_pct_card).toFixed(2) + "%",
            sub: "均价 $" + Number(s.avg_fare_usd).toFixed(2) + " · 均距 " + Number(s.avg_trip_distance_miles).toFixed(2) + " mi",
            accent: COLORS.violet
          },
          {
            label: "曼哈顿占比",
            value: fmtPct(s.manhattan_share, 2),
            sub: "Top 1 " + s.top_pickup_zone + "（" + fmtPct(s.top_zone_share, 2) + "）",
            accent: COLORS.amber
          }
        ];

        document.getElementById("overview-kpis").innerHTML = kpis.map(function (k) {
          return (
            '<div class="kpi-card" style="--kpi-accent:' + k.accent + ';">' +
            '<div class="kpi-label">' + escapeHtml(k.label) + "</div>" +
            '<div class="kpi-value tabular-nums">' + escapeHtml(k.value) + "</div>" +
            '<div class="kpi-sub tabular-nums" title="' + escapeHtml(k.sub) + '">' + escapeHtml(k.sub) + "</div>" +
            "</div>"
          );
        }).join("");

        document.getElementById("hourly-subtitle").textContent =
          "全天峰值出现在 " + String(ov.hourly.peak_hour).padStart(2, "0") + ":00（" +
          fmtInt(ov.hourly.peak_hour_trips) + " 单），数据汇总自 " + fmtInt(DATA.meta.hourly_source_rows) + " 条区域小时明细";

        document.getElementById("pareto-subtitle").textContent =
          "全市共 " + fmtInt(DATA.meta.total_zones_count) + " 个活跃上车区域，前 20 个热点区域即集中 " +
          fmtPct(ov.top20_cumulative_share, 2) + " 的有效行程，构成关联与分组计算倾斜的主要来源";

        document.getElementById("pareto-tags").innerHTML =
          '<span class="tag tag-cyan tabular-nums">Top 20 累计占比 ' + fmtPct(ov.top20_cumulative_share, 2) + "</span>" +
          '<span class="tag tag-amber tabular-nums">Top 1 ' + escapeHtml(s.top_pickup_zone) + " " + fmtPct(s.top_zone_share, 2) + "</span>";
      }

      function buildTuningGroups() {
        const map = {};
        const order = [];
        DATA.tuning.benchmarks.forEach(function (row) {
          if (!map[row.experiment_group]) {
            map[row.experiment_group] = { group: row.experiment_group, baseline: null, optimized: null };
            order.push(row.experiment_group);
          }
          if (row.role === "baseline") {
            map[row.experiment_group].baseline = row;
          } else {
            map[row.experiment_group].optimized = row;
          }
        });
        return order.map(function (g) { return map[g]; });
      }

      function buildCompareCopy(groupObj) {
        const g = groupObj.group;
        const b = groupObj.baseline;
        const o = groupObj.optimized;
        const mShare = fmtPct(DATA.summary.manhattan_share, 2);
        const fileReducePct = b.files_scanned > 0
          ? (((b.files_scanned - o.files_scanned) / b.files_scanned) * 100).toFixed(1) + "%"
          : "0.0%";

        const bCols = (b.plan_signals && b.plan_signals.scanned_columns_count) || 0;
        const oCols = (o.plan_signals && o.plan_signals.scanned_columns_count) || 0;
        const dimRowsMatch = String(o.notes || "").match(/(\d+)-row/);
        const dimRowsLabel = dimRowsMatch ? dimRowsMatch[1] + " 行" : "小规模";
        const targetMonth = DATA.summary.backfill_month || "目标单月";

        if (g === "skew_dim_join") {
          return {
            baselineTitle: "优化前：SortMergeJoin 全量重分布",
            baselineTag: "瓶颈：事实表与小维表均触发 Shuffle 与排序",
            baselineSteps: [
              "对 " + fmtCompact(b.rows_processed) + " 行清洗事实表按上车区域 ID 执行全量哈希 Shuffle 与排序",
              "对 " + dimRowsLabel + "出租车区域维表同步执行 Shuffle 与排序",
              "两侧分区归并关联后再完成各行政区与区域汇总"
            ],
            baselineTakeaway: "区域维表仅 " + dimRowsLabel + "，关闭广播后导致大规模事实表承受不必要的网络洗牌与排序开销。",
            optTitle: "优化后：BroadcastHashJoin 维表广播",
            optTag: "优化：消除事实表侧 Shuffle 与排序",
            optSteps: [
              "将 " + dimRowsLabel + "区域维表直接广播至各执行线程内存构建哈希表",
              "事实表原地顺序扫描并直接查表关联，彻底省去大表 Shuffle",
              "配合 AQE 合并汇总阶段分区，减少尾部任务调度成本"
            ],
            optTakeaway: "查询耗时由 " + b.elapsed_sec.toFixed(2) + "s 降至 " + o.elapsed_sec.toFixed(2) + "s，实现 " + o.speedup_vs_baseline.toFixed(2) + "x 加速。"
          };
        }
        if (g === "skew_salted_join") {
          return {
            baselineTitle: "优化前：未加盐普通倾斜关联",
            baselineTag: "瓶颈：单分区承担 " + mShare + " 热点负载",
            baselineSteps: [
              "按行政区键对 " + fmtCompact(b.rows_processed) + " 行订单与票价区间表执行哈希分区",
              "曼哈顿订单占比达 " + mShare + "，集中涌入单一计算分区形成长尾任务",
              "其余行政区分区提前结束，整体作业等待单个热点任务完成"
            ],
            baselineTakeaway: "行政区分布极度不均，单键哈希分区导致并行计算资源无法充分分摊热点负载。",
            optTitle: "优化后：8 桶加盐并行关联",
            optTag: "优化：热点键拆分为 8 份并行计算",
            optSteps: [
              "为事实表关联键动态附加 0 至 7 哈希盐值，将曼哈顿热点均匀打散为 8 个子桶",
              "将票价区间参考表按 0 至 7 盐值展开复制，保持等价关联语义",
              "多核并行完成加盐子桶归并关联后，再按行政区与票价档位二次聚合"
            ],
            optTakeaway: "耗时由 " + b.elapsed_sec.toFixed(2) + "s 降至 " + o.elapsed_sec.toFixed(2) + "s（" + o.speedup_vs_baseline.toFixed(2) + "x），有效缓解单分区长尾，在多节点集群下收益更为明显。"
          };
        }
        if (g === "partition_column_pruning") {
          const bColDesc = bCols > 0 ? fmtInt(bCols) + " 个业务宽列" : "全量业务宽列";
          const oColDesc = oCols > 0 ? fmtInt(oCols) + " 个必需列" : "聚合必需列";
          return {
            baselineTitle: "优化前：函数过滤与宽列全扫描",
            baselineTag: "瓶颈：分区下推失效，扫描全部 " + fmtInt(b.files_scanned) + " 个文件",
            baselineSteps: [
              "在时间列上包裹 date_format() 函数过滤 " + targetMonth + " 数据",
              "表达式无法下推至 Iceberg 隐藏月份分区元数据，被迫扫描全部 " + fmtInt(b.files_scanned) + " 个文件",
              "读取 " + bColDesc + "，涵盖本次统计无需参与计算的冗余字段"
            ],
            baselineTakeaway: "共扫描 " + fmtCompact(b.rows_processed) + " 行，非范围谓词导致分区跳过与列存裁剪均未发挥作用。",
            optTitle: "优化后：时间范围下推与列裁剪",
            optTag: "优化：文件扫描减少 " + fileReducePct + "，仅读取 " + oColDesc,
            optSteps: [
              "改写为标准时间闭开区间谓词，直接命中 Iceberg " + targetMonth + " 隐藏分区",
              "元数据裁剪跳过无关月份，扫描文件由 " + fmtInt(b.files_scanned) + " 个降至 " + fmtInt(o.files_scanned) + " 个",
              "依托 Parquet 列式存储仅投射 " + oColDesc + "，降低磁盘解码量"
            ],
            optTakeaway: "处理行数由 " + fmtCompact(b.rows_processed) + " 降至 " + fmtCompact(o.rows_processed) + "，耗时由 " + b.elapsed_sec.toFixed(2) + "s 压降至 " + o.elapsed_sec.toFixed(2) + "s（" + o.speedup_vs_baseline.toFixed(2) + "x）。"
          };
        }
        return {
          baselineTitle: "优化前：" + fmtInt(b.files_scanned) + " 个碎片小文件扫描",
          baselineTag: "瓶颈：高频写入导致小文件元数据与 I/O 开销过高",
          baselineSteps: [
            "目标分区因小批次写入累积产生 " + fmtInt(b.files_scanned) + " 个碎片 Parquet 小文件",
            "查询需逐一读取清单元数据、打开文件句柄并解析 Footer 统计信息",
            "大量时间消耗在任务调度与分散随机读取，而非有效聚合计算"
          ],
          baselineTakeaway: "面对相同 " + fmtCompact(b.rows_processed) + " 行数据，文件碎片化显著放大端到端查询延迟。",
          optTitle: "优化后：Iceberg Compaction 合并为 " + fmtInt(o.files_scanned) + " 个文件",
          optTag: "优化：数据文件数压降 " + fileReducePct,
          optSteps: [
            "调用 Iceberg 原生 rewrite_data_files（binpack 策略）重整底层布局",
            "将 " + fmtInt(b.files_scanned) + " 个小文件合并为 " + fmtInt(o.files_scanned) + " 个规整大文件并原子切换快照",
            "在不改动业务查询 SQL 的前提下，大幅缩减文件打开与元数据解析耗时"
          ],
          optTakeaway: "耗时由 " + b.elapsed_sec.toFixed(2) + "s 降至 " + o.elapsed_sec.toFixed(2) + "s，仅靠存储布局治理即获得 " + o.speedup_vs_baseline.toFixed(2) + "x 加速。"
        };
      }

      function renderTuningCompare(groupKey) {
        const groups = buildTuningGroups();
        const found = groups.find(function (g) { return g.group === groupKey; }) || groups[0];
        if (!found || !found.baseline || !found.optimized) return;
        state.tuningGroup = found.group;

        document.querySelectorAll("#tuning-group-tabs .seg-btn").forEach(function (btn) {
          btn.classList.toggle("active", btn.getAttribute("data-group") === found.group);
        });

        const b = found.baseline;
        const o = found.optimized;
        const fileDelta = o.files_scanned - b.files_scanned;
        const rowDelta = o.rows_processed - b.rows_processed;

        const stripHtml = [
          {
            label: "查询耗时变化",
            val: b.elapsed_sec.toFixed(2) + "s → " + o.elapsed_sec.toFixed(2) + "s",
            sub: "加速比 " + o.speedup_vs_baseline.toFixed(2) + "x（降幅 " + (((b.elapsed_sec - o.elapsed_sec) / b.elapsed_sec) * 100).toFixed(1) + "%）",
            accent: COLORS.cyan
          },
          {
            label: "扫描文件数变化",
            val: fmtInt(b.files_scanned) + " → " + fmtInt(o.files_scanned) + " 个",
            sub: fileDelta === 0 ? "扫描文件数保持不变（计算引擎层提速）" : "减少 " + fmtInt(Math.abs(fileDelta)) + " 个文件（-" + ((Math.abs(fileDelta) / b.files_scanned) * 100).toFixed(1) + "%）",
            accent: fileDelta < 0 ? COLORS.green : COLORS.blue
          },
          {
            label: "处理行数变化",
            val: fmtCompact(b.rows_processed) + " → " + fmtCompact(o.rows_processed),
            sub: rowDelta === 0 ? "同数据规模等量验证（" + fmtInt(o.rows_processed) + " 行）" : "裁剪跳过 " + fmtInt(Math.abs(rowDelta)) + " 行（-" + ((Math.abs(rowDelta) / b.rows_processed) * 100).toFixed(1) + "%）",
            accent: rowDelta < 0 ? COLORS.green : COLORS.violet
          }
        ].map(function (item) {
          return (
            '<div class="kpi-card" style="--kpi-accent:' + item.accent + ';">' +
            '<div class="kpi-label">' + escapeHtml(item.label) + "</div>" +
            '<div class="kpi-value tabular-nums" style="font-size:19px;">' + escapeHtml(item.val) + "</div>" +
            '<div class="kpi-sub tabular-nums">' + escapeHtml(item.sub) + "</div>" +
            "</div>"
          );
        }).join("");
        document.getElementById("tuning-delta-strip").innerHTML = stripHtml;

        const copy = buildCompareCopy(found);
        document.getElementById("tuning-compare-cards").innerHTML =
          '<div class="compare-card baseline">' +
            '<div class="compare-head">' +
              '<div class="compare-title">' + escapeHtml(copy.baselineTitle) + "</div>" +
              '<div class="compare-elapsed mono" style="color:' + COLORS.amber + ';">' + b.elapsed_sec.toFixed(2) + "s</div>" +
            "</div>" +
            '<div><span class="tag tag-amber">' + escapeHtml(copy.baselineTag) + "</span></div>" +
            '<ol class="step-list">' +
              copy.baselineSteps.map(function (st, idx) {
                return '<li class="step-item"><span class="step-num">' + (idx + 1) + "</span><span>" + escapeHtml(st) + "</span></li>";
              }).join("") +
            "</ol>" +
            '<div class="compare-takeaway">基线观察：' + escapeHtml(copy.baselineTakeaway) + "</div>" +
          "</div>" +
          '<div class="compare-card optimized">' +
            '<div class="compare-head">' +
              '<div class="compare-title">' + escapeHtml(copy.optTitle) + "</div>" +
              '<div class="compare-elapsed mono" style="color:' + COLORS.green + ';">' + o.elapsed_sec.toFixed(2) + "s · " + o.speedup_vs_baseline.toFixed(2) + "x</div>" +
            "</div>" +
            '<div><span class="tag tag-green">' + escapeHtml(copy.optTag) + "</span></div>" +
            '<ol class="step-list">' +
              copy.optSteps.map(function (st, idx) {
                return '<li class="step-item"><span class="step-num">' + (idx + 1) + "</span><span>" + escapeHtml(st) + "</span></li>";
              }).join("") +
            "</ol>" +
            '<div class="compare-takeaway">优化成效：' + escapeHtml(copy.optTakeaway) + "</div>" +
          "</div>";
      }

      function renderTuningStatic() {
        const rows = DATA.tuning.benchmarks;
        const groups = buildTuningGroups();
        const maxSpeedupRow = rows.reduce(function (best, cur) {
          return cur.speedup_vs_baseline > best.speedup_vs_baseline ? cur : best;
        }, rows[0]);
        const minElapsedRow = rows.reduce(function (best, cur) {
          return cur.elapsed_sec < best.elapsed_sec ? cur : best;
        }, rows[0]);
        const minFilesRow = rows.reduce(function (best, cur) {
          return cur.files_scanned < best.files_scanned ? cur : best;
        }, rows[0]);

        const kpis = [
          {
            label: "最高实测加速比",
            value: maxSpeedupRow.speedup_vs_baseline.toFixed(2) + "x",
            sub: GROUP_LABELS[maxSpeedupRow.experiment_group] || maxSpeedupRow.experiment_group,
            accent: COLORS.cyan
          },
          {
            label: "基准对照实验组",
            value: fmtInt(groups.length) + " 组",
            sub: "涵盖 " + fmtInt(rows.length) + " 项实测变体与物理计划核验",
            accent: COLORS.blue
          },
          {
            label: "最低查询响应耗时",
            value: minElapsedRow.elapsed_sec.toFixed(2) + "s",
            sub: GROUP_LABELS[minElapsedRow.experiment_group] || minElapsedRow.experiment_group,
            accent: COLORS.green
          },
          {
            label: "最少扫描文件数",
            value: fmtInt(minFilesRow.files_scanned) + " 个",
            sub: "Compaction 合并后（" + fmtCompact(minFilesRow.rows_processed) + " 行）",
            accent: COLORS.amber
          }
        ];

        document.getElementById("tuning-kpis").innerHTML = kpis.map(function (k) {
          return (
            '<div class="kpi-card" style="--kpi-accent:' + k.accent + ';">' +
            '<div class="kpi-label">' + escapeHtml(k.label) + "</div>" +
            '<div class="kpi-value tabular-nums">' + escapeHtml(k.value) + "</div>" +
            '<div class="kpi-sub tabular-nums">' + escapeHtml(k.sub) + "</div>" +
            "</div>"
          );
        }).join("");

        document.getElementById("tuning-group-tabs").innerHTML = groups.map(function (g, idx) {
          const label = GROUP_LABELS[g.group] || g.group;
          return '<button class="seg-btn' + (idx === 0 ? " active" : "") + '" data-group="' + escapeHtml(g.group) + '" type="button">' + escapeHtml(label) + "</button>";
        }).join("");

        document.getElementById("tuning-group-tabs").addEventListener("click", function (ev) {
          const btn = ev.target.closest(".seg-btn");
          if (!btn) return;
          renderTuningCompare(btn.getAttribute("data-group"));
        });

        renderTuningCompare(groups[0].group);

        const thead =
          "<thead><tr>" +
          "<th>实验组</th>" +
          "<th>角色</th>" +
          "<th>变体标识</th>" +
          '<th class="num-right">查询耗时 (s)</th>' +
          '<th class="num-right">处理行数</th>' +
          '<th class="num-right">扫描文件数</th>' +
          '<th class="num-right">加速比</th>' +
          "<th>实测说明</th>" +
          "</tr></thead>";

        const tbody = "<tbody>" + rows.map(function (r) {
          const isOpt = r.role === "optimized";
          const roleTag = isOpt
            ? '<span class="tag tag-green">优化</span>'
            : '<span class="tag tag-slate">基线</span>';
          const speedupHtml = isOpt
            ? '<strong class="mono" style="color:' + COLORS.cyan + ';">' + r.speedup_vs_baseline.toFixed(2) + "x</strong>"
            : '<span class="mono" style="color:' + COLORS.slateLight + ';">' + r.speedup_vs_baseline.toFixed(2) + "x</span>";
          return (
            "<tr>" +
            "<td>" + escapeHtml(GROUP_LABELS[r.experiment_group] || r.experiment_group) + "</td>" +
            "<td>" + roleTag + "</td>" +
            '<td class="mono" style="color:#CBD5E1;font-size:12px;">' + escapeHtml(r.variant) + "</td>" +
            '<td class="num-right mono">' + r.elapsed_sec.toFixed(4) + "</td>" +
            '<td class="num-right tabular-nums">' + fmtInt(r.rows_processed) + "</td>" +
            '<td class="num-right tabular-nums">' + fmtInt(r.files_scanned) + "</td>" +
            '<td class="num-right">' + speedupHtml + "</td>" +
            '<td style="color:var(--text-secondary);max-width:340px;">' + escapeHtml(r.notes) + "</td>" +
            "</tr>"
          );
        }).join("") + "</tbody>";

        document.getElementById("tuning-summary-table").innerHTML = thead + tbody;
      }

      function renderIcebergStatic() {
        const ops = DATA.iceberg_ops;
        const c = ops.compaction;
        const sc = ops.schema_evolution;
        const tt = ops.time_travel;
        const s = DATA.summary;

        document.getElementById("compaction-banner").innerHTML =
          '<div class="banner-item">' +
            '<div class="banner-label">数据文件数（Compaction 前 → 后）</div>' +
            '<div class="banner-value tabular-nums">' + fmtInt(c.files_before) + " → " + fmtInt(c.files_after) +
              ' <span class="tag tag-green">-' + (c.file_reduction_pct * 100).toFixed(1) + "%</span></div>" +
            '<div class="banner-sub">减少 ' + fmtInt(c.files_before - c.files_after) + " 个碎片 Parquet 小文件</div>" +
          "</div>" +
          '<div class="banner-item">' +
            '<div class="banner-label">查询响应耗时（合并前 → 后）</div>' +
            '<div class="banner-value tabular-nums">' + c.query_sec_before.toFixed(2) + "s → " + c.query_sec_after.toFixed(2) + "s" +
              ' <span class="tag tag-cyan">-' + (c.latency_reduction_pct * 100).toFixed(1) + "%</span></div>" +
            '<div class="banner-sub">精确 ' + c.query_sec_before.toFixed(4) + "s → " + c.query_sec_after.toFixed(4) + "s</div>" +
          "</div>" +
          '<div class="banner-item">' +
            '<div class="banner-label">文件合并查询加速比</div>' +
            '<div class="banner-value tabular-nums" style="color:' + COLORS.cyan + ';">' + c.speedup.toFixed(2) + "x</div>" +
            '<div class="banner-sub">同一查询语句无侵入提速</div>' +
          "</div>" +
          '<div class="banner-item">' +
            '<div class="banner-label">回滚与演进原子验收</div>' +
            '<div class="banner-value tabular-nums">' + fmtInt(ops.snapshots.length) + ' 条快照 <span class="tag tag-green">全部核验</span></div>' +
            '<div class="banner-sub">表结构 ' + fmtInt(sc.before_count) + " → " + fmtInt(sc.after_count) + " 列 · 回刷差额 " + fmtInt(s.backfill_row_delta) + "</div>" +
          "</div>";

        const tailCols = sc.after_columns.slice(-7);
        document.getElementById("schema-evolution-card").innerHTML =
          '<div class="card-header" style="margin-bottom:8px;">' +
            '<div><div class="card-title">Schema 在线演化验证</div><div class="card-subtitle">无需重写历史数据文件，元数据原地扩展新列</div></div>' +
            '<span class="tag ' + (sc.verified ? "tag-green" : "tag-rose") + '">' + (sc.verified ? "已验证通过" : "未通过") + "</span>" +
          "</div>" +
          '<div class="audit-kv-grid">' +
            '<div class="kv-box"><div class="kv-label">新增字段名称</div><div class="kv-val mono" style="color:' + COLORS.green + ';">' + escapeHtml(sc.added_column) + "</div></div>" +
            '<div class="kv-box"><div class="kv-label">表列数变化</div><div class="kv-val tabular-nums">' + fmtInt(sc.before_count) + " → " + fmtInt(sc.after_count) + " 列</div></div>" +
          "</div>" +
          '<div style="font-size:11.5px;color:var(--text-muted);margin-top:10px;">表尾字段切片（共 ' + fmtInt(sc.after_count) + " 列，绿色为新增列）：</div>" +
          '<div class="col-chips">' +
            '<span class="col-chip mono">... 前 ' + fmtInt(sc.after_count - tailCols.length) + " 列</span>" +
            tailCols.map(function (col) {
              const isAdded = col === sc.added_column;
              return '<span class="col-chip mono' + (isAdded ? " added" : "") + '">' + (isAdded ? "+ " : "") + escapeHtml(col) + "</span>";
            }).join("") +
          "</div>";

        document.getElementById("idempotent-backfill-card").innerHTML =
          '<div class="card-header" style="margin-bottom:8px;">' +
            '<div><div class="card-title">幂等回刷与 Time Travel 核验</div><div class="card-subtitle">重复执行 MERGE 回刷零重复，误写后可精确回退</div></div>' +
            '<span class="tag ' + (s.idempotent_merge_verified && tt.verified ? "tag-green" : "tag-rose") + '">' + (s.idempotent_merge_verified && tt.verified ? "双项通过" : "待检查") + "</span>" +
          "</div>" +
          '<div class="audit-kv-grid">' +
            '<div class="kv-box"><div class="kv-label">幂等回刷月份 / 行数差</div><div class="kv-val mono">' + escapeHtml(s.backfill_month) + ' · <span style="color:' + COLORS.green + ';">delta = ' + fmtInt(s.backfill_row_delta) + "</span></div></div>" +
            '<div class="kv-box"><div class="kv-label">回滚前后行数核对</div><div class="kv-val tabular-nums">' + fmtInt(tt.corrupted_row_count) + " → " + fmtInt(tt.rolled_back_row_count) + "</div></div>" +
            '<div class="kv-box"><div class="kv-label">污染快照 ID（已回滚）</div><div class="kv-val mono" style="font-size:12px;color:' + COLORS.rose + ';">' + escapeHtml(tt.corrupted_snapshot_id) + "</div></div>" +
            '<div class="kv-box"><div class="kv-label">恢复目标健康快照 ID</div><div class="kv-val mono" style="font-size:12px;color:' + COLORS.green + ';">' + escapeHtml(tt.good_snapshot_id) + "</div></div>" +
          "</div>";

        const healthyCount = tt.rolled_back_row_count;
        const corruptedCount = tt.corrupted_row_count;
        document.getElementById("timeline-subtitle").textContent =
          "完整记录 " + fmtInt(ops.snapshots.length) + " 次 Iceberg 快照提交；其中演练误写使表记录由 " +
          fmtInt(healthyCount) + " 增至 " + fmtInt(corruptedCount) + "（+" + fmtInt(corruptedCount - healthyCount) +
          "），随后通过 rollback_to_snapshot 秒级回滚至 " + fmtInt(healthyCount);

        document.getElementById("snapshot-timeline").innerHTML = ops.snapshots.map(function (snap, idx) {
          const isCorrupted = snap.snapshot_id === tt.corrupted_snapshot_id || snap.note.indexOf("corrupted") !== -1;
          const isRollback = snap.operation === "rollback_to_snapshot";
          const isOverwrite = snap.operation === "overwrite";
          const cls = isCorrupted ? "tl-corrupted" : (isRollback ? "tl-rollback" : (isOverwrite ? "tl-overwrite" : ""));

          let opBadgeClass = "tag-cyan";
          if (isCorrupted) opBadgeClass = "tag-rose";
          else if (isRollback) opBadgeClass = "tag-green";
          else if (isOverwrite) opBadgeClass = "tag-blue";

          let alertBadge = "";
          if (isCorrupted) {
            alertBadge = '<span class="tag tag-rose">异常误写批次：+' + fmtInt(snap.added_records) + " 行</span>";
          } else if (isRollback) {
            alertBadge = '<span class="tag tag-green">秒级回滚恢复：' + fmtInt(corruptedCount) + " → " + fmtInt(snap.total_records) + "</span>";
          } else if (isOverwrite) {
            alertBadge = '<span class="tag tag-blue">幂等覆盖：总行数保持不变</span>';
          }

          const cnTitle = formatSnapshotTitle(snap);
          const addedText = snap.added_records > 0 ? "+" + fmtInt(snap.added_records) : fmtInt(snap.added_records);

          return (
            '<div class="tl-item ' + cls + '">' +
              '<div class="tl-top">' +
                '<div class="tl-title-group">' +
                  '<span class="tag tag-slate mono">#' + (idx + 1) + "</span>" +
                  '<span class="tag ' + opBadgeClass + ' mono">' + escapeHtml(snap.operation) + "</span>" +
                  '<span class="tl-step-title">' + escapeHtml(cnTitle) + "</span>" +
                  alertBadge +
                "</div>" +
                '<span class="mono" style="font-size:11.5px;color:var(--text-muted);">' + escapeHtml(fmtUtcShort(snap.committed_at)) + "</span>" +
              "</div>" +
              '<div class="tl-meta">' +
                '<div class="mono" style="color:var(--text-muted);">Snapshot ID: <span style="color:var(--text-secondary);">' + escapeHtml(snap.snapshot_id) + "</span></div>" +
                '<div class="tl-metrics tabular-nums">' +
                  '<span>本批次变更：<strong style="color:' + (isCorrupted ? COLORS.rose : (isRollback ? COLORS.green : COLORS.text)) + ';">' + addedText + "</strong></span>" +
                  '<span>表累计行数：<strong style="color:' + (isCorrupted ? COLORS.rose : (isRollback ? COLORS.green : COLORS.cyan)) + ';">' + fmtInt(snap.total_records) + "</strong></span>" +
                "</div>" +
              "</div>" +
            "</div>"
          );
        }).join("");
      }

      function renderQualityStatic() {
        const q = DATA.quality;
        const passRate = q.raw_total_rows > 0 ? q.silver_clean_rows / q.raw_total_rows : 0;
        const qRate = q.raw_total_rows > 0 ? q.quarantine_rows / q.raw_total_rows : 0;
        const zeroDelta = q.reconciliation_delta === 0;

        document.getElementById("reconcile-strip").innerHTML =
          '<div class="reconcile-eq">' +
            '<div class="eq-box"><span>有效入湖（Silver）</span><strong class="tabular-nums" style="color:' + COLORS.green + ';">' + fmtInt(q.silver_clean_rows) + " (" + fmtPct(passRate, 2) + ")</strong></div>" +
            '<span class="eq-op">+</span>' +
            '<div class="eq-box"><span>异常隔离（Quarantine）</span><strong class="tabular-nums" style="color:' + COLORS.rose + ';">' + fmtInt(q.quarantine_rows) + " (" + fmtPct(qRate, 2) + ")</strong></div>" +
            '<span class="eq-op">=</span>' +
            '<div class="eq-box"><span>原始输入总量（Bronze）</span><strong class="tabular-nums" style="color:' + COLORS.cyan + ';">' + fmtInt(q.raw_total_rows) + "</strong></div>" +
          "</div>" +
          '<div style="display:flex;align-items:center;gap:10px;">' +
            '<span class="tag ' + (zeroDelta ? "tag-green" : "tag-rose") + ' tabular-nums">' +
              (zeroDelta ? "零差额对账通过 · 差额 0 行" : "对账存在差额：" + fmtInt(q.reconciliation_delta) + " 行") +
            "</span>" +
          "</div>";

        document.getElementById("reconcile-badge").textContent =
          zeroDelta ? "对账差额 0 行" : "差额 " + fmtInt(q.reconciliation_delta);

        const thead =
          "<thead><tr>" +
          "<th>序号</th>" +
          "<th>规则标识</th>" +
          "<th>规则名称</th>" +
          "<th>判定逻辑说明</th>" +
          '<th class="num-right">拦截行数</th>' +
          '<th class="num-right">占原始总量比例</th>' +
          '<th class="num-right">占隔离总量比例</th>' +
          "</tr></thead>";

        const tbody = "<tbody>" + q.rules.map(function (r, idx) {
          const meta = RULE_CN_META[r.rule_name] || { label: r.rule_name, logic: r.description };
          return (
            "<tr>" +
            '<td class="mono" style="color:var(--text-muted);">R' + (idx + 1) + "</td>" +
            '<td class="mono" style="color:#CBD5E1;font-size:12px;">' + escapeHtml(r.rule_name) + "</td>" +
            "<td><strong>" + escapeHtml(meta.label) + "</strong></td>" +
            '<td style="color:var(--text-secondary);">' + escapeHtml(meta.logic) + "</td>" +
            '<td class="num-right mono" style="color:' + COLORS.rose + ';font-weight:600;">' + fmtInt(r.rejected_rows) + "</td>" +
            '<td class="num-right mono">' + fmtPct(r.exact_raw_share, 4) + "</td>" +
            '<td class="num-right mono" style="color:var(--text-secondary);">' + fmtPct(r.share_of_quarantine, 2) + "</td>" +
            "</tr>"
          );
        }).join("") + "</tbody>";

        document.getElementById("quality-rules-table").innerHTML = thead + tbody;
      }

      /* ---------- ECharts Rendering & Lifecycle ---------- */

      function getChart(id) {
        const el = document.getElementById(id);
        if (!el || !window.echarts) return null;
        if (!state.charts[id]) {
          state.charts[id] = window.echarts.init(el, null, { renderer: "canvas" });
        }
        return state.charts[id];
      }

      function baseTooltip() {
        return {
          backgroundColor: COLORS.tooltipBg,
          borderColor: COLORS.tooltipBorder,
          borderWidth: 1,
          textStyle: { color: COLORS.text, fontSize: 12 },
          extraCssText: "box-shadow: 0 10px 30px rgba(0,0,0,0.55); border-radius: 8px;"
        };
      }

      function renderOverviewCharts() {
        if (!state.echartsReady) return;
        const ov = DATA.overview;

        // 1. 24h Hourly Demand Multi-Series Line/Area
        const hourlyChart = getChart("chart-hourly");
        if (hourlyChart) {
          const hoursLabels = ov.hourly.hours.map(function (h) {
            return String(h).padStart(2, "0") + ":00";
          });
          const series = ov.borough_order.map(function (borough) {
            const color = BOROUGH_COLORS[borough] || COLORS.cyan;
            const isTop = borough === "Manhattan";
            return {
              name: borough,
              type: "line",
              smooth: 0.28,
              showSymbol: false,
              symbolSize: 6,
              lineStyle: { width: isTop ? 2.6 : 1.8, color: color },
              itemStyle: { color: color },
              areaStyle: isTop
                ? {
                    color: new window.echarts.graphic.LinearGradient(0, 0, 0, 1, [
                      { offset: 0, color: "rgba(6, 182, 212, 0.30)" },
                      { offset: 1, color: "rgba(6, 182, 212, 0.01)" }
                    ])
                  }
                : { opacity: 0.06 },
              data: ov.hourly.by_borough[borough] || []
            };
          });

          hourlyChart.setOption({
            tooltip: Object.assign(baseTooltip(), {
              trigger: "axis",
              axisPointer: { type: "cross", lineStyle: { color: "#475569" } }
            }),
            legend: {
              top: 0,
              right: 0,
              textStyle: { color: COLORS.slateLight, fontSize: 11.5 },
              itemWidth: 12,
              itemHeight: 8
            },
            grid: { left: 56, right: 18, top: 38, bottom: 28 },
            xAxis: {
              type: "category",
              boundaryGap: false,
              data: hoursLabels,
              axisLine: { lineStyle: { color: COLORS.grid } },
              axisLabel: { color: COLORS.slateLight, fontSize: 11, interval: 2 }
            },
            yAxis: {
              type: "value",
              axisLabel: {
                color: COLORS.slateLight,
                fontSize: 11,
                formatter: function (v) { return fmtCompact(v); }
              },
              splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
            },
            series: series
          }, true);
        }

        // 2. Borough Monthly Grouped Bar
        renderBoroughMonthlyChart();

        // 3. Top 20 Pareto Combo Chart
        const paretoChart = getChart("chart-pareto");
        if (paretoChart) {
          const zones = ov.top20_zones;
          const labels = zones.map(function (z) { return z.zone_name; });
          const barData = zones.map(function (z) {
            return {
              value: z.trips,
              borough: z.borough,
              tripShare: z.trip_share,
              cumShare: z.cumulative_share,
              avgFare: z.avg_fare,
              itemStyle: {
                color: z.borough === "Queens" ? COLORS.amber : COLORS.cyan,
                borderRadius: [4, 4, 0, 0]
              }
            };
          });
          const cumData = zones.map(function (z) {
            return Number((z.cumulative_share * 100).toFixed(2));
          });

          paretoChart.setOption({
            tooltip: Object.assign(baseTooltip(), {
              trigger: "axis",
              axisPointer: { type: "shadow" },
              formatter: function (params) {
                const barItem = params[0];
                const d = barItem.data;
                return (
                  '<div style="font-weight:600;margin-bottom:4px;">' + escapeHtml(barItem.name) + " (" + escapeHtml(d.borough) + ")</div>" +
                  '<div class="tabular-nums">有效行程：<strong>' + fmtInt(d.value) + "</strong></div>" +
                  '<div class="tabular-nums">单区占比：<strong>' + fmtPct(d.tripShare, 2) + "</strong></div>" +
                  '<div class="tabular-nums">累计占比：<strong>' + fmtPct(d.cumShare, 2) + "</strong></div>" +
                  '<div class="tabular-nums">平均车费：<strong>$' + Number(d.avgFare).toFixed(2) + "</strong></div>"
                );
              }
            }),
            legend: {
              top: 0,
              left: "center",
              textStyle: { color: COLORS.slateLight, fontSize: 11.5 },
              data: ["单区行程数", "累计占比 (%)"]
            },
            grid: { left: 60, right: 56, top: 52, bottom: 96 },
            xAxis: {
              type: "category",
              data: labels,
              axisLine: { lineStyle: { color: COLORS.grid } },
              axisLabel: {
                color: COLORS.slateLight,
                fontSize: 11,
                rotate: 35,
                interval: 0,
                formatter: function (val) { return val.length > 22 ? val.slice(0, 21) + "…" : val; }
              }
            },
            yAxis: [
              {
                type: "value",
                name: "行程数",
                nameTextStyle: { color: COLORS.slateLight, fontSize: 11 },
                axisLabel: {
                  color: COLORS.slateLight,
                  fontSize: 11,
                  formatter: function (v) { return fmtCompact(v); }
                },
                splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
              },
              {
                type: "value",
                name: "累计占比",
                min: 0,
                max: 100,
                nameTextStyle: { color: COLORS.slateLight, fontSize: 11 },
                axisLabel: { color: COLORS.slateLight, fontSize: 11, formatter: "{value}%" },
                splitLine: { show: false }
              }
            ],
            series: [
              {
                name: "单区行程数",
                type: "bar",
                barMaxWidth: 28,
                data: barData
              },
              {
                name: "累计占比 (%)",
                type: "line",
                yAxisIndex: 1,
                smooth: 0.25,
                symbol: "circle",
                symbolSize: 6,
                lineStyle: { width: 2.4, color: COLORS.rose },
                itemStyle: { color: COLORS.rose },
                data: cumData
              }
            ]
          }, true);
        }
      }

      function renderBoroughMonthlyChart() {
        if (!state.echartsReady) return;
        const chart = getChart("chart-borough");
        if (!chart) return;
        const ov = DATA.overview;
        const metric = state.boroughMetric;
        const isRev = metric === "total_revenue";

        document.getElementById("borough-chart-title").textContent =
          isRev ? "各行政区月度营收对比" : "各行政区月度行程对比";

        // Display top 4 active boroughs clearly while keeping full tooltip precision
        const primaryBoroughs = ov.borough_order.slice(0, 4);
        const series = primaryBoroughs.map(function (borough) {
          const color = BOROUGH_COLORS[borough] || COLORS.blue;
          const values = ov.months.map(function (m) {
            const match = ov.borough_monthly.find(function (r) {
              return r.pickup_month === m && r.borough === borough;
            });
            return match ? match[metric] : 0;
          });
          return {
            name: borough,
            type: "bar",
            barMaxWidth: 24,
            itemStyle: { color: color, borderRadius: [4, 4, 0, 0] },
            data: values
          };
        });

        chart.setOption({
          tooltip: Object.assign(baseTooltip(), {
            trigger: "axis",
            axisPointer: { type: "shadow" },
            valueFormatter: function (val) {
              return isRev ? "$" + Number(val).toLocaleString("en-US", { maximumFractionDigits: 0 }) : fmtInt(val);
            }
          }),
          legend: {
            top: 0,
            right: 0,
            textStyle: { color: COLORS.slateLight, fontSize: 11.5 },
            itemWidth: 10,
            itemHeight: 10
          },
          grid: { left: 60, right: 16, top: 38, bottom: 28 },
          xAxis: {
            type: "category",
            data: ov.months,
            axisLine: { lineStyle: { color: COLORS.grid } },
            axisLabel: { color: COLORS.slateLight, fontSize: 11.5 }
          },
          yAxis: {
            type: "value",
            axisLabel: {
              color: COLORS.slateLight,
              fontSize: 11,
              formatter: function (v) { return fmtCompact(v, isRev ? "$" : ""); }
            },
            splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
          },
          series: series
        }, true);
      }

      function renderTuningCharts() {
        if (!state.echartsReady) return;
        const groups = buildTuningGroups();
        const labels = groups.map(function (g) { return GROUP_LABELS[g.group] || g.group; });

        // 1. Elapsed Time Comparison
        const elapsedChart = getChart("chart-bench-elapsed");
        if (elapsedChart) {
          elapsedChart.setOption({
            tooltip: Object.assign(baseTooltip(), {
              trigger: "axis",
              axisPointer: { type: "shadow" },
              valueFormatter: function (v) { return Number(v).toFixed(3) + "s"; }
            }),
            legend: {
              top: 0,
              right: 0,
              textStyle: { color: COLORS.slateLight, fontSize: 12 }
            },
            grid: { left: 48, right: 18, top: 38, bottom: 32 },
            xAxis: {
              type: "category",
              data: labels,
              axisLine: { lineStyle: { color: COLORS.grid } },
              axisLabel: { color: COLORS.slateLight, fontSize: 11.5 }
            },
            yAxis: {
              type: "value",
              name: "秒 (s)",
              nameTextStyle: { color: COLORS.slateLight, fontSize: 11 },
              axisLabel: { color: COLORS.slateLight, fontSize: 11 },
              splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
            },
            series: [
              {
                name: "基线耗时",
                type: "bar",
                barMaxWidth: 28,
                itemStyle: { color: "#475569", borderRadius: [4, 4, 0, 0] },
                label: { show: true, position: "top", color: COLORS.slateLight, fontSize: 11, formatter: function (p) { return Number(p.value).toFixed(2) + "s"; } },
                data: groups.map(function (g) { return g.baseline ? g.baseline.elapsed_sec : 0; })
              },
              {
                name: "优化后耗时",
                type: "bar",
                barMaxWidth: 28,
                itemStyle: {
                  color: new window.echarts.graphic.LinearGradient(0, 0, 0, 1, [
                    { offset: 0, color: COLORS.cyan },
                    { offset: 1, color: COLORS.blue }
                  ]),
                  borderRadius: [4, 4, 0, 0]
                },
                label: { show: true, position: "top", color: "#67E8F9", fontWeight: 600, fontSize: 11, formatter: function (p) { return Number(p.value).toFixed(2) + "s"; } },
                data: groups.map(function (g) { return g.optimized ? g.optimized.elapsed_sec : 0; })
              }
            ]
          }, true);
        }

        // 2. Speedup Horizontal Bar
        const speedupChart = getChart("chart-bench-speedup");
        if (speedupChart) {
          const sortedGroups = groups.slice().sort(function (a, b) {
            return (a.optimized ? a.optimized.speedup_vs_baseline : 0) - (b.optimized ? b.optimized.speedup_vs_baseline : 0);
          });
          speedupChart.setOption({
            tooltip: Object.assign(baseTooltip(), {
              trigger: "axis",
              axisPointer: { type: "shadow" },
              formatter: function (params) {
                const p = params[0];
                const g = sortedGroups[p.dataIndex];
                return (
                  '<div style="font-weight:600;margin-bottom:4px;">' + escapeHtml(p.name) + "</div>" +
                  '<div class="tabular-nums">加速比：<strong style="color:' + COLORS.cyan + ';">' + Number(p.value).toFixed(2) + "x</strong></div>" +
                  '<div class="tabular-nums">耗时：' + g.baseline.elapsed_sec.toFixed(2) + "s → " + g.optimized.elapsed_sec.toFixed(2) + "s</div>"
                );
              }
            }),
            grid: { left: 108, right: 56, top: 22, bottom: 28 },
            xAxis: {
              type: "value",
              axisLabel: { color: COLORS.slateLight, fontSize: 11, formatter: "{value}x" },
              splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
            },
            yAxis: {
              type: "category",
              data: sortedGroups.map(function (g) { return GROUP_LABELS[g.group] || g.group; }),
              axisLine: { lineStyle: { color: COLORS.grid } },
              axisLabel: { color: COLORS.text, fontSize: 12 }
            },
            series: [
              {
                name: "加速比",
                type: "bar",
                barMaxWidth: 26,
                itemStyle: {
                  borderRadius: [0, 6, 6, 0],
                  color: new window.echarts.graphic.LinearGradient(0, 0, 1, 0, [
                    { offset: 0, color: COLORS.blue },
                    { offset: 1, color: COLORS.cyan }
                  ])
                },
                label: {
                  show: true,
                  position: "right",
                  color: "#67E8F9",
                  fontWeight: 700,
                  fontSize: 12,
                  formatter: function (p) { return Number(p.value).toFixed(2) + "x"; }
                },
                markLine: {
                  silent: true,
                  symbol: "none",
                  lineStyle: { color: COLORS.amber, type: "dashed", width: 1.4 },
                  label: { color: COLORS.amber, fontSize: 11, formatter: "1.0x 基线" },
                  data: [{ xAxis: 1.0 }]
                },
                data: sortedGroups.map(function (g) { return g.optimized ? g.optimized.speedup_vs_baseline : 1.0; })
              }
            ]
          }, true);
        }
      }

      function renderIcebergCharts() {
        if (!state.echartsReady) return;
        const c = DATA.iceberg_ops.compaction;
        const chart = getChart("chart-compaction");
        if (!chart) return;

        chart.setOption({
          tooltip: Object.assign(baseTooltip(), {
            trigger: "axis",
            axisPointer: { type: "shadow" }
          }),
          legend: {
            top: 0,
            left: "center",
            textStyle: { color: COLORS.slateLight, fontSize: 12 }
          },
          grid: { left: 54, right: 56, top: 54, bottom: 32 },
          xAxis: {
            type: "category",
            data: ["Compaction 合并前", "Compaction 合并后"],
            axisLine: { lineStyle: { color: COLORS.grid } },
            axisLabel: { color: COLORS.text, fontSize: 12 }
          },
          yAxis: [
            {
              type: "value",
              name: "文件数 (个)",
              nameTextStyle: { color: COLORS.slateLight, fontSize: 11 },
              axisLabel: { color: COLORS.slateLight, fontSize: 11 },
              splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
            },
            {
              type: "value",
              name: "查询耗时 (s)",
              nameTextStyle: { color: COLORS.slateLight, fontSize: 11 },
              axisLabel: { color: COLORS.slateLight, fontSize: 11, formatter: "{value}s" },
              splitLine: { show: false }
            }
          ],
          series: [
            {
              name: "Parquet 文件数",
              type: "bar",
              barMaxWidth: 46,
              itemStyle: {
                borderRadius: [5, 5, 0, 0],
                color: function (params) {
                  return params.dataIndex === 0 ? COLORS.amber : COLORS.green;
                }
              },
              label: { show: true, position: "top", color: COLORS.text, fontWeight: 600, formatter: "{c} 个" },
              data: [c.files_before, c.files_after]
            },
            {
              name: "查询耗时 (s)",
              type: "bar",
              yAxisIndex: 1,
              barMaxWidth: 46,
              itemStyle: {
                borderRadius: [5, 5, 0, 0],
                color: function (params) {
                  return params.dataIndex === 0 ? COLORS.blue : COLORS.cyan;
                }
              },
              label: { show: true, position: "top", color: "#67E8F9", fontWeight: 600, formatter: function (p) { return Number(p.value).toFixed(2) + "s"; } },
              data: [c.query_sec_before, c.query_sec_after]
            }
          ]
        }, true);
      }

      function renderQualityCharts() {
        if (!state.echartsReady) return;
        const q = DATA.quality;

        // 1. Donut Chart
        const donut = getChart("chart-quality-donut");
        if (donut) {
          const passPct = fmtPct(q.silver_clean_rows / q.raw_total_rows, 2);
          donut.setOption({
            tooltip: Object.assign(baseTooltip(), {
              trigger: "item",
              formatter: function (p) {
                return (
                  '<div style="font-weight:600;margin-bottom:3px;">' + escapeHtml(p.name) + "</div>" +
                  '<div class="tabular-nums">记录数：<strong>' + fmtInt(p.value) + "</strong></div>" +
                  '<div class="tabular-nums">占比：<strong>' + Number(p.percent).toFixed(2) + "%</strong></div>"
                );
              }
            }),
            legend: {
              bottom: 0,
              textStyle: { color: COLORS.slateLight, fontSize: 12 }
            },
            title: {
              text: passPct,
              subtext: "有效入湖率",
              left: "center",
              top: "41%",
              textStyle: { color: COLORS.green, fontSize: 24, fontWeight: 700 },
              subtextStyle: { color: COLORS.slateLight, fontSize: 12 }
            },
            series: [
              {
                name: "数据质量门禁",
                type: "pie",
                radius: ["56%", "76%"],
                center: ["50%", "46%"],
                avoidLabelOverlap: true,
                itemStyle: { borderColor: "#111827", borderWidth: 3 },
                label: { show: false },
                data: [
                  { value: q.silver_clean_rows, name: "有效入湖 (Silver)", itemStyle: { color: COLORS.green } },
                  { value: q.quarantine_rows, name: "隔离拦截 (Quarantine)", itemStyle: { color: COLORS.rose } }
                ]
              }
            ]
          }, true);
        }

        // 2. Horizontal Bar for 5 Quarantine Rules
        renderQualityRulesChart();
      }

      function renderQualityRulesChart() {
        if (!state.echartsReady) return;
        const chart = getChart("chart-quality-rules");
        if (!chart) return;
        const rules = DATA.quality.rules.slice().reverse();
        const isLog = state.qualityScale === "log";

        chart.setOption({
          tooltip: Object.assign(baseTooltip(), {
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: function (params) {
              const p = params[0];
              const r = rules[p.dataIndex];
              const meta = RULE_CN_META[r.rule_name] || { label: r.rule_name, logic: r.description };
              return (
                '<div style="font-weight:600;margin-bottom:4px;">' + escapeHtml(meta.label) + "</div>" +
                '<div class="mono" style="font-size:11px;color:#94A3B8;margin-bottom:4px;">' + escapeHtml(r.rule_name) + "</div>" +
                '<div class="tabular-nums">拦截行数：<strong>' + fmtInt(r.rejected_rows) + "</strong></div>" +
                '<div class="tabular-nums">占原始总量：<strong>' + fmtPct(r.exact_raw_share, 4) + "</strong></div>" +
                '<div class="tabular-nums">占隔离总量：<strong>' + fmtPct(r.share_of_quarantine, 2) + "</strong></div>"
              );
            }
          }),
          grid: { left: 142, right: 132, top: 18, bottom: 28 },
          xAxis: {
            type: isLog ? "log" : "value",
            min: isLog ? 1 : 0,
            axisLabel: {
              color: COLORS.slateLight,
              fontSize: 11,
              formatter: function (v) { return fmtCompact(v); }
            },
            splitLine: { lineStyle: { color: COLORS.grid, type: "dashed" } }
          },
          yAxis: {
            type: "category",
            data: rules.map(function (r) {
              return (RULE_CN_META[r.rule_name] && RULE_CN_META[r.rule_name].label) || r.rule_name;
            }),
            axisLine: { lineStyle: { color: COLORS.grid } },
            axisLabel: { color: COLORS.text, fontSize: 11.5 }
          },
          series: [
            {
              name: "拦截行数",
              type: "bar",
              barMaxWidth: 24,
              barMinHeight: 4,
              itemStyle: {
                borderRadius: [0, 5, 5, 0],
                color: new window.echarts.graphic.LinearGradient(0, 0, 1, 0, [
                  { offset: 0, color: "#E11D48" },
                  { offset: 1, color: "#FB7185" }
                ])
              },
              label: {
                show: true,
                position: "right",
                color: COLORS.text,
                fontSize: 11.5,
                formatter: function (p) {
                  const r = rules[p.dataIndex];
                  return fmtInt(r.rejected_rows) + " (" + fmtPct(r.exact_raw_share, 4) + ")";
                }
              },
              data: rules.map(function (r) { return r.rejected_rows; })
            }
          ]
        }, true);
      }

      function renderActiveTabCharts() {
        if (!state.echartsReady) return;
        if (state.activeTab === "overview") renderOverviewCharts();
        else if (state.activeTab === "tuning") renderTuningCharts();
        else if (state.activeTab === "iceberg") renderIcebergCharts();
        else if (state.activeTab === "quality") renderQualityCharts();

        requestAnimationFrame(function () {
          Object.keys(state.charts).forEach(function (id) {
            const el = document.getElementById(id);
            if (el && el.offsetParent !== null) {
              state.charts[id].resize();
            }
          });
        });
      }

      function switchTab(tabId) {
        state.activeTab = tabId;
        document.querySelectorAll(".nav-btn").forEach(function (btn) {
          btn.classList.toggle("active", btn.getAttribute("data-tab") === tabId);
        });
        document.querySelectorAll(".tab-panel").forEach(function (panel) {
          panel.classList.toggle("active", panel.id === "tab-" + tabId);
        });
        renderActiveTabCharts();
      }

      function showChartFallback() {
        document.querySelectorAll(".chart-box, .chart-box-tall, .chart-box-sm").forEach(function (el) {
          el.innerHTML = '<div class="chart-fallback">当前网络环境未能加载 Apache ECharts CDN，核心 KPI、对照解析、快照时间轴与明细表格仍可正常查阅。</div>';
        });
      }

      function loadEChartsWithFallback(urls, idx, onReady, onFail) {
        if (window.echarts) {
          onReady();
          return;
        }
        if (idx >= urls.length) {
          onFail();
          return;
        }
        const script = document.createElement("script");
        script.src = urls[idx];
        script.async = true;
        script.onload = function () {
          if (window.echarts) onReady();
          else loadEChartsWithFallback(urls, idx + 1, onReady, onFail);
        };
        script.onerror = function () {
          loadEChartsWithFallback(urls, idx + 1, onReady, onFail);
        };
        document.head.appendChild(script);
      }

      function initEvents() {
        document.querySelectorAll(".nav-btn").forEach(function (btn) {
          btn.addEventListener("click", function () {
            switchTab(btn.getAttribute("data-tab"));
          });
        });

        document.getElementById("borough-metric-toggle").addEventListener("click", function (ev) {
          const btn = ev.target.closest(".seg-btn");
          if (!btn) return;
          state.boroughMetric = btn.getAttribute("data-metric");
          document.querySelectorAll("#borough-metric-toggle .seg-btn").forEach(function (b) {
            b.classList.toggle("active", b === btn);
          });
          renderBoroughMonthlyChart();
        });

        document.getElementById("quality-scale-toggle").addEventListener("click", function (ev) {
          const btn = ev.target.closest(".seg-btn");
          if (!btn) return;
          state.qualityScale = btn.getAttribute("data-scale");
          document.querySelectorAll("#quality-scale-toggle .seg-btn").forEach(function (b) {
            b.classList.toggle("active", b === btn);
          });
          renderQualityRulesChart();
        });

        let resizeTimer = null;
        window.addEventListener("resize", function () {
          clearTimeout(resizeTimer);
          resizeTimer = setTimeout(function () {
            Object.keys(state.charts).forEach(function (id) {
              const el = document.getElementById(id);
              if (el && el.offsetParent !== null) {
                state.charts[id].resize();
              }
            });
          }, 120);
        });
      }

      function bootstrap() {
        renderHeaderAndSidebar();
        renderOverviewStatic();
        renderTuningStatic();
        renderIcebergStatic();
        renderQualityStatic();
        initEvents();

        const cdnUrls = [
          "https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js",
          "https://unpkg.com/echarts@5.5.1/dist/echarts.min.js",
          "https://cdnjs.cloudflare.com/ajax/libs/echarts/5.5.1/echarts.min.js"
        ];
        loadEChartsWithFallback(
          cdnUrls,
          0,
          function () {
            state.echartsReady = true;
            renderActiveTabCharts();
          },
          showChartFallback
        );
      }

      bootstrap();
    })();
  </script>
</body>
</html>
"""


def build_portal(outputs_dir: Path, output_html: Path) -> dict[str, Any]:
    """编译并写出自包含的 portal/index.html。"""
    payload = load_portal_payload(outputs_dir)
    embedded_json = _safe_json_for_script(payload)
    html_output = HTML_TEMPLATE.replace("__PORTAL_DATA_JSON__", embedded_json)

    output_html.parent.mkdir(parents=True, exist_ok=True)
    output_html.write_text(html_output, encoding="utf-8")
    return payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build static dark-theme Apache ECharts portal from outputs/."
    )
    parser.add_argument(
        "--outputs-dir",
        type=Path,
        default=DEFAULT_OUTPUTS_DIR,
        help="Directory containing the 8 pipeline output files.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_PORTAL_FILE,
        help="Target HTML path (default: portal/index.html).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    payload = build_portal(args.outputs_dir, args.output)
    size_bytes = args.output.stat().st_size
    print(
        f"Built {args.output.relative_to(PROJECT_ROOT) if args.output.is_relative_to(PROJECT_ROOT) else args.output} "
        f"({size_bytes:,} bytes) from {payload['meta']['source_files_count']} real output files."
    )


if __name__ == "__main__":
    main()
