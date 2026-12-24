"""NYC TLC Lakehouse & Spark SQL 调优静态监控看板。

仅读取 outputs/ 目录下的静态 JSON/CSV 汇总产物，不启动 SparkSession，零 Java/Spark 依赖。
启动方式：streamlit run dashboard.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

BASE_DIR = Path(__file__).resolve().parent
OUTPUTS_DIR = BASE_DIR / "outputs"

EXPECTED_FILES = (
    "lakehouse_summary.json",
    "ads_borough_kpi.csv",
    "ads_zone_hourly_demand.csv",
    "ads_top_zones_skew.csv",
    "quarantine_summary.csv",
    "tuning_benchmarks.csv",
    "tuning_explain_plans.json",
    "iceberg_ops_audit.json",
)


@st.cache_data(show_spinner=False)
def load_json(filename: str) -> Any | None:
    """读取 outputs/ 下的 JSON 文件，缺失或损坏时返回 None。"""
    path = OUTPUTS_DIR / filename
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


@st.cache_data(show_spinner=False)
def load_csv(filename: str) -> pd.DataFrame | None:
    """读取 outputs/ 下的 CSV 文件，缺失或读取失败时返回 None。"""
    path = OUTPUTS_DIR / filename
    if not path.is_file():
        return None
    try:
        return pd.read_csv(path)
    except (OSError, pd.errors.EmptyDataError, pd.errors.ParserError):
        return None


def _fmt_int(value: Any) -> str:
    if value is None or pd.isna(value):
        return "—"
    return f"{round(float(value)):,}"


def _fmt_compact_number(value: Any, prefix: str = "") -> str:
    if value is None or pd.isna(value):
        return "—"
    num = float(value)
    abs_num = abs(num)
    if abs_num >= 1_000_000_000:
        return f"{prefix}{num / 1_000_000_000:.2f}B"
    if abs_num >= 1_000_000:
        return f"{prefix}{num / 1_000_000:.2f}M"
    if abs_num >= 1_000:
        return f"{prefix}{num / 1_000:.1f}K"
    return f"{prefix}{num:,.0f}"


def _to_ratio_pct_series(series: pd.Series) -> pd.Series:
    """将 0-1 比例列统一转换为百分比数值（0-100）。"""
    return pd.to_numeric(series, errors="coerce") * 100.0


def _fmt_ratio_pct(value: Any, decimals: int = 2) -> str:
    if value is None or pd.isna(value):
        return "—"
    return f"{float(value) * 100.0:.{decimals}f}%"


def _fmt_pct_points(value: Any, decimals: int = 2) -> str:
    """格式化本身已为百分点口径（0-100）的指标，如小费率。"""
    if value is None or pd.isna(value):
        return "—"
    return f"{float(value):.{decimals}f}%"


def _render_empty_state(missing_items: list[str]) -> None:
    """缺少静态产物时的引导视图。"""
    with st.container(border=True):
        st.subheader(":material/inbox: 尚未检测到湖仓静态汇总产物")
        st.write(
            "看板采用纯静态模式运行，直接读取 `outputs/` 下的 JSON 与 CSV 文件，"
            "不依赖 SparkSession 或 Java 环境。"
        )
        if missing_items:
            st.markdown("**待生成文件：**")
            st.code("\n".join(f"outputs/{name}" for name in missing_items), language="text")
        st.markdown("**生成方式：**")
        st.code("python run_pipeline.py", language="bash")
        st.caption("流水线执行完成后，点击右上角 Rerun 或刷新浏览器即可加载数据。")


def _render_status_badge(label: str, verified: bool | None) -> None:
    if verified is True:
        st.badge(f"{label}：已通过", icon=":material/check_circle:", color="green")
    elif verified is False:
        st.badge(f"{label}：未通过", icon=":material/error:", color="red")
    else:
        st.badge(f"{label}：待验证", icon=":material/schedule:", color="gray")


def _get_missing_files() -> list[str]:
    return [name for name in EXPECTED_FILES if not (OUTPUTS_DIR / name).is_file()]


def _format_months_loaded(value: Any) -> str:
    if isinstance(value, list):
        return f"{len(value)} 个月（{', '.join(str(m) for m in value)}）"
    if value is None:
        return "—"
    return str(value)


def page_overview() -> None:
    summary = load_json("lakehouse_summary.json")
    borough_df = load_csv("ads_borough_kpi.csv")
    hourly_df = load_csv("ads_zone_hourly_demand.csv")
    skew_df = load_csv("ads_top_zones_skew.csv")

    if summary is None and borough_df is None and hourly_df is None and skew_df is None:
        _render_empty_state(
            [
                "lakehouse_summary.json",
                "ads_borough_kpi.csv",
                "ads_zone_hourly_demand.csv",
                "ads_top_zones_skew.csv",
            ]
        )
        return

    if summary:
        dataset = summary.get("dataset", "NYC TLC Yellow Taxi")
        mode = summary.get("mode", "—")
        generated_at = summary.get("generated_at", "—")
        st.caption(
            f"数据集：{dataset} ｜ 运行模式：{mode} ｜ "
            f"已加载月份：{_format_months_loaded(summary.get('months_loaded'))} ｜ "
            f"生成时间：{generated_at}"
        )

        with st.container(horizontal=True):
            st.metric(
                "原始行程总量",
                _fmt_compact_number(summary.get("raw_total_rows")),
                help=f"精确行数：{_fmt_int(summary.get('raw_total_rows'))}",
                border=True,
            )
            st.metric(
                "清洗后有效行程",
                _fmt_compact_number(summary.get("silver_clean_rows")),
                help=f"精确行数：{_fmt_int(summary.get('silver_clean_rows'))}",
                border=True,
            )
            st.metric(
                "有效总营收 (USD)",
                _fmt_compact_number(summary.get("total_revenue_usd"), prefix="$"),
                help=f"精确金额：${summary.get('total_revenue_usd', 0):,.2f}"
                if summary.get("total_revenue_usd") is not None
                else None,
                border=True,
            )
            st.metric(
                "Top 1 热点占比",
                _fmt_ratio_pct(summary.get("top_zone_share")),
                delta=str(summary.get("top_pickup_zone", "")) or None,
                delta_color="off",
                border=True,
            )

        with st.container(horizontal=True):
            avg_dist = summary.get("avg_trip_distance_miles")
            avg_fare = summary.get("avg_fare_usd")
            st.metric(
                "平均行程距离",
                f"{float(avg_dist):.2f} mi" if avg_dist is not None else "—",
                help=f"精确均值：{float(avg_dist):.3f} mi" if avg_dist is not None else None,
                border=True,
            )
            st.metric(
                "平均车费",
                f"${float(avg_fare):.2f}" if avg_fare is not None else "—",
                border=True,
            )
            st.metric(
                "信用卡平均小费率",
                _fmt_pct_points(summary.get("avg_tip_pct_card")),
                border=True,
            )
            st.metric(
                "坏数据隔离率",
                _fmt_ratio_pct(summary.get("quarantine_rate")),
                border=True,
            )
    else:
        st.warning("缺少 `outputs/lakehouse_summary.json`，已跳过顶部总览 KPI。", icon=":material/warning:")

    st.subheader(":material/location_city: 行政区月度营收与行程对比")
    if borough_df is not None and not borough_df.empty:
        borough_options = sorted(borough_df["borough"].dropna().astype(str).unique().tolist())
        ctrl_col1, ctrl_col2 = st.columns([2, 1])
        with ctrl_col1:
            selected_boroughs = st.multiselect(
                "筛选行政区",
                options=borough_options,
                default=borough_options,
                key="overview_borough_filter",
            )
        with ctrl_col2:
            metric_label = st.segmented_control(
                "对比指标",
                options=["总营收", "行程量"],
                default="总营收",
                key="overview_borough_metric",
            )
        filtered_borough = borough_df[borough_df["borough"].astype(str).isin(selected_boroughs)]

        if filtered_borough.empty:
            st.info("请至少选择一个行政区查看对比。", icon=":material/filter_list:")
        else:
            y_field = "total_revenue" if metric_label == "总营收" else "trips"
            y_title = "总营收 (USD)" if metric_label == "总营收" else "有效行程数"
            y_fmt = "$,.0f" if metric_label == "总营收" else ",.0f"

            col_left, col_right = st.columns([3, 2])
            with col_left, st.container(border=True):
                st.markdown(f"**各行政区月度{metric_label}**")
                chart_borough = (
                    alt.Chart(filtered_borough)
                    .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                    .encode(
                        x=alt.X("pickup_month:N", title="月份", axis=alt.Axis(labelAngle=0)),
                        xOffset="borough:N",
                        y=alt.Y(f"{y_field}:Q", title=y_title, axis=alt.Axis(format=y_fmt)),
                        color=alt.Color("borough:N", title="行政区"),
                        tooltip=[
                            alt.Tooltip("pickup_month:N", title="月份"),
                            alt.Tooltip("borough:N", title="行政区"),
                            alt.Tooltip("trips:Q", title="行程数", format=","),
                            alt.Tooltip("total_revenue:Q", title="总营收 ($)", format=",.2f"),
                            alt.Tooltip("avg_fare:Q", title="平均车费 ($)", format=".2f"),
                            alt.Tooltip("avg_distance:Q", title="平均距离 (mi)", format=".2f"),
                        ],
                    )
                    .properties(height=340)
                )
                st.altair_chart(chart_borough)

            with col_right, st.container(border=True):
                st.markdown("**行政区汇总明细**")
                display_borough = filtered_borough.copy()
                if "card_tip_pct" in display_borough.columns:
                    display_borough["card_tip_pct"] = pd.to_numeric(
                        display_borough["card_tip_pct"], errors="coerce"
                    )
                st.dataframe(
                    display_borough,
                    hide_index=True,
                    height=340,
                    column_config={
                        "pickup_month": st.column_config.TextColumn("月份"),
                        "borough": st.column_config.TextColumn("行政区"),
                        "trips": st.column_config.NumberColumn("行程数", format="%d"),
                        "total_revenue": st.column_config.NumberColumn("总营收", format="$%.0f"),
                        "avg_fare": st.column_config.NumberColumn("均价", format="$%.2f"),
                        "avg_distance": st.column_config.NumberColumn("均距 (mi)", format="%.2f"),
                        "avg_duration_min": st.column_config.NumberColumn("时长 (min)", format="%.1f"),
                        "card_tip_pct": st.column_config.NumberColumn("小费率", format="%.2f%%"),
                    },
                )
    else:
        st.warning("缺少 `outputs/ads_borough_kpi.csv`。", icon=":material/warning:")

    st.subheader(":material/analytics: 24 小时出行需求曲线与热点倾斜分析")
    row2_left, row2_right = st.columns(2)

    with row2_left, st.container(border=True):
        st.markdown("**24 小时分行政区出行曲线**")
        if hourly_df is not None and not hourly_df.empty:
            hourly_agg = (
                hourly_df.groupby(["pickup_hour", "borough"], as_index=False)["trips"]
                .sum()
                .sort_values(["borough", "pickup_hour"])
            )
            line_chart = (
                alt.Chart(hourly_agg)
                .mark_line(point=True, strokeWidth=2.2)
                .encode(
                    x=alt.X(
                        "pickup_hour:Q",
                        title="上车小时 (0–23)",
                        scale=alt.Scale(domain=[0, 23]),
                        axis=alt.Axis(tickMinStep=2),
                    ),
                    y=alt.Y("trips:Q", title="行程数", axis=alt.Axis(format=",.0f")),
                    color=alt.Color("borough:N", title="行政区"),
                    tooltip=[
                        alt.Tooltip("pickup_hour:Q", title="小时", format=".0f"),
                        alt.Tooltip("borough:N", title="行政区"),
                        alt.Tooltip("trips:Q", title="行程数", format=","),
                    ],
                )
                .properties(height=360)
            )
            st.altair_chart(line_chart)
            st.caption("早晚高峰集中在 8–9 点与 17–19 点，曼哈顿核心区波动幅度显著高于其他行政区。")
        else:
            st.warning("缺少 `outputs/ads_zone_hourly_demand.csv`。", icon=":material/warning:")

    with row2_right, st.container(border=True):
        st.markdown("**Top 20 热点区域倾斜帕累托图**")
        if skew_df is not None and not skew_df.empty:
            top_skew = skew_df.sort_values("trips", ascending=False).head(20).copy()
            top_skew["zone_label"] = (
                top_skew["zone_name"].astype(str) + " (" + top_skew["borough"].astype(str) + ")"
            )
            top_skew["cum_pct"] = _to_ratio_pct_series(top_skew["cumulative_share"])
            top_skew["share_pct"] = _to_ratio_pct_series(top_skew["trip_share"])
            order = top_skew["zone_label"].tolist()

            base = alt.Chart(top_skew).encode(
                x=alt.X(
                    "zone_label:N",
                    sort=order,
                    title="上车区域",
                    axis=alt.Axis(labelAngle=-45, labelLimit=140),
                )
            )
            bars = base.mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2).encode(
                y=alt.Y("trips:Q", title="行程数", axis=alt.Axis(format=",.0f")),
                color=alt.Color("borough:N", title="行政区"),
                tooltip=[
                    alt.Tooltip("zone_name:N", title="区域"),
                    alt.Tooltip("borough:N", title="行政区"),
                    alt.Tooltip("trips:Q", title="行程数", format=","),
                    alt.Tooltip("share_pct:Q", title="单区占比 (%)", format=".2f"),
                    alt.Tooltip("cum_pct:Q", title="累计占比 (%)", format=".2f"),
                    alt.Tooltip("avg_fare:Q", title="平均车费 ($)", format=".2f"),
                ],
            )
            cum_line = base.mark_line(color="#DC2626", strokeWidth=2, point=True).encode(
                y=alt.Y(
                    "cum_pct:Q",
                    title="累计占比 (%)",
                    scale=alt.Scale(domain=[0, 100]),
                    axis=alt.Axis(format=".0f"),
                ),
            )
            pareto = alt.layer(bars, cum_line).resolve_scale(y="independent").properties(height=360)
            st.altair_chart(pareto)
            st.caption("曼哈顿与机场热点高度集中，直接按 `PULocationID` 关联或分组容易引发 Spark 数据倾斜。")
        else:
            st.warning("缺少 `outputs/ads_top_zones_skew.csv`。", icon=":material/warning:")

    if skew_df is not None and not skew_df.empty:
        with st.expander("查看 Top 20 热点区域明细表", icon=":material/table_chart:"):
            table_skew = skew_df.sort_values("trips", ascending=False).head(20).copy()
            table_skew["trip_share"] = _to_ratio_pct_series(table_skew["trip_share"])
            table_skew["cumulative_share"] = _to_ratio_pct_series(table_skew["cumulative_share"])
            st.dataframe(
                table_skew,
                hide_index=True,
                column_config={
                    "location_id": st.column_config.NumberColumn("区域 ID", format="%d"),
                    "borough": st.column_config.TextColumn("行政区"),
                    "zone_name": st.column_config.TextColumn("区域名称"),
                    "trips": st.column_config.NumberColumn("行程数", format="%d"),
                    "trip_share": st.column_config.ProgressColumn(
                        "单区占比",
                        min_value=0.0,
                        max_value=max(float(table_skew["trip_share"].max()), 1.0),
                        format="%.2f%%",
                    ),
                    "cumulative_share": st.column_config.NumberColumn("累计占比", format="%.2f%%"),
                    "avg_fare": st.column_config.NumberColumn("平均车费", format="$%.2f"),
                },
            )


def page_tuning() -> None:
    bench_df = load_csv("tuning_benchmarks.csv")
    plans = load_json("tuning_explain_plans.json")

    if bench_df is None and not plans:
        _render_empty_state(["tuning_benchmarks.csv", "tuning_explain_plans.json"])
        return

    if bench_df is not None and not bench_df.empty:
        max_speedup = pd.to_numeric(bench_df["speedup_vs_baseline"], errors="coerce").max()
        group_count = bench_df["experiment_group"].nunique()
        min_files = pd.to_numeric(bench_df["files_scanned"], errors="coerce").min()
        min_elapsed = pd.to_numeric(bench_df["elapsed_sec"], errors="coerce").min()

        with st.container(horizontal=True):
            st.metric(
                "最大加速比",
                f"{max_speedup:.2f}x" if pd.notna(max_speedup) else "—",
                border=True,
            )
            st.metric("实验组数量", str(group_count), border=True)
            st.metric(
                "最低查询耗时",
                f"{min_elapsed:.2f}s" if pd.notna(min_elapsed) else "—",
                border=True,
            )
            st.metric(
                "最少扫描文件数",
                _fmt_int(min_files) if pd.notna(min_files) else "—",
                border=True,
            )

        bench_plot = bench_df.copy()
        bench_plot["role"] = bench_plot["variant"].astype(str).apply(
            lambda v: "基线 (Baseline)" if v.startswith("baseline_") else "优化 (Tuned)"
        )
        role_order = ["基线 (Baseline)", "优化 (Tuned)"]
        role_colors = alt.Scale(domain=role_order, range=["#64748B", "#0F5E9C"])

        col_left, col_right = st.columns(2)
        with col_left, st.container(border=True):
            st.markdown("**各组实验查询耗时对比（秒，越低越好）**")
            elapsed_chart = (
                alt.Chart(bench_plot)
                .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(
                    x=alt.X(
                        "experiment_group:N",
                        title="实验组",
                        axis=alt.Axis(labelAngle=-15, labelLimit=180),
                    ),
                    xOffset=alt.XOffset("role:N", sort=role_order),
                    y=alt.Y("elapsed_sec:Q", title="耗时 (s)"),
                    color=alt.Color(
                        "role:N",
                        title="方案",
                        sort=role_order,
                        scale=role_colors,
                        legend=alt.Legend(orient="bottom"),
                    ),
                    tooltip=[
                        alt.Tooltip("experiment_group:N", title="实验组"),
                        alt.Tooltip("variant:N", title="方案"),
                        alt.Tooltip("elapsed_sec:Q", title="耗时 (s)", format=".4f"),
                        alt.Tooltip("rows_processed:Q", title="处理行数", format=","),
                        alt.Tooltip("files_scanned:Q", title="扫描文件数", format=","),
                        alt.Tooltip("notes:N", title="说明"),
                    ],
                )
                .properties(height=340)
            )
            st.altair_chart(elapsed_chart)

        with col_right, st.container(border=True):
            st.markdown("**相对基线加速比（倍，越高越好）**")
            speedup_chart = (
                alt.Chart(bench_plot)
                .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(
                    x=alt.X(
                        "experiment_group:N",
                        title="实验组",
                        axis=alt.Axis(labelAngle=-15, labelLimit=180),
                    ),
                    xOffset=alt.XOffset("role:N", sort=role_order),
                    y=alt.Y("speedup_vs_baseline:Q", title="加速比 (x)"),
                    color=alt.Color(
                        "role:N",
                        title="方案",
                        sort=role_order,
                        scale=role_colors,
                        legend=alt.Legend(orient="bottom"),
                    ),
                    tooltip=[
                        alt.Tooltip("experiment_group:N", title="实验组"),
                        alt.Tooltip("variant:N", title="方案"),
                        alt.Tooltip("speedup_vs_baseline:Q", title="加速比", format=".2f"),
                        alt.Tooltip("elapsed_sec:Q", title="耗时 (s)", format=".4f"),
                        alt.Tooltip("files_scanned:Q", title="扫描文件数", format=","),
                    ],
                )
                .properties(height=340)
            )
            rule_one = alt.Chart(pd.DataFrame({"y": [1.0]})).mark_rule(
                strokeDash=[4, 4], color="#64748B"
            ).encode(y="y:Q")
            st.altair_chart(speedup_chart + rule_one)

        with st.container(border=True):
            st.markdown("**基准测试明细**")
            st.dataframe(
                bench_df,
                hide_index=True,
                column_config={
                    "experiment_group": st.column_config.TextColumn("实验组"),
                    "variant": st.column_config.TextColumn("方案"),
                    "elapsed_sec": st.column_config.NumberColumn("耗时 (s)", format="%.3f"),
                    "rows_processed": st.column_config.NumberColumn("处理行数", format="%d"),
                    "files_scanned": st.column_config.NumberColumn("扫描文件数", format="%d"),
                    "speedup_vs_baseline": st.column_config.NumberColumn("加速比", format="%.2fx"),
                    "notes": st.column_config.TextColumn("说明"),
                },
            )
    else:
        st.warning("缺少 `outputs/tuning_benchmarks.csv`。", icon=":material/warning:")

    st.subheader(":material/account_tree: 物理执行计划关键算子摘要")
    if isinstance(plans, list) and plans:
        groups = list(dict.fromkeys(str(item.get("experiment_group", "未分组")) for item in plans))
        selected_group = st.pills(
            "选择实验组查看 EXPLAIN 摘要",
            options=groups,
            default=groups[0],
            key="tuning_plan_group",
        )
        matched = [item for item in plans if str(item.get("experiment_group", "")) == selected_group]
        if not matched:
            st.info("该实验组暂无执行计划记录。", icon=":material/info:")
        else:
            plan_cols = st.columns(len(matched)) if len(matched) <= 3 else [st.container() for _ in matched]
            for col, item in zip(plan_cols, matched):
                with col, st.container(border=True):
                    variant_name = item.get("variant", "—")
                    elapsed = item.get("elapsed_sec")
                    elapsed_text = f"{float(elapsed):.3f}s" if elapsed is not None else "—"
                    st.markdown(f"**{variant_name}**　·　`{elapsed_text}`")
                    key_op = item.get("key_operator", "—")
                    st.badge(f"关键算子：{key_op}", icon=":material/memory:", color="blue")
                    excerpt = item.get("plan_excerpt", "").strip()
                    st.code(excerpt or "(无执行计划文本)", language="text")
    else:
        st.warning("缺少 `outputs/tuning_explain_plans.json`。", icon=":material/warning:")


def page_iceberg_ops() -> None:
    ops = load_json("iceberg_ops_audit.json")
    summary = load_json("lakehouse_summary.json")

    if ops is None and summary is None:
        _render_empty_state(["iceberg_ops_audit.json", "lakehouse_summary.json"])
        return

    st.subheader(":material/verified: 核心运维能力验收状态")
    with st.container(border=True):
        badge_row = st.container(horizontal=True)
        with badge_row:
            _render_status_badge(
                "MERGE INTO 幂等回刷",
                summary.get("idempotent_merge_verified") if summary else None,
            )
            _render_status_badge(
                "Schema 演化",
                (ops.get("schema_evolution", {}).get("verified") if ops else None)
                if ops and "schema_evolution" in ops
                else (summary.get("schema_evolution_verified") if summary else None),
            )
            _render_status_badge(
                "Time Travel 回滚",
                (ops.get("time_travel", {}).get("verified") if ops else None)
                if ops and "time_travel" in ops
                else (summary.get("time_travel_rollback_verified") if summary else None),
            )
        if summary:
            bf_month = summary.get("backfill_month", "—")
            bf_delta = summary.get("backfill_row_delta")
            delta_text = _fmt_int(bf_delta) if bf_delta is not None else "—"
            st.caption(f"回刷演练月份：{bf_month} ｜ 重复执行前后行数差：{delta_text}（预期为 0）")

    if not ops:
        st.warning("缺少 `outputs/iceberg_ops_audit.json`。", icon=":material/warning:")
        return

    compaction = ops.get("compaction", {})
    if compaction:
        st.subheader(":material/compress: Compaction 小文件合并前后对比")
        files_before = compaction.get("files_before")
        files_after = compaction.get("files_after")
        sec_before = compaction.get("query_sec_before")
        sec_after = compaction.get("query_sec_after")
        speedup = compaction.get("speedup")

        file_delta = (
            f"{int(files_after) - int(files_before):+d}"
            if files_before is not None and files_after is not None
            else None
        )
        sec_delta = (
            f"{float(sec_after) - float(sec_before):+.3f}s"
            if sec_before is not None and sec_after is not None
            else None
        )

        with st.container(horizontal=True):
            st.metric("合并前文件数", _fmt_int(files_before), border=True)
            st.metric(
                "合并后文件数",
                _fmt_int(files_after),
                delta=file_delta,
                delta_color="inverse",
                border=True,
            )
            st.metric(
                "合并前查询耗时",
                f"{float(sec_before):.3f}s" if sec_before is not None else "—",
                border=True,
            )
            st.metric(
                "合并后查询耗时",
                f"{float(sec_after):.3f}s" if sec_after is not None else "—",
                delta=sec_delta,
                delta_color="inverse",
                border=True,
            )
            st.metric(
                "查询加速比",
                f"{float(speedup):.2f}x" if speedup is not None else "—",
                border=True,
            )

        if all(v is not None for v in (files_before, files_after, sec_before, sec_after)):
            c_left, c_right = st.columns(2)
            with c_left, st.container(border=True):
                st.markdown("**数据文件数变化**")
                f_df = pd.DataFrame(
                    {
                        "阶段": ["Compaction 前", "Compaction 后"],
                        "文件数": [files_before, files_after],
                    }
                )
                st.altair_chart(
                    alt.Chart(f_df)
                    .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, width=64)
                    .encode(
                        x=alt.X("阶段:N", sort=["Compaction 前", "Compaction 后"], axis=alt.Axis(labelAngle=0)),
                        y=alt.Y("文件数:Q"),
                        color=alt.Color("阶段:N", legend=None),
                        tooltip=["阶段:N", alt.Tooltip("文件数:Q", format=",")],
                    )
                    .properties(height=240)
                )
            with c_right, st.container(border=True):
                st.markdown("**查询耗时变化（秒）**")
                t_df = pd.DataFrame(
                    {
                        "阶段": ["Compaction 前", "Compaction 后"],
                        "耗时 (s)": [sec_before, sec_after],
                    }
                )
                st.altair_chart(
                    alt.Chart(t_df)
                    .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, width=64)
                    .encode(
                        x=alt.X("阶段:N", sort=["Compaction 前", "Compaction 后"], axis=alt.Axis(labelAngle=0)),
                        y=alt.Y("耗时 (s):Q"),
                        color=alt.Color("阶段:N", legend=None),
                        tooltip=["阶段:N", alt.Tooltip("耗时 (s):Q", format=".3f")],
                    )
                    .properties(height=240)
                )

    snapshots = ops.get("snapshots", [])
    st.subheader(":material/history: Snapshot 演进时间线")
    if snapshots:
        snap_df = pd.DataFrame(snapshots).copy()
        snap_df["step"] = range(1, len(snap_df) + 1)
        snap_df["snapshot_id_str"] = snap_df["snapshot_id"].astype(str)

        with st.container(border=True):
            snap_chart = (
                alt.Chart(snap_df)
                .mark_line(point=alt.OverlayMarkDef(size=90, filled=True), strokeWidth=2.5)
                .encode(
                    x=alt.X("step:O", title="Snapshot 序号", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("total_records:Q", title="表累计记录数", axis=alt.Axis(format=",.0f")),
                    tooltip=[
                        alt.Tooltip("snapshot_id_str:N", title="Snapshot ID"),
                        alt.Tooltip("operation:N", title="操作类型"),
                        alt.Tooltip("committed_at:N", title="提交时间"),
                        alt.Tooltip("added_records:Q", title="新增记录", format=","),
                        alt.Tooltip("total_records:Q", title="累计记录", format=","),
                        alt.Tooltip("note:N", title="备注"),
                    ],
                )
                .properties(height=280)
            )
            st.altair_chart(snap_chart)

        with st.container(border=True):
            st.dataframe(
                snap_df[
                    [
                        col
                        for col in [
                            "step",
                            "snapshot_id_str",
                            "operation",
                            "committed_at",
                            "added_records",
                            "total_records",
                            "note",
                        ]
                        if col in snap_df.columns
                    ]
                ],
                hide_index=True,
                column_config={
                    "step": st.column_config.NumberColumn("序号", format="%d"),
                    "snapshot_id_str": st.column_config.TextColumn("Snapshot ID"),
                    "operation": st.column_config.TextColumn("操作"),
                    "committed_at": st.column_config.TextColumn("提交时间"),
                    "added_records": st.column_config.NumberColumn("新增行数", format="%d"),
                    "total_records": st.column_config.NumberColumn("累计行数", format="%d"),
                    "note": st.column_config.TextColumn("备注"),
                },
            )
    else:
        st.info("暂无 Snapshot 记录。", icon=":material/info:")

    col_schema, col_tt = st.columns(2)
    with col_schema, st.container(border=True):
        st.subheader(":material/schema: Schema 演化变更")
        schema_info = ops.get("schema_evolution", {})
        if schema_info:
            added_col = schema_info.get("added_column", "—")
            before_cols = schema_info.get("before_columns", []) or []
            after_cols = schema_info.get("after_columns", []) or []
            new_cols = [c for c in after_cols if c not in before_cols]
            st.markdown(f"**新增列：** `{added_col}`")
            st.caption(f"演化前 {len(before_cols)} 列 → 演化后 {len(after_cols)} 列")
            if new_cols:
                st.markdown("**差异清单：**")
                st.code("\n".join(f"+ {c}" for c in new_cols), language="diff")
            with st.expander("查看完整列清单"):
                st.write("**演化前列：**", ", ".join(str(c) for c in before_cols))
                st.write("**演化后列：**", ", ".join(str(c) for c in after_cols))
        else:
            st.info("暂无 Schema 演化记录。")

    with col_tt, st.container(border=True):
        st.subheader(":material/restore: Time Travel 误写回滚审计")
        tt_info = ops.get("time_travel", {})
        if tt_info:
            with st.container(horizontal=True):
                st.metric(
                    "异常快照行数",
                    _fmt_int(tt_info.get("corrupted_row_count")),
                    border=True,
                )
                st.metric(
                    "回滚后行数",
                    _fmt_int(tt_info.get("rolled_back_row_count")),
                    border=True,
                )
            st.markdown(
                f"- **健康快照 ID**：`{tt_info.get('good_snapshot_id', '—')}`\n"
                f"- **误写快照 ID**：`{tt_info.get('corrupted_snapshot_id', '—')}`"
            )
        else:
            st.info("暂无 Time Travel 回滚记录。")


def page_quality() -> None:
    summary = load_json("lakehouse_summary.json")
    q_df = load_csv("quarantine_summary.csv")

    if summary is None and q_df is None:
        _render_empty_state(["lakehouse_summary.json", "quarantine_summary.csv"])
        return

    raw_rows = summary.get("raw_total_rows") if summary else None
    clean_rows = summary.get("silver_clean_rows") if summary else None
    quarantine_rows = summary.get("quarantine_rows") if summary else None
    quarantine_rate = summary.get("quarantine_rate") if summary else None

    if raw_rows is not None and quarantine_rows is not None and quarantine_rate is None and raw_rows > 0:
        quarantine_rate = float(quarantine_rows) / float(raw_rows)
    clean_rate = (
        1.0 - float(quarantine_rate)
        if quarantine_rate is not None
        else (float(clean_rows) / float(raw_rows) if clean_rows is not None and raw_rows else None)
    )

    with st.container(horizontal=True):
        st.metric("原始总行数", _fmt_int(raw_rows), border=True)
        st.metric("有效保留行数", _fmt_int(clean_rows), border=True)
        st.metric("有效保留率", _fmt_ratio_pct(clean_rate), border=True)
        st.metric("隔离异常行数", _fmt_int(quarantine_rows), border=True)
        st.metric("坏数据隔离率", _fmt_ratio_pct(quarantine_rate), border=True)

    col_health, col_rules = st.columns([2, 3])
    with col_health, st.container(border=True):
        st.markdown("**清洗前后数据健康度对比**")
        if clean_rows is not None and quarantine_rows is not None:
            health_df = pd.DataFrame(
                {
                    "分类": ["有效行程 (Silver)", "隔离坏数据 (Quarantine)"],
                    "行数": [clean_rows, quarantine_rows],
                }
            )
            health_chart = (
                alt.Chart(health_df)
                .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
                .encode(
                    y=alt.Y("分类:N", title=None, sort=["有效行程 (Silver)", "隔离坏数据 (Quarantine)"]),
                    x=alt.X("行数:Q", title="记录数", axis=alt.Axis(format=",.0f")),
                    color=alt.Color(
                        "分类:N",
                        legend=None,
                        scale=alt.Scale(
                            domain=["有效行程 (Silver)", "隔离坏数据 (Quarantine)"],
                            range=["#15803D", "#DC2626"],
                        ),
                    ),
                    tooltip=["分类:N", alt.Tooltip("行数:Q", format=",")],
                )
                .properties(height=280)
            )
            st.altair_chart(health_chart)
            st.caption("异常记录不会静默丢弃，统一写入隔离表并保留命中的规则标签，便于溯源复盘。")
        else:
            st.info("缺少 `lakehouse_summary.json` 中的行数汇总。")

    with col_rules, st.container(border=True):
        st.markdown("**各质量规则拦截笔数分布**")
        if q_df is not None and not q_df.empty:
            q_plot = q_df.sort_values("rejected_rows", ascending=False).copy()
            q_plot["share_pct"] = _to_ratio_pct_series(q_plot["rejected_share"])
            rule_chart = (
                alt.Chart(q_plot)
                .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4, color="#D97706")
                .encode(
                    y=alt.Y("rule_name:N", sort="-x", title="隔离规则"),
                    x=alt.X("rejected_rows:Q", title="拦截行数", axis=alt.Axis(format=",.0f")),
                    tooltip=[
                        alt.Tooltip("rule_name:N", title="规则"),
                        alt.Tooltip("rejected_rows:Q", title="拦截行数", format=","),
                        alt.Tooltip("share_pct:Q", title="占比 (%)", format=".4f"),
                        alt.Tooltip("description:N", title="说明"),
                    ],
                )
                .properties(height=280)
            )
            st.altair_chart(rule_chart)
        else:
            st.warning("缺少 `outputs/quarantine_summary.csv`。", icon=":material/warning:")

    if q_df is not None and not q_df.empty:
        with st.container(border=True):
            st.markdown("**隔离规则明细**")
            q_table = q_df.sort_values("rejected_rows", ascending=False).copy()
            q_table["rejected_share"] = _to_ratio_pct_series(q_table["rejected_share"])
            max_share = max(float(q_table["rejected_share"].max()), 1.0)
            st.dataframe(
                q_table,
                hide_index=True,
                column_config={
                    "rule_name": st.column_config.TextColumn("规则名称"),
                    "rejected_rows": st.column_config.NumberColumn("拦截笔数", format="%d"),
                    "rejected_share": st.column_config.ProgressColumn(
                        "占比（占原始总量）",
                        min_value=0.0,
                        max_value=max_share,
                        format="%.4f%%",
                    ),
                    "description": st.column_config.TextColumn("规则说明"),
                },
            )


def main() -> None:
    st.set_page_config(
        page_title="NYC TLC 湖仓与 Spark SQL 调优看板",
        page_icon=":material/database:",
        layout="wide",
    )

    with st.sidebar:
        st.markdown("### 产物状态")
        missing = _get_missing_files()
        present_count = len(EXPECTED_FILES) - len(missing)
        st.caption(f"已就绪：{present_count} / {len(EXPECTED_FILES)} 个静态文件")
        if missing:
            with st.expander(f"缺失 {len(missing)} 个文件", icon=":material/warning:"):
                for name in missing:
                    st.text(f"- {name}")
        else:
            st.badge("契约文件齐全", icon=":material/check_circle:", color="green")
        if st.button("刷新本地产物缓存", icon=":material/refresh:"):
            st.cache_data.clear()
            st.rerun()
        st.caption("纯静态模式：读取 `outputs/`，不启动 Spark。")

    pages = [
        st.Page(page_overview, title="湖仓总览与热点倾斜", icon=":material/dashboard:", url_path="overview"),
        st.Page(page_tuning, title="Spark SQL 调优实测", icon=":material/speed:", url_path="tuning"),
        st.Page(page_iceberg_ops, title="Iceberg 运维与审计", icon=":material/history:", url_path="iceberg-ops"),
        st.Page(page_quality, title="数据质量与坏数据隔离", icon=":material/verified_user:", url_path="quality"),
    ]
    current_page = st.navigation(pages, position="top")
    st.title(f"{current_page.icon} {current_page.title}")
    current_page.run()


if __name__ == "__main__":
    main()
