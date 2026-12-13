"""Sales dashboard on top of the gold Delta tables (read with delta-rs, no Spark)."""

from __future__ import annotations

import json
import os

import altair as alt
import pandas as pd
import streamlit as st
from deltalake import DeltaTable

LAKE = os.environ.get("LAKE_DIR", "./data/lake")
TZ = "Asia/Ho_Chi_Minh"
CHANNELS = ["web", "marketplace", "pos"]
CHANNEL_COLOR = ["#3b82f6", "#f59e0b", "#10b981"]
INK, MUTED, GRID = "#0f172a", "#64748b", "#eef2f7"
SEGMENTS = ["Champions", "Loyal", "At risk", "New", "Occasional"]
# Product names come from the source database in English; Vietnamese labels for display.
PRODUCT_VI = {
    "CF-ARA-250": "Cà phê Arabica 250g", "CF-ROB-500": "Cà phê Robusta 500g",
    "CF-BLD-1KG": "Cà phê phối trộn 1kg", "CF-DRIP-10": "Cà phê túi lọc x10",
    "CF-COLD-6": "Cold brew x6", "TEA-OOL-100": "Trà ô long 100g", "TEA-JAS-100": "Trà lài 100g",
    "EQ-PHIN-AL": "Phin nhôm", "EQ-PHIN-SS": "Phin inox", "EQ-GRD-HND": "Máy xay tay",
    "EQ-KTL-GOO": "Ấm rót cổ ngỗng", "MG-CER-350": "Cốc sứ 350ml", "MG-TMB-500": "Ly giữ nhiệt 500ml",
    "MG-GLS-2": "Bộ 2 ly thủy tinh", "AP-TEE-BLK": "Áo thun logo đen", "AP-TEE-WHT": "Áo thun logo trắng",
    "AP-CAP-01": "Mũ logo", "AP-TOTE-01": "Túi tote vải",
}

# All user-facing text, in English and Vietnamese.
TEXT = {
    "en": {
        "subtitle": "A small lakehouse for a coffee brand that sells on three channels",
        "intro_sales": "<b>For business users.</b> Web store, marketplace and retail stores in one place.",
        "intro_pipeline": "<b>For engineers.</b> How data moves from the sources into the tables "
                          "behind the business view, live.",
        "waiting": "Waiting for the first pipeline run… (the simulator back-fills 30 days of history first)",
        "kpi_note": "30-day figures cover complete days, so they move after midnight. "
                    "Today so far and the tables below move with every pipeline run.",
        "live": "Live", "status": "updated {time} · newest order {fresh}s ago · {rows} order lines",
        "net_revenue_30d": "Net revenue · 30d", "wow": "vs last week", "today": "Today so far",
        "orders_30d": "Orders · 30d", "aov": "Avg order value", "return_rate": "Return rate",
        "multi_channel": "Multi-channel", "of_delivered": "of settled lines",
        "of_customers": "customers on 2+ channels", "complete_days": "complete days", "per_order": "per order", "live_orders": "live",
        "revenue_by_day": "Net revenue by day", "revenue_mix": "Revenue mix",
        "channels_30d": "Channels · last 30 days", "channel": "Channel", "net_revenue": "Net revenue",
        "orders": "Orders", "platform_fees": "Platform fees", "share": "Share",
        "top_products": "Top products", "product": "Product", "watchlist": "Return-rate watchlist",
        "watchlist_hint": "Product × channel, ≥ 10 settled lines, return rate ≥ 10%",
        "returned": "Returned", "delivered": "Delivered", "no_watch": "No product above the threshold.",
        "segments": "Customer segments", "customers": "Customers",
        "where_buy": "Where customers buy", "channels_used": "Channels used",
        "data_quality": "Data quality", "reason": "Reason", "rows_quarantined": "Rows quarantined",
        "runs": "Recent pipeline runs", "run": "Run", "web_rows": "Web", "mkt_rows": "Marketplace",
        "pos_rows": "POS", "quarantined": "Quarantined", "freshness": "Freshness (s)",
        "duration": "Duration (s)", "date": "Date",
        "ch": {"web": "Web store", "marketplace": "Marketplace", "pos": "Retail stores"},
        "seg": {s: s for s in SEGMENTS},
        "reasons": {"invalid_price": "Invalid price", "invalid_quantity": "Invalid quantity",
                    "unknown_sku": "Unknown SKU", "missing_order_ts": "Missing order time",
                    "malformed_json": "Malformed JSON", "unknown_status": "Unknown status"},
    },
    "vi": {
        "subtitle": "Một lakehouse nhỏ cho thương hiệu cà phê bán trên ba kênh",
        "intro_sales": "<b>Dành cho người dùng kinh doanh.</b> Web, sàn TMĐT và cửa hàng trên một màn hình.",
        "intro_pipeline": "<b>Dành cho kỹ sư.</b> Dữ liệu đi từ nguồn vào các bảng phía sau "
                          "góc nhìn kinh doanh như thế nào, theo thời gian thực.",
        "waiting": "Đang chờ pipeline chạy lần đầu… (simulator tạo trước 30 ngày dữ liệu lịch sử)",
        "kpi_note": "Số liệu 30 ngày chỉ tính các ngày đã trọn nên đổi sau nửa đêm. "
                    "Hôm nay và các bảng bên dưới đổi sau mỗi lần pipeline chạy.",
        "live": "Trực tiếp", "status": "cập nhật {time} · đơn mới nhất {fresh} giây trước · {rows} dòng đơn",
        "net_revenue_30d": "Doanh thu thuần · 30 ngày", "wow": "so tuần trước", "today": "Hôm nay",
        "orders_30d": "Số đơn · 30 ngày", "aov": "Giá trị đơn TB", "return_rate": "Tỉ lệ hoàn",
        "multi_channel": "Khách đa kênh", "of_delivered": "trên dòng đã chốt",
        "of_customers": "khách mua từ 2 kênh", "complete_days": "các ngày đã trọn", "per_order": "mỗi đơn", "live_orders": "đang chạy",
        "revenue_by_day": "Doanh thu thuần theo ngày", "revenue_mix": "Tỉ trọng doanh thu",
        "channels_30d": "Theo kênh · 30 ngày", "channel": "Kênh", "net_revenue": "Doanh thu thuần",
        "orders": "Số đơn", "platform_fees": "Phí sàn", "share": "Tỉ trọng",
        "top_products": "Sản phẩm bán chạy", "product": "Sản phẩm", "watchlist": "Sản phẩm hoàn nhiều",
        "watchlist_hint": "Sản phẩm × kênh, ≥ 10 dòng đã chốt, tỉ lệ hoàn ≥ 10%",
        "returned": "Đã hoàn", "delivered": "Đã giao", "no_watch": "Không có sản phẩm nào vượt ngưỡng.",
        "segments": "Phân khúc khách hàng", "customers": "Khách hàng",
        "where_buy": "Khách mua ở kênh nào", "channels_used": "Kênh đã mua",
        "data_quality": "Chất lượng dữ liệu", "reason": "Lý do", "rows_quarantined": "Dòng bị cách ly",
        "runs": "Các lần chạy gần đây", "run": "Lần chạy", "web_rows": "Web", "mkt_rows": "Sàn",
        "pos_rows": "POS", "quarantined": "Bị cách ly", "freshness": "Độ trễ (giây)",
        "duration": "Thời gian (giây)", "date": "Ngày",
        "ch": {"web": "Web", "marketplace": "Sàn TMĐT", "pos": "Cửa hàng"},
        "seg": {"Champions": "Trung thành cao", "Loyal": "Thân thiết", "At risk": "Có nguy cơ rời",
                "New": "Khách mới", "Occasional": "Thỉnh thoảng"},
        "reasons": {"invalid_price": "Giá không hợp lệ", "invalid_quantity": "Số lượng không hợp lệ",
                    "unknown_sku": "SKU không tồn tại", "missing_order_ts": "Thiếu thời gian đặt",
                    "malformed_json": "JSON hỏng", "unknown_status": "Trạng thái lạ"},
    },
}

# Text for the pipeline tab.
TEXT["en"].update({
    "tab_sales": "Sales", "tab_pipeline": "Data pipeline",
    "st_failed": "Last run failed", "run_now": "Run now", "retry": "Retry",
    "run_requested": "Run requested: the pipeline starts within a second",
    "now_running": "running",
    "checkpoint": {"passed": "passed", "running": "running", "failed": "failed", "waiting": "waiting"},
    "loop": "Loop: bronze → silver → gold → sleep {s}s → repeat",
    "history": "Run history", "history_hint": "Last 12 runs, one bar per stage (hover for details)",
    "no_history": "No runs recorded yet.", "start": "Start", "result": "Result",
    "events": "Recent events", "time": "Time", "event": "Event",
    "runs_card": "Runs", "runs_hint": "Last {n}: {ok} passed, {bad} failed",
    "status_col": "Status", "trigger": "Trigger", "stages": "Stages", "timer": "timer",
    "manual_t": "Run now",
    "states": {"passed": "Passed", "failed": "Failed", "running": "Running",
               "interrupted": "Failed (interrupted)"},
    "res": {True: "Passed", False: "Failed"},
    "ev_manual": "started by Run now", "ev_timer": "started by timer",
    "st_waiting": "Waiting", "st_running": "Running", "st_stalled": "Stalled",
    "st_waiting_note": "next run in ~{s}s", "st_running_note": "run {n} in progress",
    "st_stalled_note": "no status update for a while, check make logs",
    "every": "runs every {s}s", "last_run": "Last run", "run_no": "Runs logged",
    "avg_duration": "Avg duration", "freshness_now": "Data freshness",
    "sources": "Sources", "read_last": "read in last run", "bronze": "Bronze", "silver": "Silver",
    "gold": "Gold", "dashboard": "Dashboard", "raw_rows": "raw rows", "appended": "appended",
    "lines": "order lines", "merged": "merged", "quarantined_l": "quarantined",
    "tables_rebuilt": "tables rebuilt", "refresh": "refreshes every 20s",
    "rows_per_run": "Rows read per run", "duration_per_run": "Run duration and freshness",
    "seconds": "seconds", "delta_tables": "Delta tables",
    "delta_hint": "Every write is a new table version: that is what makes time travel possible",
    "layer": "Layer", "table": "Table", "version": "Version", "rows": "Rows",
    "last_op": "Last operation", "last_commit": "Last commit",
})
TEXT["vi"].update({
    "tab_sales": "Doanh số", "tab_pipeline": "Data pipeline",
    "st_failed": "Lần chạy trước lỗi", "run_now": "Chạy ngay", "retry": "Chạy lại",
    "run_requested": "Đã yêu cầu chạy: pipeline sẽ bắt đầu trong khoảng 1 giây",
    "now_running": "đang chạy",
    "checkpoint": {"passed": "passed", "running": "đang chạy", "failed": "failed", "waiting": "chờ"},
    "loop": "Vòng lặp: bronze → silver → gold → nghỉ {s} giây → lặp lại",
    "history": "Lịch sử chạy", "history_hint": "12 lần chạy gần nhất, mỗi bước một thanh (rê chuột để xem)",
    "no_history": "Chưa có lần chạy nào.", "start": "Bắt đầu", "result": "Kết quả",
    "events": "Sự kiện gần đây", "time": "Giờ", "event": "Sự kiện",
    "runs_card": "Các lần chạy", "runs_hint": "{n} lần gần nhất: {ok} passed, {bad} failed",
    "status_col": "Trạng thái", "trigger": "Kích hoạt", "stages": "Các bước", "timer": "lịch",
    "manual_t": "Chạy ngay",
    "states": {"passed": "Passed", "failed": "Failed", "running": "Running",
               "interrupted": "Failed (bị ngắt)"},
    "res": {True: "Passed", False: "Failed"},
    "ev_manual": "chạy bằng nút Chạy ngay", "ev_timer": "chạy theo lịch",
    "st_waiting": "Đang chờ", "st_running": "Đang chạy", "st_stalled": "Bị dừng",
    "st_waiting_note": "lần chạy tới sau ~{s} giây", "st_running_note": "đang chạy lần {n}",
    "st_stalled_note": "lâu rồi không có cập nhật, xem make logs",
    "every": "chạy mỗi {s} giây", "last_run": "Lần chạy cuối", "run_no": "Số lần chạy",
    "avg_duration": "Thời gian TB", "freshness_now": "Độ tươi dữ liệu",
    "sources": "Nguồn", "read_last": "đọc ở lần chạy cuối", "bronze": "Bronze", "silver": "Silver",
    "gold": "Gold", "dashboard": "Dashboard", "raw_rows": "dòng thô", "appended": "thêm mới",
    "lines": "dòng đơn", "merged": "đã merge", "quarantined_l": "bị cách ly",
    "tables_rebuilt": "bảng được dựng lại", "refresh": "làm mới mỗi 20 giây",
    "rows_per_run": "Số dòng đọc mỗi lần chạy", "duration_per_run": "Thời gian chạy và độ tươi",
    "seconds": "giây", "delta_tables": "Các bảng Delta",
    "delta_hint": "Mỗi lần ghi tạo một version mới của bảng: nhờ vậy mới time travel được",
    "layer": "Layer", "table": "Bảng", "version": "Version", "rows": "Số dòng",
    "last_op": "Thao tác cuối", "last_commit": "Commit cuối",
})
# Streamlit strips inline CSS variables, so each colour gets a class instead.
KCLASS = {'#3b82f6': 'k-blue', '#cd7f32': 'k-bronze', '#64748b': 'k-silver', '#eab308': 'k-gold', '#059669': 'k-green', '#10b981': 'k-run', '#dc2626': 'k-red', '#94a3b8': 'k-grey'}
INTERVAL = int(os.environ.get("PIPELINE_INTERVAL_SECONDS", "30"))
CONTROL = os.environ.get("CONTROL_DIR", "./data/control")
DELTA_TABLES = [("bronze", "web_orders"), ("bronze", "marketplace_orders"), ("bronze", "pos_receipts"),
                ("silver", "dim_product"), ("silver", "order_lines"), ("silver", "quarantine"),
                ("gold", "daily_sales"), ("gold", "channel_summary"), ("gold", "product_performance"),
                ("gold", "customer_segments"), ("gold", "quarantine_summary"), ("gold", "pipeline_runs")]

st.set_page_config(page_title="Retail Lakehouse", page_icon="☕", layout="wide")

st.markdown(f"""
<style>
.block-container {{ padding-top: 2rem; max-width: 1280px; }}
h1, h2, h3 {{ color: {INK}; letter-spacing: -0.01em; }}
.card-title {{ font-size: .95rem; font-weight: 650; color: {INK}; margin: 0 0 .1rem; }}
.card-hint {{ font-size: .78rem; color: {MUTED}; margin: 0 0 .4rem; }}
.kpi {{ background: #fff; border: 1px solid #e6eaf0; border-radius: 14px; padding: .9rem 1rem;
        box-shadow: 0 1px 2px rgba(15, 23, 42, .04); height: 118px; overflow: hidden; }}
.kpi .label, .kpi .note {{ white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.kpi .label {{ font-size: .78rem; color: {MUTED}; font-weight: 500; }}
.kpi .value {{ font-size: 1.6rem; font-weight: 700; color: {INK}; margin: .15rem 0; }}
.kpi .note {{ font-size: .75rem; color: {MUTED}; }}
.chip {{ display: inline-block; padding: .05rem .45rem; border-radius: 999px; font-weight: 600; }}
.up {{ background: #dcfce7; color: #166534; }} .down {{ background: #fee2e2; color: #991b1b; }}
.live {{ display: inline-flex; align-items: center; gap: .35rem; font-size: .8rem; color: {MUTED}; }}
.live .dot {{ width: .5rem; height: .5rem; border-radius: 50%; background: #10b981;
              box-shadow: 0 0 0 3px rgba(16, 185, 129, .2); }}
.intro {{ font-size: .9rem; color: {MUTED}; margin: .3rem 0 .8rem; }}
.intro b {{ color: {INK}; }}
.header-sub {{ color: {MUTED}; margin-top: -.6rem; }}
/* pipeline flow */
.k-blue {{ --c: #3b82f6; }} .k-bronze {{ --c: #cd7f32; }} .k-silver {{ --c: #64748b; }} .k-gold {{ --c: #eab308; }} .k-green {{ --c: #059669; }} .k-run {{ --c: #10b981; }} .k-red {{ --c: #dc2626; }} .k-grey {{ --c: #94a3b8; }}
.flow {{ display: flex; align-items: stretch; gap: .4rem; }}
.stage {{ flex: 1; background: #fff; border: 1px solid #e6eaf0; border-top: 4px solid var(--c);
          border-radius: 14px; padding: .8rem .9rem; min-width: 0; transition: opacity .3s; }}
.stage .name {{ display: flex; align-items: center; gap: .4rem; font-size: .72rem; font-weight: 700;
                letter-spacing: .06em; text-transform: uppercase; color: {INK}; }}
.stage .big {{ font-size: 1.35rem; font-weight: 700; color: {INK}; margin: .2rem 0 .1rem; }}
.stage .sub {{ font-size: .75rem; color: {MUTED}; line-height: 1.5; white-space: nowrap;
               overflow: hidden; text-overflow: ellipsis; }}
.badge {{ margin-left: auto; padding: .05rem .45rem; border-radius: 999px; font-size: .62rem;
          letter-spacing: 0; text-transform: none; color: var(--c); background: var(--bg); }}
.s-passed  {{ --c: #16a34a; --bg: #dcfce7; }}
.s-running {{ --c: #16a34a; --bg: #dcfce7; opacity: .55; animation: breathe 1.4s ease-in-out infinite; }}
.s-failed  {{ --c: #dc2626; --bg: #fee2e2; border-color: #fecaca; }}
.s-waiting {{ --c: #cbd5e1; --bg: #f1f5f9; }}
.s-waiting .badge {{ color: {MUTED}; }}
@keyframes breathe {{ 50% {{ opacity: .9; }} }}
.arrow {{ align-self: center; width: 28px; height: 3px; flex: none; border-radius: 2px; background: #e2e8f0; }}
.arrow.a-passed {{ background: #16a34a; }}
.arrow.a-failed {{ background: #dc2626; }}
.arrow.a-running {{ background: repeating-linear-gradient(90deg, #16a34a 0 6px, transparent 6px 10px);
                    background-size: 20px 3px; animation: flow .6s linear infinite; opacity: .6; }}
@keyframes flow {{ from {{ background-position: 0 0; }} to {{ background-position: 20px 0; }} }}
.loop {{ font-size: .78rem; color: {MUTED}; margin: .5rem 0 1rem; text-align: center; }}
button[data-testid="stBaseButton-primary"] {{ background: {INK}; border-color: {INK}; }}
button[data-testid="stBaseButton-primary"]:hover {{ background: #1e293b; border-color: #1e293b; }}
/* navigation between the two dashboards */
div[data-testid="stPageLink"] a {{
  justify-content: center; padding: .45rem 1.1rem; border: 1px solid #cbd5e1; border-radius: 10px;
  background: #fff;
}}
div[data-testid="stPageLink"] a p {{ font-size: .95rem; font-weight: 600; color: #475569; }}
div[data-testid="stPageLink"] a[disabled], div[data-testid="stPageLink"] a[aria-disabled="true"] {{
  background: {INK}; border-color: {INK}; opacity: 1;
}}
div[data-testid="stPageLink"] a[disabled] *, div[data-testid="stPageLink"] a[aria-disabled="true"] * {{
  color: #fff !important;
}}
.state {{ display: inline-flex; align-items: center; gap: .5rem; font-size: .95rem; color: {MUTED}; }}
.state b {{ color: {INK}; }}
.state .dot {{ width: .6rem; height: .6rem; border-radius: 50%; background: var(--c);
               box-shadow: 0 0 0 4px color-mix(in srgb, var(--c) 20%, transparent); }}
/* language pill */
div[data-testid="stButtonGroup"] {{ justify-content: flex-end; }}
div[data-testid="stButtonGroup"] button {{
  min-width: 2.4rem; min-height: 1.6rem; padding: .05rem .6rem; font-weight: 600;
  border-color: #cbd5e1; color: #475569; background: #fff;
}}
div[data-testid="stButtonGroup"] button p {{ font-size: .75rem; }}
div[data-testid="stButtonGroup"] button[data-testid$="Active"] {{
  background: {INK}; border-color: {INK}; color: #fff;
}}
</style>
""", unsafe_allow_html=True)


def load(name: str) -> pd.DataFrame | None:
    try:
        return DeltaTable(f"{LAKE}/gold/{name}").to_pandas()
    except Exception:  # table not created yet
        return None


def vnd(x: float) -> str:
    if abs(x) >= 1e9:
        return f"₫{x / 1e9:,.2f}B"
    if abs(x) >= 1e6:
        return f"₫{x / 1e6:,.1f}M"
    if abs(x) >= 1e3:
        return f"₫{x / 1e3:,.0f}K"
    return f"₫{x:,.0f}"


def kpi(col, label: str, value: str, note: str = "") -> None:
    col.markdown(f"<div class='kpi'><div class='label'>{label}</div>"
                 f"<div class='value'>{value}</div><div class='note'>{note}</div></div>",
                 unsafe_allow_html=True)


def card_title(title: str, hint: str = "") -> None:
    st.markdown(f"<p class='card-title'>{title}</p>"
                + (f"<p class='card-hint'>{hint}</p>" if hint else ""), unsafe_allow_html=True)


def style(chart: alt.Chart, height: int) -> alt.Chart:
    """One clean look for every chart."""
    return (chart.properties(height=height, background="transparent")
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor=MUTED, titleColor=MUTED, gridColor=GRID, domain=False,
                            tickColor=GRID, labelFontSize=11, titleFontSize=11)
            .configure_legend(orient="top", title=None, labelColor=MUTED, symbolType="circle",
                              labelFontSize=11))


@st.fragment(run_every="20s")
def dashboard(lang: str) -> None:
    t = TEXT[lang]
    ch = t["ch"]
    st.markdown(f"<p class='intro'>{t['intro_sales']}</p>", unsafe_allow_html=True)
    channel_scale = alt.Scale(domain=[ch[c] for c in CHANNELS], range=CHANNEL_COLOR)

    runs = load("pipeline_runs")
    daily = load("daily_sales")
    if runs is None or daily is None or daily.empty:
        st.info(t["waiting"])
        return

    last_run = runs.sort_values("run_ts").iloc[-1]
    run_time = pd.Timestamp(last_run["run_ts"]).tz_convert(TZ)
    status = t["status"].format(time=f"{run_time:%H:%M:%S}",
                                fresh=f"{max(last_run['freshness_seconds'], 0):,.0f}",
                                rows=f"{int(last_run['silver_rows']):,}")
    st.markdown(f"<div class='live'><span class='dot'></span><b>{t['live']}</b> · {status}</div>"
                f"<p class='card-hint' style='margin-top:.3rem'>{t['kpi_note']}</p>", unsafe_allow_html=True)

    # ---------- KPIs ----------
    # Today is still in progress: trends and comparisons use complete days only.
    daily["order_date"] = pd.to_datetime(daily["order_date"])
    daily["channel_label"] = daily["channel"].map(ch)
    today = pd.Timestamp.now(tz=TZ).normalize().tz_localize(None)
    days_ago = (today - daily["order_date"]).dt.days
    last30 = daily[(days_ago >= 1) & (days_ago <= 30)]
    this_week = daily[(days_ago >= 1) & (days_ago <= 7)]["net_revenue"].sum()
    prev_week = daily[(days_ago >= 8) & (days_ago <= 14)]["net_revenue"].sum()
    today_rows = daily[days_ago == 0]

    channels = load("channel_summary")
    customers = load("customer_segments")
    revenue, orders = last30["net_revenue"].sum(), last30["orders"].sum()
    delivered, returned = channels["delivered_lines"].sum(), channels["returned_lines"].sum()
    has_customers = customers is not None and len(customers) > 0
    cross = (customers["channel_count"] >= 2).mean() if has_customers else 0

    if prev_week:
        change = this_week / prev_week - 1
        trend = (f"<span class='chip {'up' if change >= 0 else 'down'}'>"
                 f"{'▲' if change >= 0 else '▼'} {abs(change):.0%}</span> {t['wow']}")
    else:
        trend = ""
    k = st.columns(6)
    kpi(k[0], t["net_revenue_30d"], vnd(revenue), trend)
    kpi(k[1], t["today"], vnd(today_rows["net_revenue"].sum()),
        f"{int(today_rows['orders'].sum()):,} {t['orders'].lower()} · {t['live_orders']}")
    kpi(k[2], t["orders_30d"], f"{orders:,}", t["complete_days"])
    kpi(k[3], t["aov"], vnd(revenue / orders if orders else 0), t["per_order"])
    kpi(k[4], t["return_rate"], f"{returned / max(delivered + returned, 1):.1%}", t["of_delivered"])
    kpi(k[5], t["multi_channel"], f"{cross:.0%}", t["of_customers"])
    st.write("")

    # ---------- revenue trend & mix ----------
    left, right = st.columns(2)
    with left, st.container(border=True, height=400):
        card_title(t["revenue_by_day"])
        chart = alt.Chart(last30).mark_area(opacity=0.9, interpolate="monotone").encode(
            x=alt.X("order_date:T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
            y=alt.Y("sum(net_revenue):Q", title=None, stack=True, axis=alt.Axis(format="~s")),
            color=alt.Color("channel_label:N", scale=channel_scale),
            order=alt.Order("channel:N"),
            tooltip=[alt.Tooltip("order_date:T", title=t["date"], format="%d %b"),
                     alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title=t["net_revenue"])],
        )
        st.altair_chart(style(chart, 280), use_container_width=True)
    with right, st.container(border=True, height=400):
        card_title(t["revenue_mix"], t["channels_30d"])
        # Same window as the KPI: the last 30 complete days.
        mix = last30.groupby("channel_label", as_index=False)["net_revenue"].sum()
        donut = alt.Chart(mix).mark_arc(innerRadius=62, outerRadius=100, cornerRadius=3).encode(
            theta=alt.Theta("net_revenue:Q"),
            color=alt.Color("channel_label:N", scale=channel_scale),
            tooltip=[alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("net_revenue:Q", format=",.0f", title=t["net_revenue"])],
        )
        total = alt.Chart(pd.DataFrame({"v": [vnd(mix["net_revenue"].sum())]})).mark_text(
            fontSize=18, fontWeight="bold", color=INK).encode(text="v:N")
        st.altair_chart(style(donut + total, 260), use_container_width=True)

    # ---------- channels & watchlist ----------
    products = load("product_performance")
    products["channel_label"] = products["channel"].map(ch)
    if lang == "vi":
        products["name"] = products["sku"].map(PRODUCT_VI).fillna(products["name"])

    left, right = st.columns(2)
    with left, st.container(border=True, height=270):
        card_title(t["channels_30d"])
        table = pd.DataFrame({
            t["channel"]: channels["channel"].map(ch),
            t["net_revenue"]: channels["net_revenue"].map(vnd),
            t["orders"]: channels["orders"],
            t["aov"]: channels["aov"].map(vnd),
            t["return_rate"]: channels["return_rate"] * 100,
        })
        st.dataframe(table, hide_index=True, use_container_width=True, column_config={
            t["orders"]: st.column_config.NumberColumn(format="%d"),
            t["return_rate"]: st.column_config.ProgressColumn(format="%.1f%%", min_value=0,
                                                              max_value=20),
        })
    with right, st.container(border=True, height=270):
        card_title(t["watchlist"], t["watchlist_hint"])
        watch = products[(products["delivered_lines"] + products["returned_lines"] >= 10)
                         & (products["return_rate"] >= 0.10)].sort_values("return_rate", ascending=False)
        if watch.empty:
            st.success(t["no_watch"])
        else:
            st.dataframe(pd.DataFrame({
                t["product"]: watch["name"],
                t["channel"]: watch["channel_label"],
                t["returned"]: watch["returned_lines"],
                t["return_rate"]: watch["return_rate"] * 100,
            }), hide_index=True, use_container_width=True, column_config={
                t["return_rate"]: st.column_config.ProgressColumn(format="%.1f%%", min_value=0,
                                                                  max_value=30),
            })

    # ---------- products & customers ----------
    left, right = st.columns(2)
    with left, st.container(border=True, height=470):
        card_title(t["top_products"], t["net_revenue"])
        top = products.groupby("name")["net_revenue"].sum().nlargest(8).index
        chart = alt.Chart(products[products["name"].isin(top)]).mark_bar(
            cornerRadiusEnd=3, height=16).encode(
            y=alt.Y("name:N", sort="-x", title=None, axis=alt.Axis(grid=False)),
            x=alt.X("sum(net_revenue):Q", title=None, axis=alt.Axis(format="~s")),
            color=alt.Color("channel_label:N", scale=channel_scale),
            order=alt.Order("channel:N"),
            tooltip=[alt.Tooltip("name:N", title=t["product"]),
                     alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title=t["net_revenue"])],
        )
        st.altair_chart(style(chart, 360), use_container_width=True)
    with right, st.container(border=True, height=470):
        card_title(t["segments"])
        if has_customers:
            seg = (customers.groupby("segment")
                   .agg(customers=("customer_key", "count"), revenue=("net_revenue", "sum"))
                   .reset_index())
            seg["label"] = seg["segment"].map(t["seg"])
            bars = alt.Chart(seg).mark_bar(cornerRadiusEnd=3, height=18, color="#6366f1").encode(
                y=alt.Y("label:N", sort=[t["seg"][s] for s in SEGMENTS], title=None,
                        axis=alt.Axis(grid=False)),
                x=alt.X("customers:Q", title=None),
                tooltip=[alt.Tooltip("label:N", title=t["segments"]),
                         alt.Tooltip("customers:Q", title=t["customers"]),
                         alt.Tooltip("revenue:Q", format=",.0f", title=t["net_revenue"])],
            )
            labels = bars.mark_text(align="left", dx=4, color=MUTED, fontSize=11).encode(
                text="customers:Q")
            st.altair_chart(style(bars + labels, 170), use_container_width=True)

            card_title(t["where_buy"])
            buy = customers["channels"].value_counts().reset_index()
            buy.columns = ["channels", "customers"]
            st.dataframe(pd.DataFrame({
                t["channels_used"]: buy["channels"].map(
                    lambda s: " + ".join(ch[c] for c in s.split(","))),
                t["customers"]: buy["customers"],
            }), hide_index=True, use_container_width=True, height=180)


@st.cache_data(ttl=10)
def delta_tables() -> list[dict]:
    out = []
    for layer, name in DELTA_TABLES:
        try:
            dt = DeltaTable(f"{LAKE}/{layer}/{name}")
        except Exception:  # table not created yet
            continue
        last = dt.history(1)[0]
        out.append({"layer": layer, "table": name, "version": dt.version(),
                    "rows": dt.to_pyarrow_dataset().count_rows(), "op": last.get("operation", ""),
                    "ts": pd.to_datetime(last.get("timestamp"), unit="ms", utc=True).tz_convert(TZ)})
    return out


def read_status() -> dict:
    try:
        with open(f"{CONTROL}/status.json") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def read_history(limit: int = 400) -> pd.DataFrame:
    try:
        with open(f"{CONTROL}/history.jsonl") as f:
            lines = f.readlines()[-limit:]
    except OSError:
        return pd.DataFrame()
    df = pd.DataFrame([json.loads(x) for x in lines if x.strip()])
    for col in ["start", "end"]:
        df[col] = pd.to_datetime(df[col], utc=True).dt.tz_convert(TZ)
    return df


def ts(value: str) -> pd.Timestamp:
    return pd.Timestamp(value).tz_convert(TZ)


def stage_box(name: str, state: str, label: str, big: str, subs: list[str]) -> str:
    """A checkpoint: its colour says only its state (passed, running, failed, waiting)."""
    lines = "".join(f"<div class='sub'>{x}</div>" for x in subs)
    return (f"<div class='stage s-{state}'><div class='name'>{name}<span class='badge'>{label}</span></div>"
            f"<div class='big'>{big}</div>{lines}</div>")


def summarize_runs(history: pd.DataFrame, status: dict, now: pd.Timestamp) -> pd.DataFrame:
    """One row per run, built from the stage history."""
    current = status.get("run_no") if status.get("state") == "running" else None
    rows = []
    for run_no, g in history.groupby("run_no"):
        stages = g[g["stage"].isin(["bronze", "silver", "gold"])]
        trigger = g[g["stage"] == "trigger"]
        manual = bool(trigger["manual"].fillna(False).any()) if "manual" in g else False
        done = {r["stage"]: r["ok"] for _, r in stages.iterrows()}
        if run_no == current:
            done[status["stage"]] = None  # still running
            start = ts(status["run_started"])
            end = now
        elif stages.empty:
            continue
        else:
            start, end = stages["start"].min(), stages["end"].max()
        if any(v is False for v in done.values()):
            state = "failed"
        elif run_no == current:
            state = "running"
        elif done.get("gold") is True:
            state = "passed"
        else:
            state = "interrupted"
        rows.append({"run_no": run_no, "state": state, "manual": manual, "start": start,
                     "seconds": (end - start).total_seconds(), "stages": done})
    return pd.DataFrame(rows)


@st.fragment(run_every="2s")
def pipeline_view(lang: str) -> None:
    t = TEXT[lang]
    ch = t["ch"]
    st.markdown(f"<p class='intro'>{t['intro_pipeline']}</p>", unsafe_allow_html=True)
    status = read_status()
    runs = load("pipeline_runs")
    if not status or runs is None or runs.empty:
        st.info(t["waiting"])
        return
    runs = runs.sort_values("run_ts").reset_index(drop=True)
    runs["run_ts"] = pd.to_datetime(runs["run_ts"]).dt.tz_convert(TZ)
    last = runs.iloc[-1]
    now = pd.Timestamp.now(tz=TZ)

    # ---------- state + run button ----------
    state = status.get("state", "")
    running_stage = status.get("stage") if state == "running" else None
    if state == "running":
        elapsed = (now - ts(status["stage_started"])).total_seconds()
        color, label = "#10b981", t["st_running"]
        note = t["st_running_note"].format(n=status["run_no"]) + f" · {running_stage} {elapsed:.0f}s"
    elif state == "sleeping":
        left_s = max((ts(status["next_run_at"]) - now).total_seconds(), 0)
        color, label = ("#dc2626", t["st_failed"]) if status.get("failed") else ("#3b82f6", t["st_waiting"])
        note = t["st_waiting_note"].format(s=f"{left_s:.0f}")
    else:
        color, label, note = "#94a3b8", state.capitalize(), ""
    if (now - ts(status["updated_at"])).total_seconds() > max(INTERVAL * 3, 300):
        color, label, note = "#dc2626", t["st_stalled"], t["st_stalled_note"]

    head, button_col = st.columns([4, 1], vertical_alignment="center")
    head.markdown(f"<div class='state {KCLASS[color]}'><span class='dot'></span><b>{label}</b>"
                  f" · {note} · {t['every'].format(s=INTERVAL)}</div>", unsafe_allow_html=True)
    can_run = state == "sleeping"
    if button_col.button(t["retry"] if status.get("failed") else t["run_now"], disabled=not can_run,
                         type="primary", use_container_width=True, icon=":material/play_arrow:"):
        open(f"{CONTROL}/run_now", "w").close()
        st.toast(t["run_requested"])
    st.write("")

    # ---------- flow: one checkpoint per layer ----------
    history = read_history()
    order = ["bronze", "silver", "gold"]
    if running_stage:
        pos = order.index(running_stage)
        states = {s: "passed" if i < pos else "running" if i == pos else "waiting" for i, s in enumerate(order)}
    else:
        failed_stage = None
        if status.get("failed") and not history.empty:
            last_run = history[history["run_no"] == history["run_no"].max()]
            bad = last_run[last_run["ok"] == False]  # noqa: E712
            failed_stage = bad["stage"].iloc[-1] if len(bad) else None
        pos = order.index(failed_stage) if failed_stage in order else len(order)
        states = {s: "passed" if i < pos else "failed" if i == pos else "waiting" for i, s in enumerate(order)}
    states["sources"] = states["bronze"]
    states["dashboard"] = "passed" if states["gold"] == "passed" else "waiting"
    label = t["checkpoint"]
    tables = delta_tables()
    bronze_rows = sum(x["rows"] for x in tables if x["layer"] == "bronze")
    read = int(last["rows_web"] + last["rows_marketplace"] + last["rows_pos"])
    gold_tables = sum(1 for x in tables if x["layer"] == "gold")
    keys = ["sources", "bronze", "silver", "gold", "dashboard"]
    boxes = [
        stage_box(t["sources"], states["sources"], label[states["sources"]], f"+{read:,}",
                  [t["read_last"], f"{ch['web']} {int(last['rows_web'])} · {ch['marketplace']} "
                   f"{int(last['rows_marketplace'])} · {ch['pos']} {int(last['rows_pos'])}"]),
        stage_box(t["bronze"], states["bronze"], label[states["bronze"]], f"{bronze_rows:,}",
                  [t["raw_rows"], f"+{read:,} {t['appended']}"]),
        stage_box(t["silver"], states["silver"], label[states["silver"]], f"{int(last['silver_rows']):,}",
                  [t["lines"], f"{int(last['merged'])} {t['merged']} · {int(last['quarantined'])} "
                   f"{t['quarantined_l']}"]),
        stage_box(t["gold"], states["gold"], label[states["gold"]], f"{gold_tables}",
                  [t["tables_rebuilt"], f"{t['freshness_now'].lower()} {max(last['freshness_seconds'], 0):.0f}s"]),
        stage_box(t["dashboard"], states["dashboard"], label[states["dashboard"]], "Streamlit",
                  [t["refresh"], "delta-rs"]),
    ]
    # The link after a checkpoint takes the colour of what comes next: green once passed.
    html = boxes[0]
    for i in range(1, len(boxes)):
        html += f"<div class='arrow a-{states[keys[i]]}'></div>" + boxes[i]
    st.markdown(f"<div class='flow'>{html}</div>"
                f"<p class='loop'>{t['loop'].format(s=INTERVAL)}</p>", unsafe_allow_html=True)

    # ---------- run history: one row per run, one colour per stage ----------
    with st.container(border=True):
        card_title(t["history"], t["history_hint"])
        if history.empty:
            st.caption(t["no_history"])
        else:
            stages = history[history["stage"].isin(["bronze", "silver", "gold"])].copy()
            if running_stage:  # draw the stage that is still running, up to now
                stages = pd.concat([stages, pd.DataFrame([{
                    "run_no": status["run_no"], "stage": running_stage,
                    "start": ts(status["stage_started"]), "end": now, "ok": True}])])
            keep = sorted(stages["run_no"].unique())[-12:]
            stages = stages[stages["run_no"].isin(keep)]
            stages["seconds"] = (stages["end"] - stages["start"]).dt.total_seconds().round(1)
            stages["run"] = stages["run_no"].map(lambda n: f"#{n}")
            stages["result"] = stages["ok"].map({True: "ok", False: "failed"})
            gantt = alt.Chart(stages).mark_bar(cornerRadius=3, height=14).encode(
                x=alt.X("start:T", title=None, axis=alt.Axis(format="%H:%M:%S", tickCount=8, labelOverlap=True)),
                x2="end:T",
                y=alt.Y("run:N", sort=alt.SortField("run_no", order="descending"), title=None),
                color=alt.Color("stage:N", scale=alt.Scale(domain=["bronze", "silver", "gold"],
                                                          range=["#cd7f32", "#a3adbd", "#eab308"])),
                stroke=alt.condition("datum.ok == false", alt.value("#dc2626"), alt.value(None)),
                strokeWidth=alt.value(2),
                tooltip=[alt.Tooltip("run:N", title=t["run"]), alt.Tooltip("stage:N", title="Stage"),
                         alt.Tooltip("start:T", format="%H:%M:%S", title=t["start"]),
                         alt.Tooltip("seconds:Q", title=t["seconds"]),
                         alt.Tooltip("result:N", title=t["result"])],
            )
            st.altair_chart(style(gantt, 300), use_container_width=True)

    # ---------- runs + rows per run ----------
    left, right = st.columns(2)
    with left, st.container(border=True, height=420):
        summary = summarize_runs(history, status, now) if not history.empty else pd.DataFrame()
        if summary.empty:
            card_title(t["runs_card"])
        else:
            window = summary.tail(20)
            counts = window["state"].value_counts()
            card_title(t["runs_card"], t["runs_hint"].format(
                n=len(window), ok=counts.get("passed", 0),
                bad=counts.get("failed", 0) + counts.get("interrupted", 0)))
            show = summary.tail(10).iloc[::-1]
            st.dataframe(pd.DataFrame({
                t["run"]: show["run_no"].map(lambda n: f"#{n}"),
                t["status_col"]: show["state"].map(t["states"]),
                t["trigger"]: show["manual"].map({True: t["manual_t"], False: t["timer"]}),
                t["start"]: show["start"].dt.strftime("%H:%M:%S"),
                t["duration"]: show["seconds"].round(1),
            }), hide_index=True, use_container_width=True, height=325)
    with right, st.container(border=True, height=420):
        card_title(t["rows_per_run"])
        recent = runs.tail(30).melt(id_vars="run_ts", value_vars=["rows_web", "rows_marketplace", "rows_pos"],
                                    var_name="channel", value_name="rows")
        recent["channel_label"] = recent["channel"].map(
            {"rows_web": ch["web"], "rows_marketplace": ch["marketplace"], "rows_pos": ch["pos"]})
        chart = alt.Chart(recent).mark_bar(size=7).encode(
            x=alt.X("run_ts:T", title=None, axis=alt.Axis(format="%H:%M", grid=False)),
            y=alt.Y("sum(rows):Q", title=None),
            color=alt.Color("channel_label:N", scale=alt.Scale(domain=[ch[c] for c in CHANNELS],
                                                                range=CHANNEL_COLOR)),
            tooltip=[alt.Tooltip("run_ts:T", title=t["run"], format="%H:%M:%S"),
                     alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("sum(rows):Q", title=t["rows"])],
        )
        st.altair_chart(style(chart, 320), use_container_width=True)
    # ---------- data quality + Delta tables ----------
    left, right = st.columns(2)
    with left, st.container(border=True, height=540):
        card_title(t["data_quality"], t["rows_quarantined"])
        q = load("quarantine_summary")
        if q is not None and len(q):
            q = q.assign(channel_label=q["channel"].map(ch),
                         reason_label=q["reason"].map(lambda r: t["reasons"].get(r, r)))
            chart = alt.Chart(q).mark_bar(cornerRadiusEnd=3, height=16).encode(
                y=alt.Y("reason_label:N", sort="-x", title=None, axis=alt.Axis(grid=False)),
                x=alt.X("sum(rows):Q", title=None),
                color=alt.Color("channel_label:N", scale=alt.Scale(domain=[ch[c] for c in CHANNELS],
                                                                    range=CHANNEL_COLOR)),
                tooltip=[alt.Tooltip("reason_label:N", title=t["reason"]),
                         alt.Tooltip("channel_label:N", title=t["channel"]),
                         alt.Tooltip("sum(rows):Q", title=t["rows_quarantined"])],
            )
            st.altair_chart(style(chart, 400), use_container_width=True)
    with right, st.container(border=True, height=540):
        card_title(t["delta_tables"], t["delta_hint"])
        st.dataframe(pd.DataFrame({
            t["layer"]: [x["layer"] for x in tables],
            t["table"]: [x["table"] for x in tables],
            t["version"]: [x["version"] for x in tables],
            t["rows"]: [x["rows"] for x in tables],
            t["last_op"]: [x["op"] for x in tables],
            t["last_commit"]: [f"{x['ts']:%H:%M:%S}" for x in tables],
        }), hide_index=True, use_container_width=True, height=458)


def keep_language() -> None:
    """Clicking the active half deselects it; put the last choice back instead."""
    if st.session_state["lang_pick"] is None:
        st.session_state["lang_pick"] = st.session_state["lang_last"]
    st.session_state["lang_last"] = st.session_state["lang_pick"]


title_col, lang_col = st.columns([5, 1], vertical_alignment="center")
with lang_col:
    # Two-half pill "EN | VI", English by default.
    st.session_state.setdefault("lang_last", "en")
    st.session_state.setdefault("lang_pick", "en")
    lang = st.segmented_control("Language", ["en", "vi"], key="lang_pick",
                                format_func=str.upper, label_visibility="collapsed",
                                on_change=keep_language) or st.session_state["lang_last"]
with title_col:
    st.title("☕ Retail Lakehouse")
    st.markdown(f"<p class='header-sub'>{TEXT[lang]['subtitle']}</p>", unsafe_allow_html=True)

# Two dashboards with their own URLs: /sales for business users, /pipeline for engineers.
sales_page = st.Page(lambda: dashboard(lang), title=TEXT[lang]["tab_sales"], icon=":material/bar_chart:",
                     url_path="sales", default=True)
pipeline_page = st.Page(lambda: pipeline_view(lang), title=TEXT[lang]["tab_pipeline"],
                        icon=":material/account_tree:", url_path="pipeline")
current = st.navigation([sales_page, pipeline_page], position="hidden")
nav = st.columns([1, 1, 5])
for col, page in zip(nav, [sales_page, pipeline_page]):
    # The current page is shown as the selected (dark) button.
    col.page_link(page, disabled=page.url_path == current.url_path, use_container_width=True)
current.run()
