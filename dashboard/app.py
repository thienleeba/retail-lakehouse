"""Sales dashboard on top of the gold Delta tables (read with delta-rs, no Spark)."""

from __future__ import annotations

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
        "subtitle": "Web store, marketplace and retail stores in one view",
        "waiting": "Waiting for the first pipeline run… (the simulator back-fills 30 days of history first)",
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
        "subtitle": "Web, sàn thương mại điện tử và cửa hàng trên một màn hình",
        "waiting": "Đang chờ pipeline chạy lần đầu… (simulator tạo trước 30 ngày dữ liệu lịch sử)",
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
.header-sub {{ color: {MUTED}; margin-top: -.6rem; }}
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
    channel_scale = alt.Scale(domain=[ch[c] for c in CHANNELS], range=CHANNEL_COLOR)

    runs = load("pipeline_runs")
    daily = load("daily_sales")
    if runs is None or daily is None or daily.empty:
        st.info(t["waiting"])
        return

    last_run = runs.sort_values("run_ts").iloc[-1]
    run_time = pd.Timestamp(last_run["run_ts"]).tz_convert(TZ)
    status = t["status"].format(time=f"{run_time:%H:%M:%S}",
                                fresh=f"{last_run['freshness_seconds']:,.0f}",
                                rows=f"{int(last_run['silver_rows']):,}")
    st.markdown(f"<div class='live'><span class='dot'></span><b>{t['live']}</b> · {status}</div>",
                unsafe_allow_html=True)
    st.write("")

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

    # ---------- data quality ----------
    left, right = st.columns(2)
    with left, st.container(border=True, height=320):
        card_title(t["data_quality"], t["rows_quarantined"])
        q = load("quarantine_summary")
        if q is not None and len(q):
            q = q.assign(channel_label=q["channel"].map(ch),
                         reason_label=q["reason"].map(lambda r: t["reasons"].get(r, r)))
            chart = alt.Chart(q).mark_bar(cornerRadiusEnd=3, height=14).encode(
                y=alt.Y("reason_label:N", sort="-x", title=None, axis=alt.Axis(grid=False)),
                x=alt.X("sum(rows):Q", title=None),
                color=alt.Color("channel_label:N", scale=channel_scale),
                tooltip=[alt.Tooltip("reason_label:N", title=t["reason"]),
                         alt.Tooltip("channel_label:N", title=t["channel"]),
                         alt.Tooltip("sum(rows):Q", title=t["rows_quarantined"])],
            )
            st.altair_chart(style(chart, 200), use_container_width=True)
    with right, st.container(border=True, height=320):
        card_title(t["runs"])
        recent = runs.sort_values("run_ts", ascending=False).head(5)
        st.dataframe(pd.DataFrame({
            t["run"]: pd.to_datetime(recent["run_ts"]).dt.tz_convert(TZ).dt.strftime("%H:%M:%S"),
            t["web_rows"]: recent["rows_web"],
            t["mkt_rows"]: recent["rows_marketplace"],
            t["pos_rows"]: recent["rows_pos"],
            t["quarantined"]: recent["quarantined"],
            t["freshness"]: recent["freshness_seconds"].round(1),
        }), hide_index=True, use_container_width=True)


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
dashboard(lang)
