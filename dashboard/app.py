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
CHANNEL_COLOR = ["#2563eb", "#f97316", "#16a34a"]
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
        "subtitle": "One view of sales from the web store, the marketplace and retail stores.",
        "waiting": "Waiting for the first pipeline run… (the simulator back-fills 30 days of history first)",
        "status": "Last pipeline run {time} · newest order {fresh}s old · {rows} order lines in silver",
        "net_revenue_30d": "Net revenue (30d)", "wow": "WoW", "today": "Today so far",
        "orders_30d": "Orders (30d)", "aov": "Avg order value", "return_rate": "Return rate",
        "multi_channel": "Multi-channel customers",
        "revenue_by_day": "Net revenue by day", "channels_30d": "Channels (30d)",
        "channel": "Channel", "net_revenue": "Net revenue", "orders": "Orders",
        "platform_fees": "Platform fees", "top_products": "Top products by net revenue",
        "product": "Product", "watchlist": "Return-rate watchlist",
        "watchlist_hint": "Product × channel with at least 10 settled lines and return rate ≥ 10%",
        "returned": "Returned", "delivered": "Delivered", "no_watch": "No product above the threshold.",
        "segments": "Customer segments", "customers": "Customers",
        "where_buy": "Where customers buy", "channels_used": "Channels used",
        "data_quality": "Data quality", "reason": "Reason", "rows_quarantined": "Rows quarantined",
        "run": "Run", "web_rows": "Web rows", "mkt_rows": "Marketplace rows", "pos_rows": "POS rows",
        "quarantined": "Quarantined", "freshness": "Freshness (s)", "duration": "Duration (s)",
        "date": "Date",
        "ch": {"web": "Web store", "marketplace": "Marketplace", "pos": "Retail stores"},
        "seg": {s: s for s in SEGMENTS},
        "reasons": {"invalid_price": "Invalid price", "invalid_quantity": "Invalid quantity",
                    "unknown_sku": "Unknown SKU", "missing_order_ts": "Missing order time",
                    "malformed_json": "Malformed JSON", "unknown_status": "Unknown status"},
    },
    "vi": {
        "subtitle": "Một màn hình cho doanh số từ web, sàn thương mại điện tử và cửa hàng.",
        "waiting": "Đang chờ pipeline chạy lần đầu… (simulator tạo trước 30 ngày dữ liệu lịch sử)",
        "status": "Pipeline chạy lúc {time} · đơn mới nhất cách đây {fresh} giây · {rows} dòng đơn trong silver",
        "net_revenue_30d": "Doanh thu thuần (30 ngày)", "wow": "so tuần trước", "today": "Hôm nay",
        "orders_30d": "Số đơn (30 ngày)", "aov": "Giá trị đơn TB", "return_rate": "Tỉ lệ hoàn",
        "multi_channel": "Khách mua đa kênh",
        "revenue_by_day": "Doanh thu thuần theo ngày", "channels_30d": "Theo kênh (30 ngày)",
        "channel": "Kênh", "net_revenue": "Doanh thu thuần", "orders": "Số đơn",
        "platform_fees": "Phí sàn", "top_products": "Sản phẩm doanh thu cao nhất",
        "product": "Sản phẩm", "watchlist": "Sản phẩm hoàn hàng nhiều",
        "watchlist_hint": "Sản phẩm × kênh có ít nhất 10 dòng đã chốt và tỉ lệ hoàn ≥ 10%",
        "returned": "Đã hoàn", "delivered": "Đã giao", "no_watch": "Không có sản phẩm nào vượt ngưỡng.",
        "segments": "Phân khúc khách hàng", "customers": "Khách hàng",
        "where_buy": "Khách mua ở kênh nào", "channels_used": "Kênh đã mua",
        "data_quality": "Chất lượng dữ liệu", "reason": "Lý do", "rows_quarantined": "Dòng bị cách ly",
        "run": "Lần chạy", "web_rows": "Dòng web", "mkt_rows": "Dòng sàn", "pos_rows": "Dòng POS",
        "quarantined": "Bị cách ly", "freshness": "Độ trễ (giây)", "duration": "Thời gian (giây)",
        "date": "Ngày",
        "ch": {"web": "Web", "marketplace": "Sàn TMĐT", "pos": "Cửa hàng"},
        "seg": {"Champions": "Trung thành cao", "Loyal": "Thân thiết", "At risk": "Có nguy cơ rời",
                "New": "Khách mới", "Occasional": "Thỉnh thoảng"},
        "reasons": {"invalid_price": "Giá không hợp lệ", "invalid_quantity": "Số lượng không hợp lệ",
                    "unknown_sku": "SKU không tồn tại", "missing_order_ts": "Thiếu thời gian đặt",
                    "malformed_json": "JSON hỏng", "unknown_status": "Trạng thái lạ"},
    },
}

st.set_page_config(page_title="Retail Lakehouse", layout="wide")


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
    st.caption(t["status"].format(time=f"{run_time:%H:%M:%S}",
                                  fresh=f"{last_run['freshness_seconds']:,.0f}",
                                  rows=f"{int(last_run['silver_rows']):,}"))

    # ---------- KPIs ----------
    # Today is still in progress: trends and comparisons use complete days only.
    daily["order_date"] = pd.to_datetime(daily["order_date"])
    daily["channel_label"] = daily["channel"].map(ch)
    today = pd.Timestamp.now(tz=TZ).normalize().tz_localize(None)
    days_ago = (today - daily["order_date"]).dt.days
    last30 = daily[(days_ago >= 1) & (days_ago <= 30)]
    this_week = daily[(days_ago >= 1) & (days_ago <= 7)]["net_revenue"].sum()
    prev_week = daily[(days_ago >= 8) & (days_ago <= 14)]["net_revenue"].sum()
    today_revenue = daily[days_ago == 0]["net_revenue"].sum()

    channels = load("channel_summary")
    customers = load("customer_segments")
    revenue, orders = last30["net_revenue"].sum(), last30["orders"].sum()
    delivered, returned = channels["delivered_lines"].sum(), channels["returned_lines"].sum()
    has_customers = customers is not None and len(customers) > 0
    cross = (customers["channel_count"] >= 2).mean() if has_customers else 0

    k = st.columns(6)
    k[0].metric(t["net_revenue_30d"], vnd(revenue),
                f"{(this_week / prev_week - 1):+.0%} {t['wow']}" if prev_week else None)
    k[1].metric(t["today"], vnd(today_revenue))
    k[2].metric(t["orders_30d"], f"{orders:,}")
    k[3].metric(t["aov"], vnd(revenue / orders if orders else 0))
    k[4].metric(t["return_rate"], f"{returned / max(delivered + returned, 1):.1%}")
    k[5].metric(t["multi_channel"], f"{cross:.0%}")

    # ---------- revenue trend & channel mix ----------
    left, right = st.columns([2, 1])
    with left:
        st.subheader(t["revenue_by_day"])
        chart = alt.Chart(last30).mark_area(opacity=0.85).encode(
            x=alt.X("order_date:T", title=None),
            y=alt.Y("sum(net_revenue):Q", title="VND", stack=True),
            color=alt.Color("channel_label:N", title=t["channel"], scale=channel_scale),
            tooltip=[alt.Tooltip("order_date:T", title=t["date"]),
                     alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title=t["net_revenue"])],
        ).properties(height=300)
        st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader(t["channels_30d"])
        view = pd.DataFrame({
            t["channel"]: channels["channel"].map(ch),
            t["net_revenue"]: channels["net_revenue"].map(vnd),
            t["orders"]: channels["orders"].map("{:,}".format),
            t["aov"]: channels["aov"].map(vnd),
            t["return_rate"]: channels["return_rate"].map("{:.1%}".format),
            t["platform_fees"]: channels["platform_fees"].map(vnd),
        })
        st.dataframe(view, hide_index=True, use_container_width=True)

    # ---------- products ----------
    products = load("product_performance")
    products["channel_label"] = products["channel"].map(ch)
    if lang == "vi":
        products["name"] = products["sku"].map(PRODUCT_VI).fillna(products["name"])
    left, right = st.columns(2)
    with left:
        st.subheader(t["top_products"])
        top = products.groupby("name")["net_revenue"].sum().nlargest(10).index
        chart = alt.Chart(products[products["name"].isin(top)]).mark_bar().encode(
            y=alt.Y("name:N", sort="-x", title=None),
            x=alt.X("sum(net_revenue):Q", title="VND"),
            color=alt.Color("channel_label:N", title=t["channel"], scale=channel_scale),
            tooltip=[alt.Tooltip("name:N", title=t["product"]),
                     alt.Tooltip("channel_label:N", title=t["channel"]),
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title=t["net_revenue"])],
        ).properties(height=320)
        st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader(t["watchlist"])
        st.caption(t["watchlist_hint"])
        watch = products[(products["delivered_lines"] + products["returned_lines"] >= 10)
                         & (products["return_rate"] >= 0.10)].sort_values("return_rate", ascending=False)
        if watch.empty:
            st.success(t["no_watch"])
        else:
            st.dataframe(pd.DataFrame({
                t["product"]: watch["name"],
                t["channel"]: watch["channel_label"],
                t["returned"]: watch["returned_lines"],
                t["delivered"]: watch["delivered_lines"],
                t["return_rate"]: watch["return_rate"].map("{:.1%}".format),
            }), hide_index=True, use_container_width=True)

    # ---------- customers ----------
    left, right = st.columns(2)
    with left:
        st.subheader(t["segments"])
        if has_customers:
            seg = (customers.groupby("segment")
                   .agg(customers=("customer_key", "count"), revenue=("net_revenue", "sum"))
                   .reset_index())
            seg["label"] = seg["segment"].map(t["seg"])
            chart = alt.Chart(seg).mark_bar(color="#6366f1").encode(
                x=alt.X("label:N", sort=[t["seg"][s] for s in SEGMENTS], title=None,
                        axis=alt.Axis(labelAngle=0)),
                y=alt.Y("customers:Q", title=t["customers"]),
                tooltip=[alt.Tooltip("label:N", title=t["segments"]),
                         alt.Tooltip("customers:Q", title=t["customers"]),
                         alt.Tooltip("revenue:Q", format=",.0f", title=t["net_revenue"])],
            ).properties(height=260)
            st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader(t["where_buy"])
        if has_customers:
            mix = customers["channels"].value_counts().reset_index()
            mix.columns = ["channels", "customers"]
            st.dataframe(pd.DataFrame({
                t["channels_used"]: mix["channels"].map(
                    lambda s: " + ".join(ch[c] for c in s.split(","))),
                t["customers"]: mix["customers"],
            }), hide_index=True, use_container_width=True)

    # ---------- data quality ----------
    st.subheader(t["data_quality"])
    left, right = st.columns(2)
    with left:
        q = load("quarantine_summary")
        if q is not None and len(q):
            q = q.assign(channel_label=q["channel"].map(ch),
                         reason_label=q["reason"].map(lambda r: t["reasons"].get(r, r)))
            chart = alt.Chart(q).mark_bar().encode(
                y=alt.Y("reason_label:N", sort="-x", title=None),
                x=alt.X("sum(rows):Q", title=t["rows_quarantined"]),
                color=alt.Color("channel_label:N", title=t["channel"], scale=channel_scale),
                tooltip=[alt.Tooltip("reason_label:N", title=t["reason"]),
                         alt.Tooltip("channel_label:N", title=t["channel"]),
                         alt.Tooltip("sum(rows):Q", title=t["rows_quarantined"])],
            ).properties(height=220)
            st.altair_chart(chart, use_container_width=True)
    with right:
        recent = runs.sort_values("run_ts", ascending=False).head(8)
        st.dataframe(pd.DataFrame({
            t["run"]: pd.to_datetime(recent["run_ts"]).dt.tz_convert(TZ).dt.strftime("%H:%M:%S"),
            t["web_rows"]: recent["rows_web"],
            t["mkt_rows"]: recent["rows_marketplace"],
            t["pos_rows"]: recent["rows_pos"],
            t["quarantined"]: recent["quarantined"],
            t["freshness"]: recent["freshness_seconds"].round(1),
            t["duration"]: recent["duration_seconds"],
        }), hide_index=True, use_container_width=True)


title_col, lang_col = st.columns([5, 1])
def keep_language() -> None:
    """Clicking the active half deselects it; put the last choice back instead."""
    if st.session_state["lang_pick"] is None:
        st.session_state["lang_pick"] = st.session_state["lang_last"]
    st.session_state["lang_last"] = st.session_state["lang_pick"]


with lang_col:
    # Two-half pill "EN | VI", English by default.
    st.session_state.setdefault("lang_last", "en")
    st.session_state.setdefault("lang_pick", "en")
    lang = st.segmented_control("Language", ["en", "vi"], key="lang_pick",
                                format_func=str.upper, label_visibility="collapsed",
                                on_change=keep_language) or st.session_state["lang_last"]

# Make the pill compact and fill the selected half.
st.markdown("""
<style>
div[data-testid="stButtonGroup"] { justify-content: flex-end; }
div[data-testid="stButtonGroup"] button {
  min-width: 2.4rem; min-height: 1.6rem; padding: 0.05rem 0.6rem;
  font-size: 0.75rem; font-weight: 600; line-height: 1.2;
  border-color: #cbd5e1; color: #475569; background: #fff;
}
div[data-testid="stButtonGroup"] button p { font-size: 0.75rem; }
div[data-testid="stButtonGroup"] button[data-testid$="Active"] {
  background: #0f172a; border-color: #0f172a; color: #fff;
}
</style>
""", unsafe_allow_html=True)
with title_col:
    st.title("Retail Lakehouse")
    st.write(TEXT[lang]["subtitle"])
dashboard(lang)
