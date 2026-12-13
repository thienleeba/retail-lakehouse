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
CHANNEL_LABEL = {"web": "Web store", "marketplace": "Marketplace", "pos": "Retail stores"}
CHANNEL_COLOR = ["#2563eb", "#f97316", "#16a34a"]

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


def channel_scale() -> alt.Scale:
    return alt.Scale(domain=[CHANNEL_LABEL[c] for c in CHANNELS], range=CHANNEL_COLOR)


@st.fragment(run_every="20s")
def dashboard() -> None:
    runs = load("pipeline_runs")
    daily = load("daily_sales")
    if runs is None or daily is None or daily.empty:
        st.info("Waiting for the first pipeline run… (the simulator back-fills 30 days of history first)")
        return

    last_run = runs.sort_values("run_ts").iloc[-1]
    run_time = pd.Timestamp(last_run["run_ts"]).tz_convert(TZ)
    fresh = last_run["freshness_seconds"]
    st.caption(f"Last pipeline run {run_time:%H:%M:%S} · newest order {fresh:,.0f}s old · "
               f"{int(last_run['silver_rows']):,} order lines in silver")

    # ---------- KPIs ----------
    daily["order_date"] = pd.to_datetime(daily["order_date"])
    daily["channel_label"] = daily["channel"].map(CHANNEL_LABEL)
    # Today is still in progress: trends and comparisons use complete days only.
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
    cross = (customers["channel_count"] >= 2).mean() if customers is not None and len(customers) else 0

    k = st.columns(6)
    k[0].metric("Net revenue (30d)", vnd(revenue),
                f"{(this_week / prev_week - 1):+.0%} WoW" if prev_week else None)
    k[1].metric("Today so far", vnd(today_revenue))
    k[2].metric("Orders (30d)", f"{orders:,}")
    k[3].metric("Avg order value", vnd(revenue / orders if orders else 0))
    k[4].metric("Return rate", f"{returned / max(delivered + returned, 1):.1%}")
    k[5].metric("Multi-channel customers", f"{cross:.0%}")

    # ---------- revenue trend & channel mix ----------
    left, right = st.columns([2, 1])
    with left:
        st.subheader("Net revenue by day")
        chart = alt.Chart(last30).mark_area(opacity=0.85).encode(
            x=alt.X("order_date:T", title=None),
            y=alt.Y("sum(net_revenue):Q", title="VND", stack=True),
            color=alt.Color("channel_label:N", title="Channel", scale=channel_scale()),
            tooltip=["order_date:T", "channel_label:N",
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title="net revenue")],
        ).properties(height=300)
        st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader("Channels (30d)")
        view = channels.assign(Channel=channels["channel"].map(CHANNEL_LABEL)).set_index("Channel")
        view = view[["net_revenue", "orders", "aov", "return_rate", "platform_fees"]]
        st.dataframe(view.style.format({
            "net_revenue": vnd, "orders": "{:,}", "aov": vnd, "return_rate": "{:.1%}",
            "platform_fees": vnd}), use_container_width=True)

    # ---------- products ----------
    products = load("product_performance")
    left, right = st.columns(2)
    with left:
        st.subheader("Top products by net revenue")
        top = (products.groupby("name")["net_revenue"].sum().nlargest(10).index)
        data = products[products["name"].isin(top)].assign(
            channel_label=lambda d: d["channel"].map(CHANNEL_LABEL))
        chart = alt.Chart(data).mark_bar().encode(
            y=alt.Y("name:N", sort="-x", title=None),
            x=alt.X("sum(net_revenue):Q", title="VND"),
            color=alt.Color("channel_label:N", title="Channel", scale=channel_scale()),
            tooltip=["name:N", "channel_label:N",
                     alt.Tooltip("sum(net_revenue):Q", format=",.0f", title="net revenue")],
        ).properties(height=320)
        st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader("Return-rate watchlist")
        st.caption("Product × channel with at least 10 settled lines and return rate ≥ 10%")
        watch = products[(products["delivered_lines"] + products["returned_lines"] >= 10)
                         & (products["return_rate"] >= 0.10)]
        watch = (watch.assign(Channel=watch["channel"].map(CHANNEL_LABEL))
                 .sort_values("return_rate", ascending=False)
                 [["name", "Channel", "returned_lines", "delivered_lines", "return_rate"]])
        if watch.empty:
            st.success("No product above the threshold.")
        else:
            st.dataframe(watch.style.format({"return_rate": "{:.1%}"}), hide_index=True,
                         use_container_width=True)

    # ---------- customers ----------
    left, right = st.columns(2)
    with left:
        st.subheader("Customer segments")
        if customers is not None and len(customers):
            seg = customers.groupby("segment").agg(customers=("customer_key", "count"),
                                                   revenue=("net_revenue", "sum")).reset_index()
            chart = alt.Chart(seg).mark_bar(color="#6366f1").encode(
                x=alt.X("segment:N", sort=["Champions", "Loyal", "At risk", "New", "Occasional"],
                        title=None),
                y=alt.Y("customers:Q", title="Customers"),
                tooltip=["segment", "customers", alt.Tooltip("revenue:Q", format=",.0f")],
            ).properties(height=260)
            st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader("Where customers buy")
        if customers is not None and len(customers):
            mix = customers["channels"].value_counts().rename_axis("channels").reset_index(name="customers")
            mix["channels"] = mix["channels"].map(
                lambda s: " + ".join(CHANNEL_LABEL[c] for c in s.split(",")))
            st.dataframe(mix, hide_index=True, use_container_width=True)

    # ---------- data quality ----------
    st.subheader("Data quality")
    left, right = st.columns(2)
    with left:
        q = load("quarantine_summary")
        if q is not None and len(q):
            chart = alt.Chart(q.assign(channel_label=q["channel"].map(CHANNEL_LABEL))).mark_bar().encode(
                y=alt.Y("reason:N", sort="-x", title=None),
                x=alt.X("sum(rows):Q", title="Rows quarantined"),
                color=alt.Color("channel_label:N", title="Channel", scale=channel_scale()),
            ).properties(height=220)
            st.altair_chart(chart, use_container_width=True)
    with right:
        recent = runs.sort_values("run_ts", ascending=False).head(8).copy()
        recent["run_ts"] = pd.to_datetime(recent["run_ts"]).dt.tz_convert(TZ).dt.strftime("%H:%M:%S")
        st.dataframe(recent[["run_ts", "rows_web", "rows_marketplace", "rows_pos", "quarantined",
                             "freshness_seconds", "duration_seconds"]],
                     hide_index=True, use_container_width=True)


st.title("Retail Lakehouse")
st.write("One view of sales from the web store, the marketplace and retail stores.")
dashboard()
