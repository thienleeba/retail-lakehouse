"""Gold: business tables for the dashboard, rebuilt from silver on every run.

The data is small, so a full overwrite is simpler than incremental logic,
and it is idempotent by construction: same silver in, same gold out.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .common import is_delta, overwrite, path

REVENUE_STATUSES = ["paid", "shipped", "delivered"]


def enriched_lines(spark: SparkSession) -> DataFrame:
    lines = spark.read.format("delta").load(path("silver/order_lines"))
    products = spark.read.format("delta").load(path("silver/dim_product"))
    is_revenue = F.col("status").isin(REVENUE_STATUSES)
    gross = F.col("quantity") * F.col("unit_price")
    return (lines.join(products.select("sku", "name", "category"), "sku", "left")
            .withColumn("order_date", F.to_date("order_ts"))
            .withColumn("is_revenue", is_revenue)
            .withColumn("units", F.when(is_revenue, F.col("quantity")).otherwise(0))
            .withColumn("net_amount", F.when(is_revenue, gross - F.col("fee")).otherwise(0.0))
            .withColumn("fee_amount", F.when(is_revenue, F.col("fee")).otherwise(0.0))
            .withColumn("is_delivered", (F.col("status") == "delivered").cast("int"))
            .withColumn("is_returned", (F.col("status") == "returned").cast("int"))
            .withColumn("is_cancelled", (F.col("status") == "cancelled").cast("int")))


def return_rate(delivered: str = "delivered_lines", returned: str = "returned_lines") -> F.Column:
    total = F.col(delivered) + F.col(returned)
    return F.when(total > 0, F.col(returned) / total).otherwise(0.0)


def daily_sales(df: DataFrame) -> DataFrame:
    return df.groupBy("order_date", "channel").agg(
        F.countDistinct(F.when(F.col("is_revenue"), F.col("order_id"))).alias("orders"),
        F.sum("units").alias("units"),
        F.sum("net_amount").alias("net_revenue"),
        F.sum("fee_amount").alias("platform_fees"),
        F.sum("is_returned").alias("returned_lines"),
    )


def channel_summary(df: DataFrame) -> DataFrame:
    last_30 = df.where(F.col("order_date") >= F.date_sub(F.current_date(), 29))
    return (last_30.groupBy("channel").agg(
                F.sum("net_amount").alias("net_revenue"),
                F.countDistinct(F.when(F.col("is_revenue"), F.col("order_id"))).alias("orders"),
                F.sum("fee_amount").alias("platform_fees"),
                F.sum("is_delivered").alias("delivered_lines"),
                F.sum("is_returned").alias("returned_lines"),
                F.sum("is_cancelled").alias("cancelled_lines"),
                F.count("*").alias("lines"))
            .withColumn("aov", F.col("net_revenue") / F.greatest(F.col("orders"), F.lit(1)))
            .withColumn("return_rate", return_rate())
            .withColumn("cancel_rate", F.col("cancelled_lines") / F.col("lines")))


def product_performance(df: DataFrame) -> DataFrame:
    return (df.groupBy("sku", "name", "category", "channel").agg(
                F.sum("units").alias("units"),
                F.sum("net_amount").alias("net_revenue"),
                F.sum("is_delivered").alias("delivered_lines"),
                F.sum("is_returned").alias("returned_lines"))
            .withColumn("return_rate", return_rate()))


def customer_segments(df: DataFrame) -> DataFrame:
    customers = (df.where(F.col("customer_key").isNotNull() & F.col("is_revenue"))
                 .groupBy("customer_key").agg(
                     F.countDistinct("order_id").alias("orders"),
                     F.sum("net_amount").alias("net_revenue"),
                     F.min("order_ts").alias("first_order_ts"),
                     F.max("order_ts").alias("last_order_ts"),
                     F.countDistinct("channel").alias("channel_count"),
                     F.concat_ws(",", F.array_sort(F.collect_set("channel"))).alias("channels"))
                 .withColumn("recency_days",
                             F.datediff(F.current_date(), F.to_date("last_order_ts"))))
    orders, recency = F.col("orders"), F.col("recency_days")
    segment = (F.when((orders >= 6) & (recency <= 7), "Champions")
               .when(orders >= 3, "Loyal")
               .when((orders >= 2) & (recency > 14), "At risk")
               .when((orders == 1) & (recency <= 7), "New")
               .otherwise("Occasional"))
    return customers.withColumn("segment", segment)


def quarantine_summary(spark: SparkSession) -> DataFrame | None:
    p = path("silver/quarantine")
    if not is_delta(spark, p):
        return None
    return (spark.read.format("delta").load(p)
            .groupBy("channel", "reason").agg(F.count("*").alias("rows"),
                                              F.max("quarantined_at").alias("last_seen")))


def run(spark: SparkSession) -> dict:
    if not is_delta(spark, path("silver/order_lines")):
        return {}
    df = enriched_lines(spark).cache()
    overwrite(daily_sales(df), path("gold/daily_sales"))
    overwrite(channel_summary(df), path("gold/channel_summary"))
    overwrite(product_performance(df), path("gold/product_performance"))
    overwrite(customer_segments(df), path("gold/customer_segments"))
    q = quarantine_summary(spark)
    if q is not None:
        overwrite(q, path("gold/quarantine_summary"))
    stats = df.agg(F.count("*").alias("silver_rows"), F.max("order_ts").alias("latest_order_ts")).first()
    df.unpersist()
    return {"silver_rows": stats["silver_rows"], "latest_order_ts": stats["latest_order_ts"]}
