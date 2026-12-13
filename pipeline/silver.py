"""Silver: one clean order_lines table for all three channels.

For each bronze table, take only rows not merged yet, map them to one schema,
send invalid rows to quarantine, deduplicate, then MERGE into silver so that
re-processing the same rows never creates duplicates.
"""

from __future__ import annotations

from datetime import datetime

import psycopg
from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from .common import (DB_DSN, append, ensure_table, get_checkpoint, is_delta, path,
                     set_checkpoint)

ORDER_LINES_SCHEMA = StructType([
    StructField("order_line_id", StringType()),
    StructField("order_id", StringType()),
    StructField("channel", StringType()),
    StructField("customer_key", StringType()),
    StructField("sku", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("fee", DoubleType()),
    StructField("status", StringType()),
    StructField("order_ts", TimestampType()),
    StructField("updated_ts", TimestampType()),
    StructField("_source_file", StringType()),
])

POS_SCHEMA = StructType([
    StructField("type", StringType()),
    StructField("receipt_no", StringType()),
    StructField("store", StringType()),
    StructField("paid_at", StringType()),
    StructField("refunded_at", StringType()),
    StructField("member_phone", StringType()),
    StructField("lines", ArrayType(StructType([
        StructField("sku", StringType()),
        StructField("qty", IntegerType()),
        StructField("price", DoubleType()),
    ]))),
])

MARKETPLACE_STATUS = {
    "UNPAID": "pending", "READY_TO_SHIP": "paid", "SHIPPED": "shipped",
    "COMPLETED": "delivered", "CANCELLED": "cancelled", "RETURNED": "returned",
}


def customer_key(phone: F.Column) -> F.Column:
    """Same person, three phone formats (0912…, +84912…, 84 912 …) -> one key."""
    digits = F.regexp_replace(phone, r"\D", "")
    return F.when(F.length(digits) >= 9,
                  F.substring(F.sha2(F.substring(digits, -9, 9), 256), 1, 16))


# ---------- map each channel to the shared schema ----------

def standardize_web(df: DataFrame) -> DataFrame:
    order_id = F.concat(F.lit("web-"), F.col("order_id").cast("string"))
    return df.select(
        order_id.alias("order_line_id"),
        order_id.alias("order_id"),
        F.lit("web").alias("channel"),
        customer_key(F.col("customer_phone")).alias("customer_key"),
        F.col("product_sku").alias("sku"),
        F.col("quantity"),
        F.col("unit_price"),
        F.lit(0.0).alias("fee"),
        F.col("status"),
        F.col("created_at").alias("order_ts"),
        F.col("updated_at").alias("updated_ts"),
        F.col("_source_file"),
    )


def standardize_marketplace(df: DataFrame) -> DataFrame:
    status_map = F.create_map(*[F.lit(x) for kv in MARKETPLACE_STATUS.items() for x in kv])
    return df.select(
        F.concat_ws("-", F.lit("mkt"), "order_sn", "item_sku").alias("order_line_id"),
        F.concat(F.lit("mkt-"), F.col("order_sn")).alias("order_id"),
        F.lit("marketplace").alias("channel"),
        customer_key(F.col("buyer_phone")).alias("customer_key"),
        F.col("item_sku").alias("sku"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("deal_price").cast("double").alias("unit_price"),
        F.col("platform_fee").cast("double").alias("fee"),
        F.element_at(status_map, F.upper("order_status")).alias("status"),
        F.timestamp_seconds(F.col("create_time").cast("long")).alias("order_ts"),
        F.timestamp_seconds(F.col("update_time").cast("long")).alias("updated_ts"),
        F.col("_source_file"),
    )


def standardize_pos(df: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Returns (sale lines, refunds, malformed lines)."""
    parsed = df.withColumn("j", F.from_json("raw_json", POS_SCHEMA))
    malformed = parsed.where(F.col("j.receipt_no").isNull())
    good = parsed.where(F.col("j.receipt_no").isNotNull())

    sales = (good.where(F.col("j.type") == "sale")
             .select("j.*", "_source_file")
             .select("*", F.posexplode("lines").alias("line_no", "line")))
    order_id = F.concat(F.lit("pos-"), F.col("receipt_no"))
    paid_at = F.to_timestamp("paid_at")
    lines = sales.select(
        F.concat_ws("-", order_id, F.col("line_no").cast("string")).alias("order_line_id"),
        order_id.alias("order_id"),
        F.lit("pos").alias("channel"),
        customer_key(F.col("member_phone")).alias("customer_key"),
        F.col("line.sku").alias("sku"),
        F.col("line.qty").alias("quantity"),
        F.col("line.price").alias("unit_price"),
        F.lit(0.0).alias("fee"),
        F.lit("delivered").alias("status"),
        paid_at.alias("order_ts"),
        paid_at.alias("updated_ts"),
        F.col("_source_file"),
    )
    refunds = (good.where(F.col("j.type") == "refund")
               .select(F.concat(F.lit("pos-"), F.col("j.receipt_no")).alias("order_id"),
                       F.to_timestamp("j.refunded_at").alias("refunded_at"))
               .groupBy("order_id").agg(F.max("refunded_at").alias("refunded_at")))
    return lines, refunds, malformed


# ---------- quality, dedup, merge ----------

def split_valid(lines: DataFrame, products: DataFrame) -> tuple[DataFrame, DataFrame]:
    known = products.select("sku", F.lit(True).alias("_known"))
    df = lines.join(F.broadcast(known), "sku", "left")
    reason = (
        F.when(F.col("order_ts").isNull(), "missing_order_ts")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "invalid_price")
        .when(F.col("status").isNull(), "unknown_status")
        .when(F.col("_known").isNull(), "unknown_sku")
    )
    df = df.withColumn("_reason", reason).drop("_known")
    valid = df.where(F.col("_reason").isNull()).select(*ORDER_LINES_SCHEMA.fieldNames())
    bad = df.where(F.col("_reason").isNotNull())
    return valid, bad


def latest_per_line(df: DataFrame) -> DataFrame:
    """Keep the newest version of each line; also drops exact duplicate exports."""
    w = Window.partitionBy("order_line_id").orderBy(F.col("updated_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def merge_lines(spark: SparkSession, df: DataFrame) -> None:
    p = path("silver/order_lines")
    ensure_table(spark, p, ORDER_LINES_SCHEMA)
    (DeltaTable.forPath(spark, p).alias("t")
        .merge(df.alias("s"), "t.order_line_id = s.order_line_id")
        # A late, older version must never overwrite a newer one.
        .whenMatchedUpdateAll(condition="s.updated_ts > t.updated_ts")
        .whenNotMatchedInsertAll()
        .execute())


def merge_refunds(spark: SparkSession, refunds: DataFrame) -> None:
    (DeltaTable.forPath(spark, path("silver/order_lines")).alias("t")
        .merge(refunds.alias("r"), "t.order_id = r.order_id")
        .whenMatchedUpdate(condition="t.status <> 'returned'",
                           set={"status": F.lit("returned"), "updated_ts": F.col("r.refunded_at")})
        .execute())


def quarantine(spark: SparkSession, channel: str, bad: DataFrame, reason: F.Column | None,
               run_ts: datetime) -> int:
    record = F.to_json(F.struct(*[c for c in bad.columns if not c.startswith("_")]))
    df = bad.select(
        F.lit(channel).alias("channel"),
        (reason if reason is not None else F.col("_reason")).alias("reason"),
        record.alias("record"),
        F.col("_source_file"),
        F.lit(run_ts).alias("quarantined_at"),
    )
    n = df.count()
    if n:
        append(df, path("silver/quarantine"))
    return n


# ---------- products dimension ----------

def refresh_products(spark: SparkSession) -> DataFrame:
    with psycopg.connect(DB_DSN) as conn:
        rows = conn.execute(
            "SELECT sku, name, category, list_price::float8, updated_at FROM products").fetchall()
    schema = "sku string, name string, category string, list_price double, updated_at timestamp"
    src = spark.createDataFrame(rows, schema)
    p = path("silver/dim_product")
    ensure_table(spark, p, src.schema)
    (DeltaTable.forPath(spark, p).alias("t")
        .merge(src.alias("s"), "t.sku = s.sku")
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        .whenNotMatchedInsertAll()
        .execute())
    return spark.read.format("delta").load(p)


# ---------- run ----------

def new_bronze_rows(spark: SparkSession, table: str, key: str):
    p = path(f"bronze/{table}")
    if not is_delta(spark, p):
        return None, None
    df = spark.read.format("delta").load(p)
    last = get_checkpoint(spark, key)
    if last is not None:
        df = df.where(F.col("_ingested_at") > F.lit(last))
    max_ts = df.agg(F.max("_ingested_at")).first()[0]
    return (df, max_ts) if max_ts is not None else (None, None)


def run(spark: SparkSession, run_ts: datetime) -> dict[str, int]:
    products = refresh_products(spark)
    stats = {"merged": 0, "quarantined": 0}

    for channel, table in [("web", "web_orders"), ("marketplace", "marketplace_orders"),
                           ("pos", "pos_receipts")]:
        key = f"silver:{channel}"
        bronze, max_ts = new_bronze_rows(spark, table, key)
        if bronze is None:
            continue

        refunds = None
        if channel == "web":
            lines = standardize_web(bronze)
        elif channel == "marketplace":
            lines = standardize_marketplace(bronze)
        else:
            lines, refunds, malformed = standardize_pos(bronze)
            stats["quarantined"] += quarantine(spark, channel, malformed.drop("j"),
                                               F.lit("malformed_json"), run_ts)

        lines = lines.cache()
        valid, bad = split_valid(lines, products)
        valid = latest_per_line(valid)
        stats["quarantined"] += quarantine(spark, channel, bad, None, run_ts)
        stats["merged"] += valid.count()
        merge_lines(spark, valid)
        if refunds is not None:
            merge_refunds(spark, refunds)
        lines.unpersist()

        # Only after silver is written do we remember how far we got.
        set_checkpoint(spark, key, max_ts)

    return stats
