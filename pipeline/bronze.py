"""Bronze: copy each source as-is into append-only Delta tables.

- web_orders: incremental pull from Postgres using a watermark on updated_at.
- marketplace / pos: pick up only files not ingested before.

Rows keep their raw shape (CSV columns as strings, POS lines as raw JSON)
plus two metadata columns: _source_file and _ingested_at.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from .common import (DB_DSN, LANDING, WATERMARK_MARGIN, append, get_checkpoint, is_delta, path,
                     set_checkpoint)

WEB_SCHEMA = StructType([
    StructField("order_id", LongType()),
    StructField("customer_email", StringType()),
    StructField("customer_phone", StringType()),
    StructField("product_sku", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("status", StringType()),
    StructField("created_at", TimestampType()),
    StructField("updated_at", TimestampType()),
])

MARKETPLACE_COLUMNS = ["order_sn", "item_sku", "quantity", "deal_price", "platform_fee",
                       "order_status", "create_time", "update_time", "buyer_phone"]


def with_meta(df: DataFrame, source_file: F.Column, run_ts: datetime) -> DataFrame:
    return df.withColumn("_source_file", source_file).withColumn("_ingested_at", F.lit(run_ts))


def ingest_web(spark: SparkSession, run_ts: datetime) -> int:
    key = "watermark:web_orders"
    old = get_checkpoint(spark, key)
    with psycopg.connect(DB_DSN) as conn:
        # Fix the upper bound first: rows updated during the copy wait for the next run.
        new = conn.execute("SELECT max(updated_at) FROM web_orders").fetchone()[0]
        if new is None or (old is not None and new <= old):
            return 0
        lower = old - WATERMARK_MARGIN if old else datetime(1970, 1, 1, tzinfo=timezone.utc)
        rows = conn.execute(
            "SELECT order_id, customer_email, customer_phone, product_sku, quantity,"
            " unit_price::float8, status, created_at, updated_at"
            " FROM web_orders WHERE updated_at > %s AND updated_at <= %s",
            (lower, new),
        ).fetchall()

    df = spark.createDataFrame(rows, WEB_SCHEMA)
    append(with_meta(df, F.lit("postgres:web_orders"), run_ts), path("bronze/web_orders"))
    # Move the watermark only after the data is written.
    set_checkpoint(spark, key, new)
    return len(rows)


def already_ingested(spark: SparkSession, source: str) -> set[str]:
    p = path("meta/ingested_files")
    if not is_delta(spark, p):
        return set()
    rows = spark.read.format("delta").load(p).where(f"source = '{source}'").select("file").collect()
    return {r["file"] for r in rows}


def new_files(spark: SparkSession, source: str, pattern: str) -> list[str]:
    files = sorted(str(p) for p in (Path(LANDING) / source).glob(pattern))
    done = already_ingested(spark, source)
    return [f for f in files if f not in done]


def record_files(spark: SparkSession, source: str, files: list[str], run_ts: datetime) -> None:
    df = spark.createDataFrame([(source, f, run_ts) for f in files],
                               "source string, file string, ingested_at timestamp")
    append(df, path("meta/ingested_files"))


def file_name() -> F.Column:
    return F.regexp_extract(F.col("_metadata.file_path"), r"[^/]+$", 0)


def ingest_marketplace(spark: SparkSession, run_ts: datetime) -> int:
    files = new_files(spark, "marketplace", "*.csv")
    if not files:
        return 0
    schema = StructType([StructField(c, StringType()) for c in MARKETPLACE_COLUMNS])
    df = spark.read.option("header", "true").schema(schema).csv(files)
    df = with_meta(df.select("*", file_name().alias("_f")), F.col("_f"), run_ts).drop("_f")
    count = df.count()
    append(df, path("bronze/marketplace_orders"))
    record_files(spark, "marketplace", files, run_ts)
    return count


def ingest_pos(spark: SparkSession, run_ts: datetime) -> int:
    files = new_files(spark, "pos", "*.jsonl")
    if not files:
        return 0
    # Keep each line as raw text: malformed JSON must survive to be quarantined.
    df = spark.read.text(files).withColumnRenamed("value", "raw_json")
    df = with_meta(df.select("*", file_name().alias("_f")), F.col("_f"), run_ts).drop("_f")
    count = df.count()
    append(df, path("bronze/pos_receipts"))
    record_files(spark, "pos", files, run_ts)
    return count


def run(spark: SparkSession, run_ts: datetime) -> dict[str, int]:
    return {
        "web": ingest_web(spark, run_ts),
        "marketplace": ingest_marketplace(spark, run_ts),
        "pos": ingest_pos(spark, run_ts),
    }
