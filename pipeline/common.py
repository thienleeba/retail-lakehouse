"""Shared settings, the Spark session and small Delta helpers."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

LAKE = os.environ.get("LAKE_DIR", "./data/lake")
LANDING = os.environ.get("LANDING_DIR", "./data/landing")
# Live status, run history and the "run now" trigger shared with the dashboard.
CONTROL_DIR = os.environ.get("CONTROL_DIR", "./data/control")
DB_DSN = os.environ.get("DB_DSN", "postgresql://shop:shop@localhost:5432/shop")
# Run settings: all come from environment variables, set in one place (.env, see .env.example).
INTERVAL_SECONDS = int(os.environ.get("PIPELINE_INTERVAL_SECONDS", "30"))
OPTIMIZE_EVERY = int(os.environ.get("OPTIMIZE_EVERY_RUNS", "20"))  # compact small files every N runs
# Step the watermark back a little so rows committed late are not missed.
WATERMARK_MARGIN = timedelta(seconds=int(os.environ.get("WATERMARK_MARGIN_SECONDS", "10")))
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()


def setup_logging() -> None:
    """Log to stdout, so `docker compose logs pipeline` shows every run."""
    logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def path(name: str) -> str:
    return f"{LAKE}/{name}"


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("retail-lakehouse")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def is_delta(spark: SparkSession, p: str) -> bool:
    return DeltaTable.isDeltaTable(spark, p)


def ensure_table(spark: SparkSession, p: str, schema: StructType) -> None:
    if not is_delta(spark, p):
        spark.createDataFrame([], schema).write.format("delta").save(p)


def append(df: DataFrame, p: str) -> None:
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(p)


def overwrite(df: DataFrame, p: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p)


# ---------- meta: watermarks and checkpoints ----------
# One small Delta table of (key, value) timestamps, e.g.
#   watermark:web_orders  -> max updated_at already copied from Postgres
#   silver:marketplace    -> max bronze _ingested_at already merged into silver

CHECKPOINT_SCHEMA = StructType([
    StructField("key", StringType()),
    StructField("value", TimestampType()),
])


def get_checkpoint(spark: SparkSession, key: str) -> datetime | None:
    p = path("meta/checkpoints")
    if not is_delta(spark, p):
        return None
    row = spark.read.format("delta").load(p).where(f"key = '{key}'").first()
    # The container runs in UTC, so naive datetimes from collect() are UTC.
    return row["value"].replace(tzinfo=timezone.utc) if row else None


def set_checkpoint(spark: SparkSession, key: str, value: datetime) -> None:
    p = path("meta/checkpoints")
    ensure_table(spark, p, CHECKPOINT_SCHEMA)
    src = spark.createDataFrame([(key, value)], CHECKPOINT_SCHEMA)
    (DeltaTable.forPath(spark, p).alias("t")
        .merge(src.alias("s"), "t.key = s.key")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
