"""Run bronze -> silver -> gold in a loop (or once with --once)."""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timezone

import psycopg
from delta import DeltaTable

from . import bronze, gold, silver
from .common import (DB_DSN, INTERVAL_SECONDS, OPTIMIZE_EVERY, append, get_spark, is_delta, path,
                     setup_logging)

log = logging.getLogger("pipeline")


def wait_for_db() -> None:
    for attempt in range(30):
        try:
            with psycopg.connect(DB_DSN):
                return
        except psycopg.OperationalError:
            log.info("waiting for Postgres (attempt %d)", attempt + 1)
            time.sleep(2)
    raise SystemExit("Postgres is not reachable")


def optimize(spark) -> None:
    for name in ["bronze/web_orders", "bronze/marketplace_orders", "bronze/pos_receipts",
                 "silver/order_lines", "meta/ingested_files", "meta/checkpoints"]:
        if is_delta(spark, path(name)):
            DeltaTable.forPath(spark, path(name)).optimize().executeCompaction()
    log.info("compacted small files")


def run_once(spark, run_no: int) -> None:
    started = time.time()
    run_ts = datetime.now(timezone.utc)
    ingested = bronze.run(spark, run_ts)
    merged = silver.run(spark, run_ts)
    built = gold.run(spark)

    latest = built.get("latest_order_ts")
    freshness = (run_ts - latest.replace(tzinfo=timezone.utc)).total_seconds() if latest else None
    record = {
        "run_ts": run_ts,
        "rows_web": ingested["web"],
        "rows_marketplace": ingested["marketplace"],
        "rows_pos": ingested["pos"],
        "merged": merged["merged"],
        "quarantined": merged["quarantined"],
        "silver_rows": built.get("silver_rows", 0),
        "freshness_seconds": freshness,
        "duration_seconds": round(time.time() - started, 1),
    }
    schema = ("run_ts timestamp, rows_web long, rows_marketplace long, rows_pos long, merged long,"
              " quarantined long, silver_rows long, freshness_seconds double, duration_seconds double")
    append(spark.createDataFrame([tuple(record.values())], schema), path("gold/pipeline_runs"))

    if run_no % OPTIMIZE_EVERY == 0:
        optimize(spark)
    log.info("run %d: %s", run_no, {k: v for k, v in record.items() if k != "run_ts"})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="run a single cycle and exit")
    args = parser.parse_args()
    setup_logging()
    log.info("every %ds, compact every %d runs", INTERVAL_SECONDS, OPTIMIZE_EVERY)

    wait_for_db()
    spark = get_spark()
    run_no = 0
    while True:
        run_no += 1
        try:
            run_once(spark, run_no)
        except Exception:
            # Simple retry policy: log, wait, and try again next cycle.
            log.exception("run %d failed, retrying next cycle", run_no)
        if args.once:
            break
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
