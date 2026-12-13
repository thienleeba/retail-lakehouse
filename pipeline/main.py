"""Run bronze -> silver -> gold in a loop (or once with --once)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import psycopg
from delta import DeltaTable

from . import bronze, gold, silver
from .common import (CONTROL_DIR, DB_DSN, INTERVAL_SECONDS, OPTIMIZE_EVERY, append, get_spark, is_delta, path,
                     setup_logging)

log = logging.getLogger("pipeline")


class Tracker:
    """Live status for the dashboard: a small JSON file plus a JSON-lines history of stages."""

    def __init__(self, enabled: bool = True) -> None:
        # A one-off run (--once) must not overwrite the live status of the main loop.
        self.enabled = enabled
        self.dir = CONTROL_DIR
        os.makedirs(self.dir, exist_ok=True)
        self.trigger = f"{self.dir}/run_now"

    def wait(self, seconds: int) -> bool:
        """Sleep until the next run, or wake early when the dashboard asks for a run."""
        deadline = time.time() + seconds
        while time.time() < deadline:
            if os.path.exists(self.trigger):
                os.remove(self.trigger)
                log.info("manual run requested from the dashboard")
                return True
            time.sleep(1)
        return False

    def last_run_no(self) -> int:
        """Continue numbering after a restart instead of starting again at 1."""
        try:
            with open(f"{self.dir}/history.jsonl") as f:
                lines = f.readlines()[-50:]
            return max(json.loads(x)["run_no"] for x in lines if x.strip())
        except (OSError, ValueError):
            return 0

    def status(self, **state) -> None:
        if not self.enabled:
            return
        state["updated_at"] = datetime.now(timezone.utc).isoformat()
        tmp = f"{self.dir}/status.json.tmp"
        with open(tmp, "w") as f:
            json.dump(state, f)
        os.replace(tmp, f"{self.dir}/status.json")  # atomic: readers never see half a file

    def event(self, **record) -> None:
        if not self.enabled:
            return
        with open(f"{self.dir}/history.jsonl", "a") as f:
            f.write(json.dumps(record) + "\n")


def stage(tracker: Tracker, run_no: int, run_started: datetime, name: str, fn):
    """Run one stage and record when it started and ended."""
    started = datetime.now(timezone.utc)
    tracker.status(state="running", run_no=run_no, stage=name, run_started=run_started.isoformat(),
                   stage_started=started.isoformat())
    ok = False
    try:
        result = fn()
        ok = True
        return result
    finally:
        tracker.event(run_no=run_no, stage=name, start=started.isoformat(),
                      end=datetime.now(timezone.utc).isoformat(), ok=ok)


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


def run_once(spark, run_no: int, tracker: Tracker) -> None:
    started = time.time()
    run_ts = datetime.now(timezone.utc)
    ingested = stage(tracker, run_no, run_ts, "bronze", lambda: bronze.run(spark, run_ts))
    merged = stage(tracker, run_no, run_ts, "silver", lambda: silver.run(spark, run_ts))
    built = stage(tracker, run_no, run_ts, "gold", lambda: gold.run(spark))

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

    tracker = Tracker(enabled=not args.once)
    tracker.status(state="starting")
    wait_for_db()
    spark = get_spark()
    run_no = tracker.last_run_no() if tracker.enabled else 0
    while True:
        run_no += 1
        failed = False
        try:
            run_once(spark, run_no, tracker)
        except Exception:
            # Simple retry policy: log, wait, and try again next cycle.
            failed = True
            log.exception("run %d failed, retrying next cycle", run_no)
        if args.once:
            break
        next_run = datetime.now(timezone.utc) + timedelta(seconds=INTERVAL_SECONDS)
        tracker.status(state="sleeping", run_no=run_no, failed=failed, next_run_at=next_run.isoformat())
        manual = tracker.wait(INTERVAL_SECONDS)
        tracker.event(run_no=run_no + 1, stage="trigger", manual=manual,
                      start=datetime.now(timezone.utc).isoformat(), end=datetime.now(timezone.utc).isoformat(), ok=True)


if __name__ == "__main__":
    main()
