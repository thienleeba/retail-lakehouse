# retail-lakehouse

**One trusted view of sales across a web store, a marketplace and retail
stores, refreshed every 30 seconds.**

A practice project: a small data platform for a multi-channel retailer. The
data is simulated; the pipeline (PySpark + Delta Lake) and the dashboard
(Streamlit) are real, and everything runs on a laptop.

```bash
make up    # then open http://localhost:8501
```

## The business case

A coffee brand sells on its own web store, on a marketplace and in three retail
stores. Each channel has its own system and its own report, so simple questions
take a day of spreadsheet work and still get different answers.

| Pain | What this does | Where to see it |
| --- | --- | --- |
| Three reports that never match | One sales model for all channels | **Sales** dashboard |
| Revenue includes cancellations, returns and fees | Net revenue after all three | Net revenue, Channels |
| Returns noticed weeks too late | Return rate per product and channel | Return-rate watchlist |
| The same customer counted once per channel | One customer key across channels | Customer segments |
| Numbers a week old | New orders show up within a minute | Today so far |
| Broken rows silently distort totals | Bad rows set aside with a reason; every run visible | **Data pipeline** dashboard |

In the simulated data the dashboard surfaces findings that lead to decisions:
logo tees and caps sold on the marketplace come back about 15% of the time
(fix the size chart), the marketplace brings the most revenue but also the most
returns, and about 70% of customers buy in more than one channel (a base for a
loyalty programme).

The same pattern fits any business selling through several systems: a brand on
its own site and marketplaces, an F&B chain with delivery apps and stores.

## Two dashboards

One app, two dashboards in tabs (EN | VI switches the language):

| Dashboard | For | Shows |
| --- | --- | --- |
| **Sales** (opens first) | Business users: owner, finance, merchandising | Revenue, channels, products, returns, customers |
| **Data pipeline** | Engineers | Live run status, run history, data quality, Delta tables, **Run now** |

**Sales**, built from the gold tables:

![Sales dashboard](docs/dashboard.png)

**Data pipeline**: each layer is a checkpoint (green passed, faded while
running, red failed). **Run now** starts a run without waiting for the timer.

![Data pipeline dashboard](docs/pipeline.png)

## How it works

![Architecture](docs/architecture.svg)

- A **simulator** writes web orders to Postgres, marketplace CSV exports and
  store receipts (JSON lines), with some deliberately broken rows.
- The **pipeline** loops every 30 seconds: **bronze** copies new data as-is,
  **silver** maps all channels to one `order_lines` table (quarantine, dedup,
  `MERGE`), **gold** rebuilds the business tables.
- The **dashboard** reads the Delta tables with delta-rs, plus a small status
  file the pipeline updates at every stage.

There is no separate orchestrator: the loop is the scheduler. In production it
would be Airflow, Dagster or a Databricks job. The
[walkthrough](docs/walkthrough.md) explains the data and each design choice.

## Run and configure

Requirements: Docker with Compose, about 4 GB of free memory.

```bash
make up        # build and start everything
make logs      # follow simulator and pipeline
make run-now   # start a pipeline run now (same as the Run now button)
make rerun     # one extra cycle: totals must not change
make inspect   # Delta table history and time travel
make down      # stop (data is kept)
make reset     # stop and delete all data
```

All settings live in one file: copy `.env.example` to `.env`. Simulator values
take a number (`15`) or a range (`10-20`): traffic is random within the range.

| Setting | Default | Meaning |
| --- | --- | --- |
| `PIPELINE_INTERVAL_SECONDS` | 30 | pause between pipeline runs |
| `WATERMARK_MARGIN_SECONDS` | 10 | how far back each web read reaches |
| `OPTIMIZE_EVERY_RUNS` | 20 | compact small Delta files every N runs |
| `SIM_TICK_SECONDS` | 10-20 | pause between simulator ticks |
| `SIM_WEB_ORDERS_PER_TICK` / `MKT` / `POS` | 0-2 / 0-3 / 0-2 | new orders per tick, per channel |
| `SIM_DIRTY_RATE` | 0.02 | share of deliberately broken rows |
| `LOG_LEVEL` | INFO | log detail |

## Security notes

This is a local demo, not a hardened deployment:

- Postgres and the dashboard listen on `127.0.0.1` only, so nothing is
  reachable from the network.
- The Postgres password (`shop`) is a demo default; set your own in `.env`,
  which git ignores.
- All customers are fake (`customerNNNN@example.com`, random phone numbers),
  and silver keeps only a hashed customer key, no email or phone number.
- The dashboard has no login, and **Run now** can start a pipeline run. Put
  it behind authentication before exposing it anywhere.

## Practices demonstrated

| Practice | Where |
| --- | --- |
| Incremental ingestion with a watermark and a safety margin | `bronze.py` `ingest_web` |
| Ingest only new files; atomic file writes | `bronze.py` `new_files`, simulator `write_atomic` |
| Idempotent runs: re-running never double counts | `MERGE` in `silver.py`, overwrite in `gold.py` |
| Late updates never overwritten by older versions | `merge_lines` |
| Bad data quarantined with a reason | `split_valid`, `quarantine` |
| Duplicates within and across batches | `latest_per_line` + `MERGE` |
| One customer across channels (one phone, three formats) | `customer_key` |
| Time travel, table history, small-file compaction | `make inspect`, `optimize` |
| Run log, freshness and live status | `gold/pipeline_runs`, `Tracker`, **Data pipeline** dashboard |
| Config from the environment, not code | `.env.example` |

## Things to try

1. **Watch a run.** Press **Run now** and follow the checkpoints from bronze
   to gold.
2. **Idempotency.** Note the net revenue, run `make rerun`: it does not move.
3. **Crash in the middle.** `docker compose kill pipeline` while a stage runs,
   then `docker compose start pipeline`: it resumes from the last checkpoint.
4. **A late return.** In Postgres (`localhost:5433`, user/password `shop`):
   `UPDATE web_orders SET status='returned', updated_at=now() WHERE order_id=1;`
   The next run takes it out of net revenue.
