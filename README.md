# retail-lakehouse

**One trusted view of sales across a web store, a marketplace and retail
stores, refreshed every 30 seconds.**

A practice project: a small, runnable data platform that solves a common
business problem for multi-channel retailers. The data is simulated, the
pipeline and dashboard are real, and everything runs on a laptop with Docker
Compose.

## The business case

A coffee & lifestyle brand sells in three places: its own web store, a
marketplace (one shop among thousands) and three retail stores. Each channel
has its own system, its own report and its own idea of what an order is.

### Pain points

| Who | Pain today |
| --- | --- |
| Owner / finance | "How much did we really sell last week?" takes a day of merging three exports, and the totals never match. Revenue includes cancelled and returned orders, and marketplace fees are invisible. |
| Merchandising | Nobody sees which products come back too often until the returns pile up. |
| Marketing / CRM | The same customer is counted once per channel, so there is no idea who the loyal, multi-channel customers are. |
| Operations | Numbers arrive at the end of the week, too late to react to a bad day or a slow channel. |
| Everyone | Broken rows (missing prices, unknown products) silently distort totals, so people stop trusting the numbers. |

### What this delivers

| Pain | Solution | Where to see it |
| --- | --- | --- |
| Three reports that never match | One sales model for all channels, one definition of an order line | **Sales** tab |
| Gross revenue that hides losses | Net revenue after cancellations, returns and platform fees | Net revenue KPI, Channels table |
| Returns noticed too late | Return rate per product and channel, with a watchlist | Return-rate watchlist |
| Customers counted three times | One customer key across channels (from the phone number) | Customer segments, Where customers buy |
| Numbers a week old | Fresh data every 30 seconds, with today's sales as they happen | Today so far, freshness |
| Numbers nobody trusts | Bad rows set aside with a reason, every run logged and visible | **Data pipeline** tab |

### Questions it answers

- How much did we earn in the last 30 days, and is it up or down on last week?
- Which channel brings the most net revenue once fees are taken out?
- Which products should we look at because customers send them back?
- How many customers buy in more than one channel, and who are the best ones?
- Can we trust today's numbers, and when were they last updated?

### What the simulated data shows

The simulator hides a few findings for the dashboard to surface, the kind that
lead to a business decision:

- **Returns**: logo tees and the logo cap sold on the marketplace come back
  around 15% of the time, while the web store and retail stores sit at 3 to 4%
  overall. Likely a sizing problem
  on the marketplace listing: fix the size chart before buying more stock.
- **Channel economics**: the marketplace brings the most net revenue, but it
  also has the highest return rate and takes a fee on every order (already
  deducted from its net revenue). Growth there costs more than it looks.
- **Loyalty**: about 70% of known customers buy in two or more channels, a base
  for a cross-channel loyalty programme.

### Where the pattern applies

Any business that sells through several channels with different systems: a
brand on its own site plus marketplaces, an F&B chain with delivery apps and
stores, a distributor with B2B orders and retail. The sources change; the
approach (bring raw data in, clean it into one model, publish business tables,
show how fresh and trustworthy they are) stays the same.

## The dashboard

The dashboard has two tabs. EN | VI in the top right switches the language.

**Data pipeline** (infrastructure): the live state of the loop as checkpoints
(green passed, faded while running, red failed), a run history (one bar per stage), the
status of each run (Passed, Failed or Running), quarantined rows and the
version of every Delta table. **Run now**
starts a run without waiting for the timer (**Retry** after a failed run).

![Data pipeline tab](docs/pipeline.png)

**Sales** (business): revenue, channels, products, returns and customers from
the gold tables.

![Sales tab](docs/dashboard.png)

## Architecture

![Architecture](docs/architecture.svg)

For a step-by-step explanation of the data, the layers and the design choices,
see the [project walkthrough](docs/walkthrough.md).

## Run it

Requirements: Docker with Compose, about 4 GB of free memory.

```bash
make up        # or: docker compose up -d --build
```

Then open <http://localhost:8501>. The **Data pipeline** tab opens first:
watch the first run move through bronze, silver and gold (it takes a minute or
two while the simulator back-fills 30 days of history). Then switch to
**Sales**. New orders arrive every few seconds and each run picks them up.

```bash
make logs      # follow simulator and pipeline
make run-now   # start a pipeline run now (same as the Run now button)
make inspect   # Delta table history + time travel on silver.order_lines
make rerun     # run one extra pipeline cycle: totals must not change
make down      # stop (data is kept)
make reset     # stop and delete all data
```

Postgres is exposed on `localhost:5433` (user/password `shop`) if you want to
poke at the web store's source tables.

## Scheduling and settings

There is no separate orchestrator. The `pipeline` container runs
`python -m pipeline.main`, a loop that runs bronze → silver → gold, logs the
run, then sleeps. A failed cycle is logged and retried on the next one.
To run without waiting for the timer, press **Run now** on the dashboard or
`make run-now`. `make rerun` starts a separate one-off cycle with `--once` (it
does not touch the live status). In production this loop would
be replaced by a scheduler such as Airflow, Dagster or a Databricks job.

Every run setting lives in one file: copy `.env.example` to `.env` and edit it.
Simulator settings take a fixed number (`15`) or a range (`10-20`): live traffic
is random, but always inside the range.

| Setting | Default | Meaning |
| --- | --- | --- |
| `PIPELINE_INTERVAL_SECONDS` | 30 | pause between pipeline runs |
| `WATERMARK_MARGIN_SECONDS` | 10 | how far back each web read reaches |
| `OPTIMIZE_EVERY_RUNS` | 20 | compact small Delta files every N runs |
| `SIM_TICK_SECONDS` | 10-20 | random pause between simulator ticks |
| `SIM_WEB_ORDERS_PER_TICK` | 0-2 | new web orders per tick (random in range) |
| `SIM_MKT_ORDERS_PER_TICK` | 0-3 | new marketplace orders per tick |
| `SIM_POS_ORDERS_PER_TICK` | 0-2 | new store receipts per tick |
| `SIM_DIRTY_RATE` | 0.02 | share of deliberately broken rows |
| `SIM_HISTORY_DAYS` | 30 | history back-filled on first start |
| `LOG_LEVEL` | INFO | log detail for pipeline and simulator |

Logs go to stdout: `make logs` (or `docker compose logs -f pipeline`). Each
run is also recorded in the `gold/pipeline_runs` table. For the live view the
pipeline writes `data/control/status.json` (current stage) and
`data/control/history.jsonl` (one line per stage); the **Run now** button drops
a `run_now` file there, which the sleeping loop checks every second.

## What is inside

| Service | Role |
| --- | --- |
| `postgres` | Web store OLTP database (`web_orders`, `products`) |
| `simulator` | Generates history and live traffic for all three channels, plus dirty data |
| `pipeline` | PySpark + Delta Lake: bronze → silver → gold every 30 seconds (configurable); writes its live status to `data/control` |
| `dashboard` | Streamlit, two tabs (live pipeline view, sales); reads Delta tables with delta-rs; English / Vietnamese toggle |

**Sources** look different on purpose:

- **Web store**: rows in Postgres that are inserted, then updated as orders move
  `pending → paid → shipped → delivered` (or `cancelled` / `returned`).
- **Marketplace**: CSV exports with their own column names (`order_sn`,
  `deal_price`), status codes (`READY_TO_SHIP`) and epoch timestamps. Status
  changes arrive as new rows in later files; some rows are exported twice.
- **Retail stores**: JSON-lines receipts with nested line items, and separate
  refund events that point back to an earlier receipt.

**Layers**

- **Bronze** keeps each source as-is, append-only, with `_source_file` and
  `_ingested_at`.
- **Silver** maps all channels to one `order_lines` schema, quarantines invalid
  rows, deduplicates and `MERGE`s so the newest version of each line wins.
- **Gold** builds the business tables the dashboard reads: daily sales, channel
  summary, product performance, customer segments, data quality.

## Practices demonstrated

| Practice | Where |
| --- | --- |
| Incremental ingestion with a watermark (`updated_at`), stepped back by a safety margin | `pipeline/bronze.py` `ingest_web` |
| Ingest only new files, write files atomically | `bronze.py` `new_files`, `simulator` `write_atomic` |
| Medallion layers: raw bronze, cleaned silver, business gold | `pipeline/` |
| Idempotent processing: re-running never double counts | `MERGE` in `silver.py`, overwrite in `gold.py`, `make rerun` |
| Upserts and late updates: older versions never overwrite newer ones | `merge_lines` (`s.updated_ts > t.updated_ts`) |
| Deletes as status changes (refunds applied to earlier receipts) | `merge_refunds` |
| Bad data handling: invalid values, unknown SKUs, malformed JSON → quarantine | `split_valid`, `quarantine` |
| Duplicate handling within and across batches | `latest_per_line` + `MERGE` |
| Entity resolution across channels (one phone, three formats) | `customer_key` |
| Time travel and table history | `make inspect` |
| Small-file compaction | `optimize` in `pipeline/main.py` |
| Run log and freshness monitoring | `gold/pipeline_runs`, dashboard **Data pipeline** tab |
| Live run status, stage history and a manual trigger | `Tracker` in `pipeline/main.py`, `data/control`, **Run now** |
| Config and credentials from environment, not code | `.env.example`, `docker-compose.yml` |

## Things to try

1. **Watch a run.** On the **Data pipeline** tab, press **Run now** and follow
   the lit stage from bronze to gold; the run appears as a new row in the run
   history.
2. **Idempotency.** Note the 30-day net revenue on **Sales**, run `make rerun`,
   refresh: the number does not move.
3. **Crash in the middle.** While a stage is lit, `docker compose kill pipeline`.
   The run history shows the unfinished stage and, after a few minutes, the
   state turns **Stalled**. `docker compose start pipeline`: it picks up from
   the last checkpoint.
4. **A late status change.** In Postgres, mark a delivered order as returned
   (`UPDATE web_orders SET status='returned', updated_at=now() WHERE order_id=1;`).
   The next run moves it out of net revenue.
5. **Time travel.** `make inspect` shows every `MERGE` into silver and lets you
   compare the table at version 1 with the latest version.
