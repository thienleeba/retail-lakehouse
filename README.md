# retail-lakehouse

A small, runnable data engineering practice project: sales from three channels
(web store, marketplace, retail stores) land in one Delta Lake lakehouse and
feed a single sales dashboard. Everything runs on a laptop with Docker Compose.

## Architecture

![Architecture](docs/architecture.svg)

<details>
<summary>Same diagram in Mermaid</summary>

```mermaid
flowchart LR
  subgraph sources["Sources (simulated)"]
    web["Web store<br/>Postgres · web_orders"]
    mkt["Marketplace<br/>CSV exports"]
    pos["Retail stores (POS)<br/>JSON-lines receipts"]
  end

  lmkt["landing/<br/>marketplace/*.csv"]
  lpos["landing/<br/>pos/*.jsonl"]

  subgraph bronze["Bronze · raw, append-only"]
    b_web["web_orders"]
    b_mkt["marketplace_orders"]
    b_pos["pos_receipts"]
  end

  subgraph silver["Silver"]
    dim["dim_product<br/>MERGE from Postgres"]
    lines["order_lines<br/>one schema · dedup · MERGE latest"]
    quar["quarantine<br/>rejected rows + reason"]
  end

  gold["Gold · rebuilt each run<br/><br/>daily_sales<br/>channel_summary<br/>product_performance<br/>customer_segments<br/>quarantine_summary<br/>pipeline_runs"]

  dash["Dashboard<br/>Streamlit :8501"]

  web -- "watermark on updated_at" --> b_web
  mkt --> lmkt -- "new files" --> b_mkt
  pos --> lpos -- "new files" --> b_pos
  b_web --> lines
  b_mkt --> lines
  b_pos --> lines
  b_pos -. "malformed" .-> quar
  dim -- "validate sku" --> lines
  lines -. "rejected" .-> quar
  lines --> gold
  dim --> gold
  quar --> gold
  gold --> dash

  classDef src fill:#eff6ff,stroke:#3b82f6,color:#0f172a
  classDef land fill:#f8fafc,stroke:#64748b,color:#0f172a
  classDef brz fill:#fdf3e7,stroke:#c2783a,color:#0f172a
  classDef slv fill:#f1f5f9,stroke:#64748b,color:#0f172a
  classDef bad fill:#fef2f2,stroke:#dc2626,color:#0f172a
  classDef gld fill:#fefce8,stroke:#ca8a04,color:#0f172a
  classDef app fill:#ecfdf5,stroke:#059669,color:#0f172a
  class web,mkt,pos src
  class lmkt,lpos land
  class b_web,b_mkt,b_pos brz
  class dim,lines slv
  class quar bad
  class gold gld
  class dash app
```

</details>

For a step-by-step explanation of the data, the layers and the design choices,
see the [project walkthrough](docs/walkthrough.md).

## The business problem

A coffee & lifestyle brand sells through its own web store, a marketplace and
three retail stores. Each channel has its own report, its own column names and
its own idea of what an order is. Answering simple questions such as *"how much
did we really sell last week?"* or *"which products come back the most?"* means
merging three exports by hand, and the numbers never quite match.

This project replaces that with one pipeline:

| Before | After |
| --- | --- |
| Three separate reports, merged by hand | One dashboard for all channels |
| Revenue includes cancelled and returned orders | Net revenue, after returns and platform fees |
| Same customer counted once per channel | One customer key across channels (hashed phone) |
| Bad rows silently break totals | Bad rows quarantined with a reason |
| Numbers refreshed when someone has time | Refreshed every 30 seconds |

The simulated data contains a real insight to find: logo tees sold on the
marketplace have a much higher return rate than anything else (sizing issues).

## Run it

Requirements: Docker with Compose, about 4 GB of free memory.

```bash
make up        # or: docker compose up -d --build
```

Then open <http://localhost:8501>. The simulator first back-fills 30 days of
history, and the first pipeline run takes a minute or two. After that, new
orders appear every few seconds.

```bash
make logs      # follow simulator and pipeline
make inspect   # Delta table history + time travel on silver.order_lines
make rerun     # run one extra pipeline cycle: totals must not change
make down      # stop (data is kept)
make reset     # stop and delete all data
```

Postgres is exposed on `localhost:5433` (user/password `shop`) if you want to
poke at the web store's source tables.

## What is inside

| Service | Role |
| --- | --- |
| `postgres` | Web store OLTP database (`web_orders`, `products`) |
| `simulator` | Generates history and live traffic for all three channels, plus dirty data |
| `pipeline` | PySpark + Delta Lake: bronze → silver → gold every 30 seconds |
| `dashboard` | Streamlit, reads gold tables with delta-rs; English / Vietnamese toggle |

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
| Run log and freshness monitoring | `gold/pipeline_runs`, dashboard "Data quality" |
| Config and credentials from environment, not code | `.env.example`, `docker-compose.yml` |

## Things to try

1. **Idempotency.** Note the 30-day net revenue, run `make rerun`, refresh:
   the number does not move.
2. **Crash in the middle.** `docker compose kill pipeline`, wait a minute,
   `docker compose start pipeline`. It picks up from the last checkpoint.
3. **A late status change.** In Postgres, mark a delivered order as returned
   (`UPDATE web_orders SET status='returned', updated_at=now() WHERE order_id=1;`).
   The next run moves it out of net revenue.
4. **Time travel.** `make inspect` shows every `MERGE` into silver and lets you
   compare the table at version 1 with the latest version.
