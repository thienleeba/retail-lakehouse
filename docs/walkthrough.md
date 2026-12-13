# Project walkthrough

This document explains how retail-lakehouse works and why it is built the way
it is. The [README](../README.md) covers the business case (pain points, what
the dashboard answers) and how to run it.

## 1. The situation

A small coffee & lifestyle brand sells in three places:

- its own **web store**,
- a **marketplace**, where it is one shop among thousands,
- three **retail stores** with a point-of-sale (POS) system.

Every channel keeps its own data in its own shape. The owner wants to answer a
few plain questions every day:

- How much did we actually earn, after cancellations, returns and platform fees?
- Which channel is growing, and which products sell best?
- Which products come back too often?
- Who are our repeat customers, even when they buy in different places?

None of these can be answered from one channel alone. The data has to be
brought together first, and it has to be cleaned along the way.

## 2. What the data looks like

The simulator produces the three sources. They differ on purpose, the way real
sources do.

**Web store** (a Postgres table). One row per order. The row is inserted when
the order is placed and **updated** as it moves on:

| order_id | customer_phone | product_sku | quantity | unit_price | status | updated_at |
| --- | --- | --- | --- | --- | --- | --- |
| 822 | 0945176955 | MG-CER-350 | 2 | 150000 | pending | 2026-12-13 14:42:04 |

**Marketplace** (CSV files dropped every few seconds). Different column names,
status codes in capitals, times as epoch seconds, phone with `+84`. When an
order changes status, the marketplace exports the row again in a later file:

```csv
order_sn,item_sku,quantity,deal_price,platform_fee,order_status,create_time,update_time,buyer_phone
MKT261213EAB9B6,CF-ARA-250,2,130000,20800,UNPAID,1797172924,1797172924,+84935935572
```

**Retail stores** (JSON lines). One receipt holds several products. A refund is
a separate event that points back to an earlier receipt:

```json
{"type": "sale", "receipt_no": "HCM01-261113-FBBEBE", "paid_at": "2026-11-13T20:19:34+07:00",
 "member_phone": null, "lines": [{"sku": "CF-DRIP-10", "qty": 1, "price": 89000}, ...]}
{"type": "refund", "receipt_no": "HCM01-261113-FBBEBE", "refunded_at": "2026-11-15T10:02:11+07:00"}
```

The simulator also injects the problems that real feeds have: a row exported
twice, a quantity of `-1`, an empty price, a product code that no longer
exists, a receipt without a payment time, and a JSON line cut in half.

## 3. The pipeline in one picture

![Architecture](architecture.svg)

The pipeline runs every 30 seconds by default and moves data through three layers. Each
layer has one job.

### Bronze: copy, don't judge

Bronze keeps a faithful copy of every source, append-only, plus two columns:
which file a row came from and when it was ingested. Nothing is fixed here.
If a later step has a bug, bronze still holds the original data to rebuild from.

Two ways of reading new data are used, depending on the source:

- **Web store: a watermark.** The pipeline remembers the highest `updated_at`
  it has copied. Each run asks Postgres only for rows changed since then. It
  first fixes the upper bound (`max(updated_at)` right now), copies the rows in
  between, and moves the watermark **only after** the copy is written. If the
  run crashes halfway, the next run copies the same rows again, which is safe
  because silver removes duplicates. The watermark is also stepped back by a few
  seconds, so a transaction that commits slightly late is not skipped.
- **Files: a list of what was already read.** The pipeline records every file
  name it has ingested and only reads the new ones. The simulator writes each
  file under a temporary name and renames it when complete, so the pipeline
  never reads half a file.

### Silver: one clean table

Silver turns three shapes into one table, `order_lines`, with the same columns
for every channel: order id, channel, customer, product, quantity, price, fee,
status, order time, last update time.

Four things happen on the way in:

1. **Mapping.** Column names, status codes and time formats are translated.
   `READY_TO_SHIP` becomes `paid`, an epoch number becomes a timestamp, a POS
   receipt is split into one row per product.
2. **Validation.** A row with no order time, a quantity of zero or less, no
   price, an unknown status or an unknown product is not dropped silently. It
   goes to a `quarantine` table with the reason, so someone can look at it.
3. **Deduplication.** If the same line appears several times in one batch, only
   the newest version is kept.
4. **MERGE.** The batch is merged into `order_lines` by line id. A new line is
   inserted. An existing line is updated **only if the incoming version is
   newer** (`updated_ts` is later). This one condition handles duplicates, re-runs
   and late, out-of-order updates: an old status arriving after a new one can
   never overwrite it. POS refunds are merged the same way and flip the original
   receipt's lines to `returned`.

Silver also recognises the same customer across channels. The web store stores
`0912…`, the marketplace `+84912…`, the stores `84 912 …`. Keeping only the last
nine digits and hashing them gives one `customer_key` per person, without
keeping the phone number itself in the analytics tables.

### Gold: answers, rebuilt every time

Gold holds the tables the dashboard reads: sales per day and channel, a
30-day channel summary, product performance, customer segments, a quarantine
summary and a log of pipeline runs.

Gold is rebuilt from silver on every run instead of being updated in place.
With this data size a full rebuild takes a few seconds, and it removes a whole
class of bugs: the same silver always produces the same gold.

Business rules live here. Net revenue counts only orders that are paid, shipped
or delivered, minus the platform fee. Return rate is returned lines divided by
delivered plus returned lines. Customer segments use order count and days since
the last order.

## 4. Why re-running is safe

A pipeline will be re-run: after a crash, after a fix, by mistake. Each layer is
built so that running it twice gives the same result as running it once.

| Layer | What makes it safe to repeat |
| --- | --- |
| Bronze | May contain duplicates by design; the watermark and file list only move after a successful write |
| Silver | `MERGE` by line id, update only when newer |
| Gold | Full rebuild from silver |

You can check it yourself: note the revenue, run `make rerun`, and compare. The
count of rows in silver also always equals the count of distinct line ids.

## 5. Reading the dashboard

The app has two dashboards. **Sales** is for business users:

![Sales dashboard](dashboard.png)

- **Top row**: net revenue over the last 30 complete days (with the change versus
  the week before), revenue today so far, orders, average order value, return
  rate, and the share of customers who bought in more than one channel.
- **Net revenue by day**: one band per channel, complete days only.
- **Return-rate watchlist**: product and channel pairs with a return rate of 10%
  or more. In the simulated data, the logo tees and cap sold on the marketplace
  show up here, which is the kind of finding that leads to a business action
  (a better size chart on the marketplace listing).
**Data pipeline** is for engineers: the infrastructure under the sales numbers. It reads a small
status file the pipeline rewrites at every stage:

![Data pipeline dashboard](pipeline.png)

- **Flow**: one checkpoint per layer with the numbers from the last run. The
  colour shows only the state: green once passed, faded green while running,
  red if it failed, grey while waiting its turn.
- **Run history**: each past run as a row of bars, one per stage, so a slow
  stage is easy to spot. The **Runs** table lists each run as Passed, Failed or
  Running, and whether the timer or **Run now** started it.
- **Data quality**: how many rows were quarantined and why.
- **Delta tables**: the current version, row count and last operation of each
  table. Every write is a new version, which is what makes time travel work.

The EN | VI control in the top right changes every label between English
(the default) and Vietnamese.
