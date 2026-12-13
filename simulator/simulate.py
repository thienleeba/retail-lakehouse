"""Sales channel simulator for a small coffee & lifestyle brand.

Three channels, three very different sources:

- web:          an OLTP Postgres database; orders are inserted, then updated
                as they move through pending -> paid -> shipped -> delivered.
- marketplace:  CSV exports dropped into a landing folder, with the
                marketplace's own column names, status codes and epoch times.
- pos:          JSON-lines receipts from retail stores, with nested line items
                and separate refund events.

On first start it back-fills HISTORY_DAYS of history, then keeps producing
live traffic. Each source injects realistic problems (duplicate exports,
bad values, unknown SKUs, malformed JSON, late status changes) so the
pipeline has real cleaning work to do.
"""

from __future__ import annotations

import csv
import json
import logging
import os
import random
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from pathlib import Path

import psycopg

DB_DSN = os.environ.get("DB_DSN", "postgresql://shop:shop@localhost:5432/shop")
LANDING = Path(os.environ.get("LANDING_DIR", "./data/landing"))


def parse_range(value: str, cast=int) -> tuple:
    """'15' -> (15, 15); '10-20' -> (10, 20). Live traffic is random, but always inside these bounds."""
    low, _, high = value.partition("-")
    low, high = cast(low), cast(high or low)
    return min(low, high), max(low, high)


TICK_SECONDS = parse_range(os.environ.get("SIM_TICK_SECONDS", "10-20"), float)
WEB_ORDERS = parse_range(os.environ.get("SIM_WEB_ORDERS_PER_TICK", "0-2"))
MKT_ORDERS = parse_range(os.environ.get("SIM_MKT_ORDERS_PER_TICK", "0-3"))
POS_ORDERS = parse_range(os.environ.get("SIM_POS_ORDERS_PER_TICK", "0-2"))
HISTORY_DAYS = int(os.environ.get("SIM_HISTORY_DAYS", "30"))
DIRTY_RATE = float(os.environ.get("SIM_DIRTY_RATE", "0.02"))

LOCAL_TZ = timezone(timedelta(hours=7))
STORES = ["HCM01", "HCM02", "HN01"]
CATEGORY_WEIGHT = {"coffee": 5, "tea": 2, "equipment": 1, "drinkware": 2, "apparel": 2}
MKT_STATUS = {
    "pending": "UNPAID",
    "paid": "READY_TO_SHIP",
    "shipped": "SHIPPED",
    "delivered": "COMPLETED",
    "cancelled": "CANCELLED",
    "returned": "RETURNED",
}
NEXT_STATUS = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}

log = logging.getLogger("simulator")


@dataclass(frozen=True)
class Product:
    sku: str
    category: str
    price: int


@dataclass(frozen=True)
class Customer:
    email: str
    phone9: str  # national number without the leading 0 / +84

    def phone_for(self, channel: str) -> str | None:
        """Each channel stores phone numbers in its own format."""
        p = self.phone9
        if channel == "web":
            return "0" + p
        if channel == "marketplace":
            return "+84" + p
        # Store members give their phone only ~60% of the time.
        if random.random() < 0.4:
            return None
        return f"84 {p[:3]} {p[3:6]} {p[6:]}"


def make_customers(n: int = 600) -> tuple[list[Customer], list[float]]:
    rng = random.Random(42)
    customers = [
        Customer(email=f"customer{i:04d}@example.com", phone9="9" + f"{rng.randrange(10**8):08d}")
        for i in range(n)
    ]
    # Long tail: a few loyal customers buy often, most buy once or twice.
    weights = [1 / (i + 1) ** 0.6 for i in range(n)]
    return customers, weights


def return_prob(channel: str, category: str) -> float:
    if category == "apparel":
        # Sizing problems on the marketplace: the insight the dashboard should surface.
        return {"marketplace": 0.18, "web": 0.06, "pos": 0.02}[channel]
    return {"marketplace": 0.04, "web": 0.03, "pos": 0.01}[channel]


def settled_status(channel: str, category: str, age_days: int) -> str:
    if age_days <= 0:
        return random.choice(["pending", "paid", "paid"])
    if age_days <= 2:
        return random.choice(["paid", "shipped", "shipped", "delivered"])
    r = random.random()
    if r < 0.06:
        return "cancelled"
    if r < 0.06 + return_prob(channel, category):
        return "returned"
    return "delivered"


def write_atomic(path: Path, write) -> None:
    """Write to a temp name, then rename, so the pipeline never sees half a file."""
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        write(f)
    tmp.rename(path)


class Simulator:
    def __init__(self, conn: psycopg.Connection):
        self.conn = conn
        rows = conn.execute("SELECT sku, category, list_price::int FROM products").fetchall()
        self.products = [Product(*r) for r in rows]
        self.product_weights = [CATEGORY_WEIGHT[p.category] for p in self.products]
        self.customers, self.customer_weights = make_customers()
        self.open_mkt: dict[str, dict] = {}
        self.last_mkt_rows: list[dict] = []
        self.recent_receipts: deque[str] = deque(maxlen=200)
        (LANDING / "marketplace").mkdir(parents=True, exist_ok=True)
        (LANDING / "pos").mkdir(parents=True, exist_ok=True)

    # ---------- random helpers ----------

    def product(self) -> Product:
        return random.choices(self.products, self.product_weights)[0]

    def customer(self) -> Customer:
        return random.choices(self.customers, self.customer_weights)[0]

    # ---------- web (Postgres) ----------

    def insert_web(self, orders: list[tuple]) -> None:
        with self.conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO web_orders (customer_email, customer_phone, product_sku, quantity,"
                " unit_price, status, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                orders,
            )

    def web_order(self, created: datetime, status: str, updated: datetime) -> tuple:
        c, p = self.customer(), self.product()
        return (c.email, c.phone_for("web"), p.sku, random.choice([1, 1, 1, 2, 3]), p.price,
                status, created, updated)

    # ---------- marketplace (CSV) ----------

    def mkt_order(self, created: datetime) -> dict:
        c = self.customer()
        items = []
        for p in random.sample(self.products, k=random.choice([1, 1, 2, 3])):
            deal = round(p.price * random.choice([1, 1, 0.9, 0.85]) / 1000) * 1000
            items.append({"sku": p.sku, "category": p.category, "qty": random.choice([1, 1, 2]),
                          "price": deal})
        sn = f"MKT{created:%y%m%d}{uuid.uuid4().hex[:6].upper()}"
        return {"sn": sn, "phone": c.phone_for("marketplace"), "created": created, "items": items}

    def mkt_rows(self, order: dict, status: str, updated: datetime) -> list[dict]:
        rows = []
        for it in order["items"]:
            qty, price, sku = str(it["qty"]), str(it["price"]), it["sku"]
            if random.random() < DIRTY_RATE:
                bad = random.choice(["qty", "price", "sku"])
                qty = random.choice(["0", "-1"]) if bad == "qty" else qty
                price = "" if bad == "price" else price
                sku = "OLD-SKU-99" if bad == "sku" else sku
            rows.append({
                "order_sn": order["sn"],
                "item_sku": sku,
                "quantity": qty,
                "deal_price": price,
                "platform_fee": str(round(it["qty"] * it["price"] * 0.08)),
                "order_status": MKT_STATUS[status],
                "create_time": str(int(order["created"].timestamp())),
                "update_time": str(int(updated.timestamp())),
                "buyer_phone": order["phone"],
            })
        return rows

    def write_mkt(self, name: str, rows: list[dict]) -> None:
        if not rows:
            return
        if random.random() < 0.1 and self.last_mkt_rows:
            rows = rows + self.last_mkt_rows  # the marketplace re-exports old rows
        self.last_mkt_rows = rows[:5]

        def w(f):
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

        write_atomic(LANDING / "marketplace" / name, w)

    # ---------- POS (JSON lines) ----------

    def pos_receipt(self, paid: datetime) -> dict:
        store = random.choice(STORES)
        receipt_no = f"{store}-{paid:%y%m%d}-{uuid.uuid4().hex[:6].upper()}"
        lines = [{"sku": p.sku, "qty": random.choice([1, 1, 2]), "price": p.price}
                 for p in random.sample(self.products, k=random.choice([1, 2, 2, 3, 4]))]
        paid_at = None if random.random() < DIRTY_RATE / 2 else paid.isoformat()
        return {"type": "sale", "receipt_no": receipt_no, "store": store, "paid_at": paid_at,
                "member_phone": self.customer().phone_for("pos"), "lines": lines}

    def write_pos(self, name: str, events: list[dict]) -> None:
        if not events:
            return

        def w(f):
            for e in events:
                line = json.dumps(e)
                if random.random() < DIRTY_RATE / 4:
                    line = line[: len(line) // 2]  # truncated line from a flaky store link
                f.write(line + "\n")

        write_atomic(LANDING / "pos" / name, w)

    # ---------- history back-fill ----------

    def generate_history(self) -> None:
        now = datetime.now(LOCAL_TZ)
        first_day = now.date() - timedelta(days=HISTORY_DAYS)
        for d in range(HISTORY_DAYS):
            day = first_day + timedelta(days=d)
            age = (now.date() - day).days
            factor = (1.3 if day.weekday() >= 5 else 1.0) * (0.85 + 0.3 * d / HISTORY_DAYS)
            self.history_day(day, age, factor, now)
            log.info("history %s done", day)

    def history_day(self, day: date, age: int, factor: float, now: datetime) -> None:
        def ts() -> datetime:
            return datetime.combine(day, dtime(8), LOCAL_TZ) + timedelta(
                seconds=random.randint(0, 14 * 3600))

        def settled_at(created: datetime) -> datetime:
            return min(now, created + timedelta(hours=random.randint(6, 96)))

        web = []
        for _ in range(int(25 * factor)):
            created = ts()
            o = self.web_order(created, "pending", created)
            cat = next(p.category for p in self.products if p.sku == o[2])
            status = settled_status("web", cat, age)
            web.append(o[:5] + (status, created, settled_at(created)))
        self.insert_web(web)

        rows = []
        for _ in range(int(45 * factor)):
            order = self.mkt_order(ts())
            cat = order["items"][0]["category"]
            rows += self.mkt_rows(order, settled_status("marketplace", cat, age),
                                  settled_at(order["created"]))
        self.write_mkt(f"mkt_export_{day:%Y%m%d}_history.csv", rows)

        events = []
        for _ in range(int(20 * factor)):
            r = self.pos_receipt(ts())
            events.append(r)
            cat = next(p.category for p in self.products if p.sku == r["lines"][0]["sku"])
            if r["paid_at"] and random.random() < return_prob("pos", cat) * 3:
                refunded = settled_at(datetime.fromisoformat(r["paid_at"]))
                events.append({"type": "refund", "receipt_no": r["receipt_no"],
                               "refunded_at": refunded.isoformat()})
        self.write_pos(f"pos_{day:%Y%m%d}_history.jsonl", events)

    # ---------- live traffic ----------

    def tick(self) -> None:
        now = datetime.now(LOCAL_TZ)
        stamp = f"{now:%Y%m%d_%H%M%S}"

        # Web: new orders, then move some open orders forward.
        new_web = random.randint(*WEB_ORDERS)
        if new_web:
            self.insert_web([self.web_order(now, "pending", now) for _ in range(new_web)])
        open_orders = self.conn.execute(
            "SELECT order_id, status FROM web_orders WHERE status IN ('pending','paid','shipped')"
            " ORDER BY random() LIMIT 3").fetchall()
        for order_id, status in open_orders:
            if random.random() < 0.3:
                new = "cancelled" if status == "pending" and random.random() < 0.1 else NEXT_STATUS[status]
                self.conn.execute("UPDATE web_orders SET status=%s, updated_at=%s WHERE order_id=%s",
                                  (new, now, order_id))
        if random.random() < 0.03:
            # A customer returns a recent delivery: an update to an "old" row.
            self.conn.execute(
                "UPDATE web_orders SET status='returned', updated_at=%s WHERE order_id = ("
                " SELECT order_id FROM web_orders WHERE status='delivered'"
                " AND updated_at > now() - interval '3 days' ORDER BY random() LIMIT 1)", (now,))

        # Marketplace: new orders plus status changes, exported as one CSV per tick.
        rows = []
        new_mkt = random.randint(*MKT_ORDERS)
        for _ in range(new_mkt):
            order = self.mkt_order(now)
            order["status"] = "pending"
            self.open_mkt[order["sn"]] = order
            rows += self.mkt_rows(order, "pending", now)
        for sn in random.sample(list(self.open_mkt), k=min(3, len(self.open_mkt))):
            order = self.open_mkt[sn]
            if random.random() < 0.3:
                order["status"] = NEXT_STATUS[order["status"]]
                if order["status"] == "delivered" and random.random() < return_prob(
                        "marketplace", order["items"][0]["category"]):
                    order["status"] = "returned"
                rows += self.mkt_rows(order, order["status"], now)
                if order["status"] in ("delivered", "returned"):
                    del self.open_mkt[sn]
        self.write_mkt(f"mkt_export_{stamp}.csv", rows)

        # Stores: receipts, and the occasional refund of a recent one.
        events = []
        new_pos = random.randint(*POS_ORDERS)
        for _ in range(new_pos):
            r = self.pos_receipt(now)
            events.append(r)
            self.recent_receipts.append(r["receipt_no"])
        if self.recent_receipts and random.random() < 0.02:
            events.append({"type": "refund", "receipt_no": random.choice(self.recent_receipts),
                           "refunded_at": now.isoformat()})
        self.write_pos(f"pos_{stamp}.jsonl", events)
        log.debug("tick: new orders web=%d marketplace=%d pos=%d", new_web, new_mkt, new_pos)


def connect() -> psycopg.Connection:
    for attempt in range(30):
        try:
            return psycopg.connect(DB_DSN, autocommit=True)
        except psycopg.OperationalError:
            log.info("waiting for Postgres (attempt %d)", attempt + 1)
            time.sleep(2)
    raise SystemExit("Postgres is not reachable")


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    sim = Simulator(connect())
    marker = LANDING / ".history_done"
    if not marker.exists():
        log.info("back-filling %d days of history", HISTORY_DAYS)
        sim.generate_history()
        marker.touch()
    log.info("live traffic every %s-%ss; new orders per tick web %s, marketplace %s, pos %s",
             *TICK_SECONDS, WEB_ORDERS, MKT_ORDERS, POS_ORDERS)
    while True:
        sim.tick()
        time.sleep(random.uniform(*TICK_SECONDS))


if __name__ == "__main__":
    main()
