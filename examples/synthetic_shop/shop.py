"""A made-up shop with faults planted on purpose, for trying `sounding compare`.

  python examples/synthetic_shop/shop.py /tmp/shop     # writes one folder per case
  sounding compare /tmp/shop/fanout/old.sql /tmp/shop/fanout/new.sql --key order_id --allow-billed

Every row is invented from a fixed seed. The queries carry their rows inline, so they read
no table and BigQuery bills 0 bytes for them.

`CASES` pairs a correct query with a changed one. Each case's `expect` is the answer key. It
comes from counting what `build()` planted, never from running a comparison, so it can catch a
comparison that is wrong.
"""

from __future__ import annotations

import datetime as dt
import random
import sys
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

SEED = 20260101
ORDERS = 200
CUSTOMERS = 60

COLUMNS = {
    "customers": {"customer_id": "INT64", "region": "STRING"},
    "orders": {"order_id": "INT64", "customer_id": "INT64", "ordered_at": "DATETIME", "status": "STRING",
               "amount": "NUMERIC", "discount": "NUMERIC", "weight_kg": "FLOAT64"},
    "payments": {"payment_id": "INT64", "order_id": "INT64", "method": "STRING", "paid": "NUMERIC"},
}


@dataclass(frozen=True)
class Shop:
    tables: dict[str, list[tuple]]
    split_payments: int     # orders paid in two parts, so joining payments repeats them
    orphans: int            # orders whose customer is missing
    late_evening: int       # orders between 00:00 and 08:00 UTC, the day before in UTC-8
    discounted: int         # orders with a discount above zero
    no_discount: int        # orders whose discount is NULL
    cancelled: int
    facts: dict = field(default_factory=dict)


def build() -> Shop:
    """The same rows every time. Each fault is planted on a chosen set of orders."""
    rng = random.Random(SEED)
    ids = list(range(1, ORDERS + 1))
    split, orphans, late = (set(rng.sample(ids, n)) for n in (7, 5, 23))
    discounted = set(rng.sample(ids, 40))
    no_discount = set(rng.sample(sorted(set(ids) - discounted), 11))
    cancelled = set(rng.sample(ids, 18))
    customers = [(c, rng.choice(["north", "south", "east", "west"])) for c in range(1, CUSTOMERS + 1)]
    orders, payments = [], []
    for i in ids:
        hour = rng.randrange(0, 8) if i in late else rng.randrange(8, 24)
        placed = dt.datetime(2026, 1, 1) + dt.timedelta(days=rng.randrange(90), hours=hour, minutes=rng.randrange(60))
        amount = Decimal(rng.randrange(500, 50_000)) / 100
        discount = Decimal(rng.randrange(100, 400)) / 100 if i in discounted else None if i in no_discount else Decimal(0)
        orders.append((i, 9000 + i if i in orphans else rng.randint(1, CUSTOMERS), placed,
                       "cancelled" if i in cancelled else "complete", amount, discount,
                       round(rng.uniform(0.1, 30), 3)))
        parts = [amount / 2, amount - amount / 2] if i in split else [amount]
        payments += [(len(payments) + n, i, rng.choice(["card", "cash"]), part) for n, part in enumerate(parts, 1)]
    totals = {"amount": sum(o[4] for o in orders), "discount": sum(o[5] or 0 for o in orders),
              "split_amount": sum(o[4] for o in orders if o[0] in split),
              "orphan_amount": sum(o[4] for o in orders if o[0] in orphans)}
    return Shop({"customers": customers, "orders": orders, "payments": payments}, len(split), len(orphans),
                len(late), len(discounted), len(no_discount), len(cancelled), totals)


@dataclass(frozen=True)
class Case:
    """`expect` lists only differences. A count left out must be zero, and a column left out must match."""
    story: str
    old: str
    new: str
    key: str = "order_id"
    verdict: str = "different"
    expect: dict = field(default_factory=dict)
    changed: dict = field(default_factory=dict)          # column -> rows whose value changed
    became_null: dict = field(default_factory=dict)
    totals: dict = field(default_factory=dict)           # column -> new total minus old total
    schema: dict = field(default_factory=dict)


def cases(shop: Shop) -> dict[str, Case]:
    f = shop.facts
    base = "SELECT order_id, customer_id, status, amount FROM orders"
    joined = ("SELECT o.order_id, o.amount, c.region FROM orders AS o\n"
              "{} JOIN customers AS c ON c.customer_id = o.customer_id")
    return {
        "refactor": Case(
            "The query is rewritten with a CTE and a different column order. Nothing should change.",
            base, f"WITH picked AS ({base} WHERE TRUE)\nSELECT amount, status, order_id, customer_id FROM picked",
            verdict="same"),
        "float_noise": Case(
            "The same weight is computed in a different order, so only the last digits move.",
            "SELECT order_id, weight_kg * 0.1 * 3 AS weight FROM orders",
            "SELECT order_id, weight_kg * 3 * 0.1 AS weight FROM orders", verdict="same"),
        "fanout": Case(
            "Joining payments repeats every order that was paid in two parts.",
            "SELECT order_id, amount FROM orders",
            "SELECT o.order_id, o.amount FROM orders AS o\nJOIN payments AS p ON p.order_id = o.order_id",
            expect={"keys_multiplied": shop.split_payments, "rows_difference": shop.split_payments},
            totals={"amount": f["split_amount"]}),
        "lost_rows": Case(
            "A LEFT JOIN became an INNER JOIN, which drops orders whose customer is missing.",
            joined.format("LEFT"), joined.format("INNER"),
            expect={"keys_lost": shop.orphans, "rows_difference": -shop.orphans},
            totals={"amount": -f["orphan_amount"]}),
        "filter_removed": Case(
            "The filter on cancelled orders was dropped.",
            "SELECT order_id, status FROM orders WHERE status = 'complete'",
            "SELECT order_id, status FROM orders",
            expect={"keys_added": shop.cancelled, "rows_difference": shop.cancelled}),
        "time_zone": Case(
            "The order date moved from UTC to UTC-8, so orders before 08:00 UTC land on the day before.",
            "SELECT order_id, CAST(ordered_at AS DATE) AS order_date FROM orders",
            "SELECT order_id, CAST(ordered_at - INTERVAL 8 HOUR AS DATE) AS order_date FROM orders",
            changed={"order_date": shop.late_evening}),
        "null_poisoning": Case(
            "COALESCE was removed, so a missing discount makes the net amount NULL.",
            "SELECT order_id, amount - COALESCE(discount, 0) AS net FROM orders",
            "SELECT order_id, amount - discount AS net FROM orders",
            changed={"net": shop.no_discount}, became_null={"net": shop.no_discount},
            totals={"net": -sum(o[4] for o in shop.tables["orders"] if o[5] is None)}),
        "wrong_sign": Case(
            "The discount is added instead of taken off.",
            "SELECT order_id, amount - COALESCE(discount, 0) AS net FROM orders",
            "SELECT order_id, amount + COALESCE(discount, 0) AS net FROM orders",
            changed={"net": shop.discounted}, totals={"net": 2 * f["discount"]}),
        "columns_changed": Case(
            "One column is dropped, one is added, and one turns from a number into text.",
            "SELECT order_id, status, amount, customer_id FROM orders",
            "SELECT order_id, amount, CAST(customer_id AS STRING) AS customer_id, discount FROM orders",
            schema={"removed": ["status"], "added": ["discount"], "retyped": ["customer_id"]}),
        "key_not_unique": Case(
            "Customers place many orders, so customer_id cannot pair the rows one to one.",
            "SELECT customer_id, amount FROM orders", "SELECT customer_id, amount FROM orders",
            key="customer_id", verdict="inconclusive"),
    }


def problems(case: Case, result: dict) -> list[str]:
    """Where a finished comparison disagrees with the answer key. Empty means it found exactly the fault."""
    if result["status"] != "complete":
        return [f"status is {result['status']}: {result.get('error')}"]
    n = result["counts"]
    columns = {c["column"]: c for c in result["columns"]}
    found = {"verdict": result["verdict"]}
    wanted: dict = {"verdict": case.verdict}
    if case.verdict != "inconclusive":
        found |= {k: n[k] for k in ("keys_added", "keys_lost", "keys_multiplied", "keys_reduced")}
        found |= {"rows_difference": n["rows_new"] - n["rows_old"],
                  "changed": {k: c["changed"] for k, c in columns.items() if c["changed"]},
                  "became_null": {k: c["became_null"] for k, c in columns.items() if c["became_null"]},
                  "totals": {k: Decimal(str(c["total_new"])) - Decimal(str(c["total_old"]))
                             for k, c in columns.items() if c.get("total_changed")},
                  "added": result["schema"]["added"], "removed": result["schema"]["removed"],
                  "retyped": [c["column"] for c in result["schema"]["retyped"]]}
        wanted |= dict.fromkeys(("keys_added", "keys_lost", "keys_multiplied", "keys_reduced", "rows_difference"), 0)
        wanted |= case.expect | {"changed": case.changed, "became_null": case.became_null, "totals": case.totals}
        wanted |= {k: case.schema.get(k, []) for k in ("added", "removed", "retyped")}
    return [f"{k}: expected {wanted[k]}, found {found[k]}" for k in wanted if found[k] != wanted[k]]


def literal(value, kind: str) -> str:
    if value is None:
        return "NULL"
    if kind == "STRING":
        return f"'{value}'"
    if kind == "DATETIME":
        return f"DATETIME '{value:%Y-%m-%d %H:%M:%S}'"
    return f"NUMERIC '{value}'" if kind == "NUMERIC" else repr(value)


def inline(shop: Shop, query: str) -> str:
    """The query with the tables it names spelled out as rows, so it runs on BigQuery without any table."""
    parts = []
    for table, columns in COLUMNS.items():
        if table not in query.replace("\n", " ").split(" "):
            continue
        kinds = list(columns.values())
        rows = ",\n  ".join("(" + ", ".join(map(literal, row, kinds)) + ")" for row in shop.tables[table])
        shape = ", ".join(f"{name} {kind}" for name, kind in columns.items())
        parts.append(f"{table} AS (SELECT * FROM UNNEST(ARRAY<STRUCT<{shape}>>[\n  {rows}]))")
    return "WITH " + ",\n".join(parts) + f"\nSELECT * FROM (\n{query}\n)"


def main(folder: str) -> None:
    shop = build()
    for name, case in cases(shop).items():
        target = Path(folder) / name
        target.mkdir(parents=True, exist_ok=True)
        (target / "old.sql").write_text(inline(shop, case.old) + "\n")
        (target / "new.sql").write_text(inline(shop, case.new) + "\n")
        print(f"{target}  --key {case.key}\n    {case.story}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python shop.py FOLDER")
    main(sys.argv[1])
