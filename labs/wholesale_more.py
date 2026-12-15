"""The wholesaler of the course: the data of Labs 1.3, 1.4, 2.4 and 4.4, derived from the course's extracts.

    uv run python wholesale_more.py          # writes the files below when they are missing
    uv run python wholesale_more.py --force  # writes them again

Standard library only, seed 3061: every run writes the same files. It reads the extracts that wholesale_data.py
wrote and never changes them. Nothing here is real.

    data/raw/crm/credit_limit_history.csv   every credit limit of every customer, with the day it took effect
    data/raw/crm/customer_accounts.csv      the CRM's current row per customer (31 October): status and limit
    data/raw/extracts/weekly/order_lines_2026-11-07.csv        the first November week, after the order app's release
    data/raw/extracts/weekly/order_lines_2026-11-07_fixed.csv  the same week as the producer re-sent it
    data/reference/query_log.json           a week of queries against the order lines (Lab 1.4)

Planted (the answer key lists the numbers):
13. The CRM's current row knows the future: dormant status and cut credit limits were set on 28 October. Lab 1.3.
14. The November order-line batch passes every schema test but changed silently: discount_pct renamed to
    discount_percent, blank units filled with the default 'piece', prices sent with 15% VAT. Lab 2.4.
15. The sales app's own feature code counts cancelled orders, counts the order being scored and ignores the
    discount. Lab 4.4 (the code is in the lab, not in the data).
"""
from __future__ import annotations

import csv
import json
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

LABS = Path(__file__).resolve().parent
RAW = LABS / "data" / "raw"
REF = LABS / "data" / "reference"
SEED = 3061
REVIEW_DAY = date(2026, 10, 28)       # the credit review that set dormant status and cut limits
DORMANT_AFTER = 21                     # days without a confirmed order before the review
STEPS = [20000, 50000, 100000, 250000]
VAT = 0.15
WEEK_START, WEEK_END = date(2026, 11, 1), date(2026, 11, 7)


def read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def credit(rng, customers, orders):
    """Credit limit history from 1 July, a few changes inside the quarter, and the review of 28 October."""
    last = {}
    for o in orders:
        if o["status"] == "confirmed":
            d = date.fromisoformat(o["order_date"])
            last[o["customer_id"]] = max(last.get(o["customer_id"], d), d)
    history, accounts = [], []
    for c in sorted(customers, key=lambda r: r["customer_id"]):
        cid, limit = c["customer_id"], int(c["credit_limit_sar"])
        history.append({"customer_id": cid, "credit_limit_sar": limit, "valid_from": "2026-07-01"})
        if rng.random() < .18:                                   # an ordinary change inside the quarter
            day = date(2026, 8, 1) + timedelta(days=rng.randrange(0, 80))
            i = STEPS.index(limit)
            limit = STEPS[min(i + 1, 3)] if (rng.random() < .6 or i == 0) else STEPS[i - 1]
            history.append({"customer_id": cid, "credit_limit_sar": limit, "valid_from": day.isoformat()})
        quiet = (REVIEW_DAY - last.get(cid, date(2026, 7, 1))).days > DORMANT_AFTER
        status = "dormant" if quiet else "active"
        if quiet and limit > STEPS[0]:
            limit = STEPS[0]
            history.append({"customer_id": cid, "credit_limit_sar": limit, "valid_from": REVIEW_DAY.isoformat()})
        accounts.append({"customer_id": cid, "account_status": status, "credit_limit_sar": limit,
                         "updated_at": f"{REVIEW_DAY.isoformat()}T09:00:00+03:00" if quiet else "2026-10-31T23:00:00+03:00"})
    history.sort(key=lambda r: (r["customer_id"], r["valid_from"]))
    return history, accounts


def november_week(rng, products, lines, orders):
    """One week of order lines sampled from October, renumbered, then changed by the order app's release."""
    by_order: dict[str, list] = {}
    for ln in lines:
        by_order.setdefault(ln["order_id"], []).append(ln)
    october = [o for o in orders if o["order_date"] >= "2026-10-01" and o["status"] == "confirmed"]
    pick = rng.sample(october, 400)
    units = {p["product_id"]: int(p["units_per_carton"]) for p in products}
    fixed, changed = [], []
    seen = set()
    for n, o in enumerate(sorted(pick, key=lambda r: r["order_id"])):
        oid = 60001 + n
        for ln in by_order[o["order_id"]]:
            key = (o["order_id"], ln["line_no"])
            if key in seen:                       # the extract repeats one day's lines: keep one copy
                continue
            seen.add(key)
            row = {"order_id": oid, "line_no": int(ln["line_no"]), "product_id": ln["product_id"], "unit": ln["unit"],
                   "qty": int(ln["qty"]), "unit_price_sar": float(ln["unit_price_sar"]), "discount_pct": int(ln["discount_pct"])}
            fixed.append(row)
            bad = dict(row)
            bad["discount_percent"] = bad.pop("discount_pct")       # renamed by the release
            bad["unit_price_sar"] = round(row["unit_price_sar"] * (1 + VAT), 2)   # now sent with VAT
            if row["unit"] == "carton" and rng.random() < .25:         # left blank by the clerk, filled by the default
                bad["unit"] = "piece"
            changed.append(bad)
    cols = ["order_id", "line_no", "product_id", "unit", "qty", "unit_price_sar", "discount_percent"]
    changed = [{c: r[c] for c in cols} for r in changed]
    return fixed, changed, units


QUERY_LOG = [
    {"query": "Q1", "who": "finance", "what": "margin by category for one month", "filters": ["month"], "runs_per_week": 40},
    {"query": "Q2", "who": "finance", "what": "margin by city for one month", "filters": ["month"], "runs_per_week": 25},
    {"query": "Q3", "who": "sales", "what": "one customer's lines over the last 90 days", "filters": ["customer_id", "order_date"], "runs_per_week": 60},
    {"query": "Q4", "who": "procurement", "what": "one product's quantities for one month", "filters": ["month", "product_id"], "runs_per_week": 30},
    {"query": "Q5", "who": "dashboard", "what": "revenue of the last seven days", "filters": ["order_date"], "runs_per_week": 70},
    {"query": "Q6", "who": "audit", "what": "every line of the quarter", "filters": [], "runs_per_week": 1},
]


def main(force: bool = False) -> Path:
    out = RAW / "crm" / "customer_accounts.csv"
    if out.exists() and not force:
        return RAW
    rng = random.Random(SEED)
    e = RAW / "extracts"
    customers, orders = read_csv(e / "customers.csv"), read_csv(e / "orders.csv")
    products, lines = read_csv(e / "products.csv"), read_csv(e / "order_lines.csv")
    history, accounts = credit(rng, customers, orders)
    write_csv(RAW / "crm" / "credit_limit_history.csv", history)
    write_csv(out, accounts)
    fixed, changed, _ = november_week(rng, products, lines, orders)
    write_csv(e / "weekly" / "order_lines_2026-11-07.csv", changed)
    write_csv(e / "weekly" / "order_lines_2026-11-07_fixed.csv", fixed)
    REF.mkdir(parents=True, exist_ok=True)
    (REF / "query_log.json").write_text(json.dumps(QUERY_LOG, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")
    return RAW


if __name__ == "__main__":
    main(force="--force" in sys.argv)
    print("wrote", (RAW / "crm").relative_to(LABS), (RAW / "extracts" / "weekly").relative_to(LABS), "data/reference/query_log.json")
