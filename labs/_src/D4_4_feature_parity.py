# %% [markdown]
# # Lab 4.4 · One feature, two paths
#
# Day 4 · Session 4 (Feature pipelines for training and serving) · 25 min. The reorder model from Lab 1.3 is trained
# on features computed in the warehouse. The sales app scores each order the moment it is saved, and the app team
# wrote its own code for the same three features. In this lab you replay 300 past orders through both paths, measure
# how often they disagree, find the causes, and replace both with one definition that serves the backfill and the
# single request alike.
#
# **AI-tutor.** An AI assistant may give hints in this lab; it does not write your queries, models or tests.
#
# **Reference state.** `Q.training_set(con)` builds Lab 1.3's training set (the batch path). The app's path reads the
# order database `data/raw/qafila_orders.sqlite`, as the app does.
#
# **Tasks**
# - [ ] 1 · Read both definitions and predict where they differ (4')
# - [ ] 2 · A parity test on 300 replayed orders (7')
# - [ ] 3 · Three causes, each counted (6')
# - [ ] 4 · One definition for the backfill and the request (8')
# - [ ] ✱ Stretch · Backfill a new feature without reading the future

# %%
import os, sys, subprocess
from pathlib import Path

IN_COLAB = "google.colab" in sys.modules
if IN_COLAB:
    REPO_URL = "https://github.com/SDAIAAcademy/ae-306.git"
    if not Path("/content/data-engineering").exists():
        subprocess.run(["git", "clone", "-q", REPO_URL, "/content/data-engineering"], check=True)
    os.chdir("/content/data-engineering/labs")
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "-r", "requirements-colab.txt"], check=True)
else:
    while not Path("qafila.py").exists() and Path.cwd() != Path.cwd().parent:
        os.chdir("..")  # solutions/ notebooks run from labs/
sys.path.insert(0, os.getcwd())

import inspect
import sqlite3
from datetime import datetime, timedelta

import pandas as pd
import qafila as Q

con = Q.warehouse()
batch = Q.training_set(con).df()
FEATURES = ["orders_30d", "revenue_30d", "days_since_prev"]
print(f"{len(batch):,} training rows from the batch path")
print(batch.head(3).to_string(index=False))

# %% [markdown]
# ## 1 · Read both definitions and predict where they differ (4')
#
# The batch path is `Q.TRAINING_SQL` (printed below). The app's path is `app_features`, the app team's code: it runs
# inside the sales app right after the order is saved and reads the order database directly.

# %%
APP_DB = sqlite3.connect(Q.RAW / "qafila_orders.sqlite")


def app_features(customer_id: str, at: str) -> dict:
    """The sales app's features for the order saved at `at` (ISO text, Riyadh time), as the app team wrote them."""
    since = (datetime.fromisoformat(at) - timedelta(days=30)).isoformat()
    n, rev = APP_DB.execute("""
        SELECT count(DISTINCT o.order_id), coalesce(sum(l.qty * l.unit_price_sar), 0)
        FROM orders o JOIN order_lines l ON l.order_id = o.order_id
        WHERE o.customer_id = ? AND o.created_at >= ? AND o.created_at <= ?""", (customer_id, since, at)).fetchone()
    prev = APP_DB.execute("SELECT max(created_at) FROM orders WHERE customer_id = ? AND created_at < ?",
                          (customer_id, at)).fetchone()[0]
    days = None if prev is None else round((datetime.fromisoformat(at) - datetime.fromisoformat(prev)).total_seconds() / 86400, 2)
    return {"orders_30d": n, "revenue_30d": round(rev, 2), "days_since_prev": days}


print(inspect.getsource(app_features))
print(Q.TRAINING_SQL[Q.TRAINING_SQL.index("past AS"):])

# %% [markdown]
# 🔍 Before you run anything, write down for each feature one difference you expect between the two paths. Look at
# the status filter, the comparison with `at`, and the revenue formula.

# %% [markdown]
# ## 2 · A parity test on 300 replayed orders (7')
#
# ✏️ **Exercise** · Write `parity(sample)`: for each row of `sample` (columns `customer_id`, `t` and the three batch
# features), call `app_features(customer_id, t_iso)` and return a DataFrame with, per feature, the batch value
# (`<f>_batch`), the app value (`<f>_app`) and `<f>_ok`, True when both are missing or they differ by at most 0.05 (sums of floating-point numbers in another order can move the last halala).
# `t_iso` is `t` in ISO text with its offset: `t.isoformat()` after `t.tz_convert("Asia/Riyadh")`.

# %%
sample = batch.sample(300, random_state=306).reset_index(drop=True)


# BEGIN SOLUTION
def parity(sample: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for r in sample.itertuples():
        at = pd.Timestamp(r.t).tz_convert("Asia/Riyadh").isoformat()
        app = app_features(r.customer_id, at)
        row = {"order_id": r.order_id, "customer_id": r.customer_id, "t": at}
        for f in FEATURES:
            b, a = getattr(r, f), app[f]
            row[f + "_batch"], row[f + "_app"] = b, a
            both_missing = pd.isna(b) and a is None
            row[f + "_ok"] = both_missing or (not pd.isna(b) and a is not None and abs(float(b) - float(a)) <= 0.05)
        rows.append(row)
    return pd.DataFrame(rows)
# END SOLUTION

# %%
try:
    report = parity(sample)
except NameError:  # safety net
    def parity(sample):
        rows = []
        for r in sample.itertuples():
            at = pd.Timestamp(r.t).tz_convert("Asia/Riyadh").isoformat()
            app = app_features(r.customer_id, at)
            row = {"order_id": r.order_id, "customer_id": r.customer_id, "t": at}
            for f in FEATURES:
                b, a = getattr(r, f), app[f]
                row[f + "_batch"], row[f + "_app"] = b, a
                row[f + "_ok"] = (pd.isna(b) and a is None) or (not pd.isna(b) and a is not None and abs(float(b) - float(a)) <= 0.05)
            rows.append(row)
        return pd.DataFrame(rows)
    report = parity(sample)
rates = {f: float(round(100 * (1 - report[f + "_ok"].mean()), 1)) for f in FEATURES}
print("mismatch rate per feature, percent of 300:", rates)
Q.check(len(report) == 300, "300 replayed orders")
Q.check(rates["orders_30d"] > 90 and 0 < rates["days_since_prev"] < 20, "the two paths disagree, on some features far more than others")

# %% [markdown]
# ## 3 · Three causes, each counted (6')
#
# The app counts orders `<= at`, so the order being scored is in its own history; it does not filter on status; and
# it sums `qty * unit_price_sar` without the discount.
#
# ✏️ **Exercise** · Prove the first two causes explain every `orders_30d` mismatch: write `CANCELLED_SQL`, which
# returns for each sampled `order_id` the number of **cancelled** orders of the same customer created in
# `[t - 30 days, t)`. Then the check below tests that `app - batch == 1 + cancelled` on every row.

# %%
con.register("sample_df", sample[["order_id", "customer_id", "t"]])
# BEGIN SOLUTION
CANCELLED_SQL = """
SELECT s.order_id, count(o.order_id) AS cancelled
FROM sample_df s LEFT JOIN raw.orders o
  ON o.customer_id = s.customer_id AND o.status = 'cancelled'
 AND CAST(o.created_at AS TIMESTAMPTZ) >= s.t - INTERVAL 30 DAY AND CAST(o.created_at AS TIMESTAMPTZ) < s.t
GROUP BY s.order_id"""
# END SOLUTION

# %%
try:
    cancelled = con.sql(CANCELLED_SQL).df()
except NameError:  # safety net
    cancelled = con.sql("""SELECT s.order_id, count(o.order_id) AS cancelled FROM sample_df s LEFT JOIN raw.orders o
        ON o.customer_id = s.customer_id AND o.status = 'cancelled' AND CAST(o.created_at AS TIMESTAMPTZ) >= s.t - INTERVAL 30 DAY
        AND CAST(o.created_at AS TIMESTAMPTZ) < s.t GROUP BY s.order_id""").df()
m = report.merge(cancelled, on="order_id")
diff = m.orders_30d_app - m.orders_30d_batch
print("app minus batch, orders_30d:", diff.value_counts().sort_index().to_dict())
Q.check((diff == 1 + m.cancelled).all(), "every orders_30d mismatch is the scored order itself plus the cancelled orders")
prev_bad = m[~m.days_since_prev_ok]
prev_status = [APP_DB.execute("SELECT status FROM orders WHERE customer_id = ? AND created_at < ? ORDER BY created_at DESC LIMIT 1",
                              (r.customer_id, r.t)).fetchone()[0] for r in prev_bad.itertuples()]
print(f"days_since_prev: {len(prev_bad)} mismatches; the app's previous order is: {sorted(set(prev_status))}")
Q.check(set(prev_status) == {"cancelled"}, "every days_since_prev mismatch has a cancelled order as the app's previous order")
gross = con.sql("""SELECT round(100 * sum(qty * unit_price_sar * discount_pct / 100) / sum(qty * unit_price_sar), 2)
                   FROM (SELECT DISTINCT order_id, line_no, CAST(qty AS INTEGER) AS qty, CAST(unit_price_sar AS DOUBLE) AS unit_price_sar,
                                CAST(discount_pct AS DOUBLE) AS discount_pct FROM raw.order_lines)""").fetchall()[0][0]
print(f"revenue_30d: the app also leaves out the discount, {gross}% of gross revenue on average")

# %% [markdown]
# 🔍 A model trained on the batch values sees `orders_30d` one higher, on every request, than anything it learnt
# from. Which way will its scores move for a customer who orders often?

# %% [markdown]
# ## 4 · One definition for the backfill and the request (8')
#
# One definition means one piece of code, called by both paths: the backfill over every past order, and the request
# for one order now. Here it is a Python function that returns SQL for any table of requests `(order_id, customer_id,
# t)`; in production it would be a feature definition in a shared library or a feature store.
#
# ✏️ **Exercise** · Write `features_sql(requests)` from the batch path's definition (confirmed orders strictly before
# `t`, net revenue). Then `serve(customer_id, at)` that puts one request in a one-row table and runs the same SQL.
# The checks compare the backfill with the training set, and the request path with the backfill.

# %%
con.execute("""CREATE OR REPLACE TABLE orders_now AS
    SELECT CAST(order_id AS BIGINT) AS order_id, customer_id, status, CAST(created_at AS TIMESTAMPTZ) AS created_at FROM raw.orders""")
con.execute("""CREATE OR REPLACE TABLE revenue_now AS SELECT order_id, sum(revenue) AS revenue FROM (
    SELECT DISTINCT CAST(order_id AS BIGINT) AS order_id, CAST(line_no AS INTEGER) AS line_no,
           CAST(qty AS INTEGER) * CAST(unit_price_sar AS DOUBLE) * (1 - CAST(discount_pct AS DOUBLE) / 100) AS revenue
    FROM raw.order_lines) GROUP BY 1""")


# BEGIN SOLUTION
def features_sql(requests: str) -> str:
    return f"""
    WITH past AS (
      SELECT o.customer_id, o.created_at, r.revenue
      FROM orders_now o JOIN revenue_now r USING (order_id) WHERE o.status = 'confirmed')
    SELECT q.order_id, q.customer_id, q.t,
           count(p.created_at) FILTER (WHERE p.created_at >= q.t - INTERVAL 30 DAY) AS orders_30d,
           round(coalesce(sum(p.revenue) FILTER (WHERE p.created_at >= q.t - INTERVAL 30 DAY), 0), 2) AS revenue_30d,
           round(epoch(q.t - max(p.created_at)) / 86400, 2) AS days_since_prev
    FROM {requests} q LEFT JOIN past p ON p.customer_id = q.customer_id AND p.created_at < q.t
    GROUP BY q.order_id, q.customer_id, q.t"""


def serve(customer_id: str, order_id: int, at) -> dict:
    con.execute("CREATE OR REPLACE TEMP TABLE one_request AS SELECT ?::BIGINT AS order_id, ?::VARCHAR AS customer_id, ?::TIMESTAMPTZ AS t",
                [order_id, customer_id, at])
    row = con.sql(features_sql("one_request")).df().iloc[0]
    return {f: (None if pd.isna(row[f]) else row[f]) for f in FEATURES}
# END SOLUTION

# %%
try:
    backfill = con.sql(features_sql("training")).df()
except NameError:  # safety net
    def features_sql(requests):
        return f"""WITH past AS (SELECT o.customer_id, o.created_at, r.revenue FROM orders_now o JOIN revenue_now r USING (order_id)
            WHERE o.status = 'confirmed') SELECT q.order_id, q.customer_id, q.t,
            count(p.created_at) FILTER (WHERE p.created_at >= q.t - INTERVAL 30 DAY) AS orders_30d,
            round(coalesce(sum(p.revenue) FILTER (WHERE p.created_at >= q.t - INTERVAL 30 DAY), 0), 2) AS revenue_30d,
            round(epoch(q.t - max(p.created_at)) / 86400, 2) AS days_since_prev
            FROM {requests} q LEFT JOIN past p ON p.customer_id = q.customer_id AND p.created_at < q.t GROUP BY q.order_id, q.customer_id, q.t"""

    def serve(customer_id, order_id, at):
        con.execute("CREATE OR REPLACE TEMP TABLE one_request AS SELECT ?::BIGINT AS order_id, ?::VARCHAR AS customer_id, ?::TIMESTAMPTZ AS t",
                    [order_id, customer_id, at])
        row = con.sql(features_sql("one_request")).df().iloc[0]
        return {f: (None if pd.isna(row[f]) else row[f]) for f in FEATURES}
    backfill = con.sql(features_sql("training")).df()
merged = batch.merge(backfill, on="order_id", suffixes=("", "_new"))
same = all(((merged[f] - merged[f + "_new"]).abs().fillna(0) <= 0.05).all() and (merged[f].isna() == merged[f + "_new"].isna()).all() for f in FEATURES)
Q.check(len(backfill) == len(batch) and same, f"the backfill reproduces all {len(batch):,} training rows")
served = pd.DataFrame([serve(r.customer_id, r.order_id, r.t) for r in sample.head(50).itertuples()])
ok = all(((served[f].astype(float) - sample.head(50)[f].astype(float)).abs().fillna(0) <= 0.05).all() for f in FEATURES)
Q.check(ok, "50 single requests through serve() equal the backfill: 0 mismatches")

# %% [markdown]
# ## ✱ Stretch · Backfill a new feature without reading the future
#
# Sales asks for `cancelled_30d`: cancelled orders of the customer in the 30 days before `t`. Add it to a copy of
# `features_sql`, backfill it for every training row, and test that no value reads an order created at or after `t`.

# %%
# BEGIN SOLUTION
NEW_SQL = """
SELECT q.order_id, count(o.order_id) AS cancelled_30d, max(o.created_at) AS newest_source, any_value(q.t) AS t
FROM training q LEFT JOIN orders_now o
  ON o.customer_id = q.customer_id AND o.status = 'cancelled'
 AND o.created_at >= q.t - INTERVAL 30 DAY AND o.created_at < q.t
GROUP BY q.order_id"""
new_feature = con.sql(NEW_SQL).df()
print(new_feature.cancelled_30d.value_counts().sort_index().to_dict())
Q.check(len(new_feature) == len(batch) and not (new_feature.newest_source >= new_feature.t).any(),
        "one value per training row, none from an order at or after t")
# END SOLUTION

# %% [markdown]
# ## Checkpoint
#
# 1. Why did the app's `orders_30d` disagree on almost every row while `days_since_prev` disagreed on few?
#    <details><summary>Answer</summary>The app counts with <code>&lt;= at</code>, so the order being scored is
#    always in its own count. Its previous-order query used <code>&lt; at</code>, so it differs only when the
#    previous order was a cancelled one.</details>
# 2. The offline and online values now agree on 300 replayed orders. Is that enough to switch the model on?
#    <details><summary>Answer</summary>It shows the definitions agree. Keep logging the values the service used at
#    request time and compare a sample with the batch path every day: data, freshness and code can drift later.</details>
# 3. A backfill computes a new feature for three months of past orders. What makes it point-in-time correct?
#    <details><summary>Answer</summary>Each value reads only rows created before its own <code>t</code>, and only
#    rows that existed then; the test is that no source timestamp is at or after <code>t</code>.</details>
#
# **Carry forward.** The capstone's feature step builds the same features from your mart with `features_sql` and
# runs the parity test on a sample.
