# %% [markdown]
# # Lab 1.3 · A training set as of each order
#
# Day 1 · Session 3 (Point-in-time joins) · 25 min. The sales team of a private importer and wholesaler of food and
# household goods (the case organisation) wants a weekly call list: customers who are unlikely to order again within
# seven days. A data scientist will train the model; your job is the training set.
# Each row is one confirmed order at the moment it was placed. The label comes from the seven days after that moment.
# Every feature must come from before it. You build the label, see what a join to today's customer table does, then
# build the features with an as-of join and windows over the past only.
#
# **AI-tutor.** An AI assistant may give hints in this lab; it does not write your queries, models or tests.
#
# **Reference state.** `Q.warehouse()` loads the extracts. The customer relationship system (CRM) adds two files:
# `data/raw/crm/credit_limit_history.csv` (every credit limit with the day it took effect) and
# `data/raw/crm/customer_accounts.csv` (its current row per customer, as of 31 October).
#
# **Tasks**
# - [ ] 1 · The label and its closed window (5')
# - [ ] 2 · The join to today's table, and what it predicts (5')
# - [ ] 3 · The credit limit as of each order, with an as-of join (7')
# - [ ] 4 · Order history from the past only (8')
# - [ ] ✱ Stretch · Features as of the last nightly load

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
    while not Path("wholesale.py").exists() and Path.cwd() != Path.cwd().parent:
        os.chdir("..")  # solutions/ notebooks run from labs/
sys.path.insert(0, os.getcwd())

import wholesale as Q

con = Q.warehouse()
Q.crm(con)
con.execute("""CREATE OR REPLACE TABLE orders AS
    SELECT CAST(order_id AS BIGINT) AS order_id, customer_id, status, CAST(created_at AS TIMESTAMPTZ) AS created_at
    FROM raw.orders""")
Q.lines_wide(con)
con.execute("""CREATE OR REPLACE TABLE order_revenue AS
    SELECT order_id, sum(revenue) AS revenue FROM (SELECT DISTINCT order_id, line_no, revenue FROM lines) GROUP BY 1""")
print(con.sql("SELECT count(*) AS orders, count(*) FILTER (WHERE status = 'confirmed') AS confirmed FROM orders").fetchall())
print(con.sql("SELECT * FROM crm.credit_limit_history WHERE customer_id = 'C-1004'").fetchall())

# %% [markdown]
# ## 1 · The label and its closed window (5')
#
# The label of an order placed at `t` is 1 when the same customer places **no** confirmed order in the seven days
# after `t`, and 0 otherwise. The data ends on 31 October, so an order placed after 24 October has an open window: we
# cannot know its label yet.
#
# ✏️ **Exercise** · Write `LABEL_SQL`: one row per confirmed order with `order_id`, `customer_id`, `t` (its
# `created_at`) and `no_reorder_7d`, keeping only orders whose seven-day window closed by the end of the data
# (`t + INTERVAL 7 DAY <= TIMESTAMPTZ '2026-11-01 00:00:00+03'`).

# %%
END = "TIMESTAMPTZ '2026-11-01 00:00:00+03'"
# BEGIN SOLUTION
LABEL_SQL = f"""
SELECT o.order_id, o.customer_id, o.created_at AS t,
       CASE WHEN EXISTS (SELECT 1 FROM orders n
                         WHERE n.customer_id = o.customer_id AND n.status = 'confirmed'
                           AND n.created_at > o.created_at
                           AND n.created_at <= o.created_at + INTERVAL 7 DAY)
            THEN 0 ELSE 1 END AS no_reorder_7d
FROM orders o
WHERE o.status = 'confirmed' AND o.created_at + INTERVAL 7 DAY <= {END}"""
# END SOLUTION

# %%
try:
    con.execute(f"CREATE OR REPLACE TABLE labels AS {LABEL_SQL}")
except NameError:  # safety net
    con.execute(f"""CREATE OR REPLACE TABLE labels AS SELECT o.order_id, o.customer_id, o.created_at AS t,
        CASE WHEN EXISTS (SELECT 1 FROM orders n WHERE n.customer_id = o.customer_id AND n.status = 'confirmed'
        AND n.created_at > o.created_at AND n.created_at <= o.created_at + INTERVAL 7 DAY) THEN 0 ELSE 1 END AS no_reorder_7d
        FROM orders o WHERE o.status = 'confirmed' AND o.created_at + INTERVAL 7 DAY <= {END}""")
n_rows, n_pos = con.execute("SELECT count(*), sum(no_reorder_7d) FROM labels").fetchall()[0]
n_open = con.execute(f"SELECT count(*) FROM orders WHERE status = 'confirmed' AND created_at + INTERVAL 7 DAY > {END}").fetchall()[0][0]
print(f"{n_rows:,} labelled orders, {n_pos:,} with no reorder in 7 days ({100 * n_pos / n_rows:.1f}%); {n_open} orders left out: their window is still open")
Q.check(n_rows + n_open == 5050, "every confirmed order is labelled or left out, none twice")

# %% [markdown]
# ## 2 · The join to today's table, and what it predicts (5')
#
# The quickest feature set joins `crm.customer_accounts`, the CRM's current row, to every order. Run it and look at
# the label rate by `account_status`.

# %%
naive = con.sql("""
    SELECT a.account_status, count(*) AS orders, round(100 * avg(l.no_reorder_7d), 1) AS pct_no_reorder
    FROM labels l LEFT JOIN crm.customer_accounts a USING (customer_id)
    GROUP BY 1 ORDER BY 1""").df()
print(naive.to_string(index=False))
print(con.sql("SELECT account_status, min(updated_at), max(updated_at) FROM crm.customer_accounts GROUP BY 1").fetchall())

# %% [markdown]
# 🔍 The status `dormant` was written on 28 October by a credit review, from orders that came **after** most of these
# training rows. A model trained on it learns the answer, then meets a status that is almost always `active` when it
# scores a new order. Write one sentence: why must `account_status` not be a feature in this form?

# %% [markdown]
# ## 3 · The credit limit as of each order, with an as-of join (7')
#
# `crm.credit_limit_history` has one row per limit and the day it took effect (`valid_from`). The value a model may
# see is the latest limit that took effect **at or before** `t`.
#
# ✏️ **Exercise** · Write `ASOF_SQL`: every row of `labels` with `credit_limit_sar` as of `t`, using DuckDB's
# `ASOF LEFT JOIN ... ON l.customer_id = h.customer_id AND l.t >= h.valid_ts`, where `valid_ts` is `valid_from` as a
# timestamp at midnight Saudi time, UTC+3 (`credit_hist`, given). Keep every label row, even a customer with no
# history.

# %%
con.execute("""CREATE OR REPLACE TABLE credit_hist AS
    SELECT customer_id, CAST(credit_limit_sar AS INTEGER) AS credit_limit_sar,
           CAST(CAST(valid_from AS DATE) AS TIMESTAMPTZ) AS valid_ts
    FROM crm.credit_limit_history""")
# BEGIN SOLUTION
ASOF_SQL = """
SELECT l.*, h.credit_limit_sar
FROM labels l ASOF LEFT JOIN credit_hist h
  ON l.customer_id = h.customer_id AND l.t >= h.valid_ts"""
# END SOLUTION

# %%
try:
    con.execute(f"CREATE OR REPLACE TABLE with_credit AS {ASOF_SQL}")
except NameError:  # safety net
    con.execute("""CREATE OR REPLACE TABLE with_credit AS SELECT l.*, h.credit_limit_sar FROM labels l
                   ASOF LEFT JOIN credit_hist h ON l.customer_id = h.customer_id AND l.t >= h.valid_ts""")
same_rows = con.execute("SELECT count(*) FROM with_credit").fetchall()[0][0] == n_rows
differ = con.execute("""SELECT count(*) FROM with_credit w JOIN crm.customer_accounts a USING (customer_id)
                        WHERE w.credit_limit_sar <> CAST(a.credit_limit_sar AS INTEGER)""").fetchall()[0][0]
no_hist = con.execute("SELECT count(*) FROM with_credit WHERE credit_limit_sar IS NULL").fetchall()[0][0]
print(f"{differ:,} rows where the limit at the time differs from today's limit; {no_hist} rows with no history (the erased customer)")
Q.check(same_rows, "the as-of join keeps exactly one row per labelled order")
Q.check(con.execute("""SELECT count(*) FROM with_credit w WHERE credit_limit_sar IS DISTINCT FROM
        (SELECT arg_max(credit_limit_sar, valid_ts) FROM credit_hist h WHERE h.customer_id = w.customer_id AND h.valid_ts <= w.t)""").fetchall()[0][0] == 0,
        "every limit is the latest one that took effect at or before the order")
print(con.sql("""SELECT credit_limit_sar, count(*) AS orders, round(100 * avg(no_reorder_7d), 1) AS pct_no_reorder
                 FROM with_credit GROUP BY 1 ORDER BY 1""").df().to_string(index=False))

# %% [markdown]
# ## 4 · Order history from the past only (8')
#
# Three features from the customer's own orders, all strictly before `t`:
# `orders_30d` (confirmed orders in the 30 days before `t`), `revenue_30d` (their revenue, from `order_revenue`) and
# `days_since_prev` (days since the previous confirmed order, `NULL` for a first order). The order at `t` itself is
# the moment of prediction: it is not part of its own history.
#
# ✏️ **Exercise** · Write `HISTORY_SQL`: every row of `with_credit` plus the three features. A left join of
# `with_credit` to past orders (`p.created_at >= w.t - INTERVAL 30 DAY AND p.created_at < w.t`) grouped by the
# training row works; so does a window. Round `revenue_30d` to 2 and `days_since_prev` to 2 decimals.

# %%
# BEGIN SOLUTION
HISTORY_SQL = """
WITH past AS (
  SELECT o.customer_id, o.created_at, r.revenue
  FROM orders o JOIN order_revenue r USING (order_id) WHERE o.status = 'confirmed')
SELECT w.order_id, w.customer_id, w.t, w.no_reorder_7d, w.credit_limit_sar,
       count(p.created_at) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY) AS orders_30d,
       round(coalesce(sum(p.revenue) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY), 0), 2) AS revenue_30d,
       round(epoch(w.t - max(p.created_at)) / 86400, 2) AS days_since_prev,
       max(p.created_at) AS newest_source
FROM with_credit w
LEFT JOIN past p ON p.customer_id = w.customer_id AND p.created_at < w.t
GROUP BY w.order_id, w.customer_id, w.t, w.no_reorder_7d, w.credit_limit_sar"""
# END SOLUTION

# %%
try:
    con.execute(f"CREATE OR REPLACE TABLE training AS {HISTORY_SQL}")
except NameError:  # safety net
    con.execute("""CREATE OR REPLACE TABLE training AS WITH past AS (SELECT o.customer_id, o.created_at, r.revenue
        FROM orders o JOIN order_revenue r USING (order_id) WHERE o.status = 'confirmed')
        SELECT w.order_id, w.customer_id, w.t, w.no_reorder_7d, w.credit_limit_sar,
        count(p.created_at) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY) AS orders_30d,
        round(coalesce(sum(p.revenue) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY), 0), 2) AS revenue_30d,
        round(epoch(w.t - max(p.created_at)) / 86400, 2) AS days_since_prev, max(p.created_at) AS newest_source
        FROM with_credit w LEFT JOIN past p ON p.customer_id = w.customer_id AND p.created_at < w.t
        GROUP BY w.order_id, w.customer_id, w.t, w.no_reorder_7d, w.credit_limit_sar""")
Q.check(con.execute("SELECT count(*), count(DISTINCT order_id) FROM training").fetchall()[0] == (n_rows, n_rows),
        "one training row per labelled order: the history join multiplied nothing")
Q.check(con.execute("SELECT count(*) FROM training WHERE newest_source >= t").fetchall()[0][0] == 0,
        "no feature reads an order at or after the moment of prediction")
print(con.sql("""SELECT orders_30d >= 10 AS busy, count(*) AS orders, round(100 * avg(no_reorder_7d), 1) AS pct_no_reorder,
                        round(avg(days_since_prev), 1) AS avg_days_since_prev
                 FROM training GROUP BY 1 ORDER BY 1""").df().to_string(index=False))
con.execute(f"COPY (SELECT * EXCLUDE (newest_source) FROM training ORDER BY order_id) TO '{Q.posix(Q.lab_dir('D1_3') / 'training.parquet')}' (FORMAT parquet)")

# %% [markdown]
# 🔍 Compare `days_since_prev` with a version that uses `<=` instead of `<` in the join. How many rows change, and
# what would the model learn from them?

# %%
leaky = con.execute("""SELECT count(*) FROM training w WHERE days_since_prev IS DISTINCT FROM (
    SELECT round(epoch(w.t - max(o.created_at)) / 86400, 2) FROM orders o
    WHERE o.customer_id = w.customer_id AND o.status = 'confirmed' AND o.created_at <= w.t)""").fetchall()[0][0]
print(f"{leaky:,} of {n_rows:,} rows change with <=: the order finds itself as the previous one, so days_since_prev becomes 0")

# %% [markdown]
# ## ✱ Stretch · Features as of the last nightly load
#
# The extracts land once a night, at 03:00. A model that scores an order at 14:00 sees the warehouse as it was after
# last night's load: today's earlier orders are not there yet. Recompute `orders_30d` with only the orders created
# before the last load (`date_trunc('day', t - INTERVAL 3 HOUR) + INTERVAL 3 HOUR`) and count the rows that change.

# %%
# BEGIN SOLUTION
lagged = con.execute("""
    SELECT count(*) FROM training w WHERE orders_30d <> (
      SELECT count(*) FROM orders o WHERE o.customer_id = w.customer_id AND o.status = 'confirmed'
        AND o.created_at >= w.t - INTERVAL 30 DAY
        AND o.created_at < date_trunc('day', w.t - INTERVAL 3 HOUR) + INTERVAL 3 HOUR)""").fetchall()[0][0]
print(f"{lagged:,} rows have a different orders_30d when only last night's load is visible")
# END SOLUTION

# %% [markdown]
# ## Checkpoint
#
# 1. Why does the training set stop at orders placed on 24 October?
#    <details><summary>Answer</summary>The label needs the seven days after the order. For later orders the window
#    has not closed, so a missing reorder could still happen: those rows would be labelled 1 by mistake.</details>
# 2. What does `ASOF LEFT JOIN ... ON l.t >= h.valid_ts` return when a limit changed twice before `t`?
#    <details><summary>Answer</summary>The latest of the two: the as-of join takes, for each left row, the one right
#    row with the greatest <code>valid_ts</code> that is still at or before <code>t</code>.</details>
# 3. A colleague joins `crm.customer_accounts` because "the credit limit is the same field". What do you show them?
#    <details><summary>Answer</summary>The count of rows where today's limit differs from the limit at the time,
#    and the label rate by today's status: the current row was written after the outcomes it would predict.</details>
#
# **Carry forward.** `artifacts/D1_3/training.parquet` is the training set. Lab 4.4 computes the same three history
# features for the sales app and tests that both paths agree.
