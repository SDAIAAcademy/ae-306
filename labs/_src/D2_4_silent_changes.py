# %% [markdown]
# # Lab 2.4 · The batch that passed every test
#
# Day 2 · Session 4 (Silent upstream changes) · 25 min. On 1 November the team that owns the order app shipped a new
# release. Nobody told the data team. The first week of order lines arrived on time, loaded without an error and
# passed every schema test. The margin of the week jumped. In this lab you find out why: you profile the new batch
# against the last four accepted weeks, find three silent changes, write contract clauses that catch them, and hold
# the batch until the producer answers.
#
# **AI-tutor.** An AI assistant may give hints in this lab; it does not write your queries, models or tests.
#
# **Reference state.** `Q.warehouse()` loads the extracts (August to October). The November week is
# `data/raw/extracts/weekly/order_lines_2026-11-07.csv`; the producer's corrected file is `..._fixed.csv`.
#
# **Tasks**
# - [ ] 1 · The batch passes the schema tests (4')
# - [ ] 2 · Profile the last four accepted weeks and the new batch (7')
# - [ ] 3 · Bands from history, and the three changes (6')
# - [ ] 4 · Contract clauses and the quarantine (8')
# - [ ] ✱ Stretch · What each change did to the margin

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
import pandas as pd

con = Q.warehouse()
Q.ensure_more()
WEEKLY = Q.RAW / "extracts" / "weekly"
DECLARED = {"order_id": "BIGINT", "line_no": "INTEGER", "product_id": "VARCHAR", "unit": "VARCHAR",
            "qty": "INTEGER", "unit_price_sar": "DOUBLE", "discount_pct": "INTEGER"}


def load_declared(path: Path, table: str) -> list[str]:
    """The loader as it runs every night: declared columns by name; a missing one arrives as NULL, an extra one is dropped."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE _file AS SELECT * FROM read_csv('{Q.posix(path)}', all_varchar = true)")
    present = [r[0] for r in con.execute("SELECT column_name FROM (DESCRIBE _file)").fetchall()]
    cols = [f"CAST({c} AS {t}) AS {c}" if c in present else f"CAST(NULL AS {t}) AS {c}" for c, t in DECLARED.items()]
    con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT {', '.join(cols)} FROM _file")
    return present


nov_columns = load_declared(WEEKLY / "order_lines_2026-11-07.csv", "nov")
fix_columns = load_declared(WEEKLY / "order_lines_2026-11-07_fixed.csv", "nov_fixed")
con.execute("""CREATE OR REPLACE TABLE oct AS
    SELECT DISTINCT CAST(l.order_id AS BIGINT) AS order_id, CAST(l.line_no AS INTEGER) AS line_no, l.product_id, l.unit,
           CAST(l.qty AS INTEGER) AS qty, CAST(l.unit_price_sar AS DOUBLE) AS unit_price_sar,
           CAST(l.discount_pct AS INTEGER) AS discount_pct,
           'week of ' || strftime(CAST(o.order_date AS DATE) - CAST(dayofweek(CAST(o.order_date AS DATE)) AS INTEGER), '%d %b') AS week
    FROM raw.order_lines l JOIN raw.orders o USING (order_id)
    WHERE CAST(o.order_date AS DATE) BETWEEN DATE '2026-10-04' AND DATE '2026-10-31' AND o.status = 'confirmed'""")
con.execute("""CREATE OR REPLACE TABLE products AS
    SELECT product_id, CAST(units_per_carton AS INTEGER) AS units_per_carton,
           CAST(list_price_piece_sar AS DOUBLE) AS list_price_piece_sar FROM raw.products""")
con.execute("""CREATE OR REPLACE TABLE cost_now AS
    SELECT product_id, CAST(cost_piece_sar AS DOUBLE) AS cost_piece_sar FROM raw.prices WHERE coalesce(valid_to, '') = ''""")
print(con.sql("SELECT week, count(*) AS lines FROM oct GROUP BY 1 ORDER BY 1").fetchall())
print("columns in the November file:", nov_columns)

# %% [markdown]
# ## 1 · The batch passes the schema tests (4')
#
# These are the four kinds of test Day 3 writes for every staging table, run on the November week as the loader
# left it. Run the cell: all of them pass. Then compare the week's margin with the producer's corrected file.

# %%
TESTS = {
    "order_id, line_no, product_id, qty, unit_price_sar not null":
        "SELECT count(*) FROM {t} WHERE order_id IS NULL OR line_no IS NULL OR product_id IS NULL OR qty IS NULL OR unit_price_sar IS NULL",
    "unit not null and in (carton, piece)": "SELECT count(*) FROM {t} WHERE unit IS NULL OR unit NOT IN ('carton', 'piece')",
    "(order_id, line_no) unique": "SELECT count(*) - count(DISTINCT (order_id, line_no)) FROM {t}",
    "every product exists": "SELECT count(*) FROM {t} WHERE product_id NOT IN (SELECT product_id FROM products)",
    "qty and price positive": "SELECT count(*) FROM {t} WHERE qty <= 0 OR unit_price_sar <= 0",
}
for name, sql in TESTS.items():
    Q.check(con.execute(sql.format(t="nov")).fetchall()[0][0] == 0, f"November batch: {name}")

MARGIN = """SELECT round(sum(rev)) AS revenue, round(sum(rev - cost)) AS margin, round(100 * sum(rev - cost) / sum(rev), 1) AS margin_pct
FROM (SELECT b.qty * b.unit_price_sar * (1 - coalesce(b.discount_pct, 0) / 100) AS rev,
             b.qty * CASE WHEN b.unit = 'carton' THEN p.units_per_carton ELSE 1 END * c.cost_piece_sar AS cost
      FROM {t} b JOIN products p USING (product_id) JOIN cost_now c USING (product_id))"""
week = pd.DataFrame([con.execute(MARGIN.format(t=t)).fetchall()[0] for t in ("nov", "nov_fixed")],
                    columns=["revenue", "margin", "margin_pct"], index=["as loaded", "as corrected"])
print(week)

# %% [markdown]
# ## 2 · Profile the last four accepted weeks and the new batch (7')
#
# A profile is a handful of numbers per batch that change when the meaning of the data changes.
#
# ✏️ **Exercise** · Write `PROFILE_SQL`, a query over a table `{t}` with a column `week` that returns one row per
# week with: `lines`; `null_discount` (share of lines with `discount_pct` NULL); `piece_share` (share of lines with
# unit `piece`); `price_ratio` (median of `unit_price_sar` divided by the list price of what was sold: the list price
# per piece, times `units_per_carton` for a carton); `piece_ratio_p95` (the 95th percentile of that ratio among piece
# lines only). Join `products`. Shares as fractions, rounded to 3 decimals.

# %%
# BEGIN SOLUTION
PROFILE_SQL = """
SELECT week, count(*) AS lines,
       round(avg(CASE WHEN discount_pct IS NULL THEN 1 ELSE 0 END), 3) AS null_discount,
       round(avg(CASE WHEN unit = 'piece' THEN 1 ELSE 0 END), 3) AS piece_share,
       round(median(unit_price_sar / (list_price_piece_sar * CASE WHEN unit = 'carton' THEN units_per_carton ELSE 1 END)), 3) AS price_ratio,
       round(quantile_cont(unit_price_sar / list_price_piece_sar, 0.95) FILTER (WHERE unit = 'piece'), 3) AS piece_ratio_p95
FROM {t} JOIN products USING (product_id)
GROUP BY week ORDER BY week"""
# END SOLUTION

# %%
try:
    PROFILE_SQL
except NameError:  # safety net
    PROFILE_SQL = """SELECT week, count(*) AS lines, round(avg(CASE WHEN discount_pct IS NULL THEN 1 ELSE 0 END), 3) AS null_discount,
        round(avg(CASE WHEN unit = 'piece' THEN 1 ELSE 0 END), 3) AS piece_share,
        round(median(unit_price_sar / (list_price_piece_sar * CASE WHEN unit = 'carton' THEN units_per_carton ELSE 1 END)), 3) AS price_ratio,
        round(quantile_cont(unit_price_sar / list_price_piece_sar, 0.95) FILTER (WHERE unit = 'piece'), 3) AS piece_ratio_p95
        FROM {t} JOIN products USING (product_id) GROUP BY week ORDER BY week"""
history = con.sql(PROFILE_SQL.format(t="oct")).df()
con.execute("CREATE OR REPLACE TABLE nov_w AS SELECT *, 'November 1-7' AS week FROM nov")
con.execute("CREATE OR REPLACE TABLE fix_w AS SELECT *, 'November 1-7 fixed' AS week FROM nov_fixed")
new = con.sql(PROFILE_SQL.format(t="nov_w")).df()
fixed = con.sql(PROFILE_SQL.format(t="fix_w")).df()
print(pd.concat([history, new, fixed]).to_string(index=False))
Q.check(len(history) == 4 and history.null_discount.max() == 0, "four accepted weeks, no discount ever missing")

# %% [markdown]
# ## 3 · Bands from history, and the three changes (6')
#
# A band says what a normal batch looks like: from the lowest to the highest value of the accepted weeks, widened by
# a margin that you write down. Here: 0.02 for `null_discount`, 0.05 for `piece_share`, 0.03 for `price_ratio` and
# 0.5 for `piece_ratio_p95`.
#
# ✏️ **Exercise** · Write `bands(history, margins)` returning a DataFrame with one row per metric: `low`, `high`.
# Then `outside(profile_row, bands)` returning the list of metrics whose value falls outside its band.

# %%
MARGINS = {"null_discount": 0.02, "piece_share": 0.05, "price_ratio": 0.03, "piece_ratio_p95": 0.5}
# BEGIN SOLUTION
def bands(history: pd.DataFrame, margins: dict) -> pd.DataFrame:
    return pd.DataFrame({m: {"low": history[m].min() - w, "high": history[m].max() + w} for m, w in margins.items()}).T


def outside(row: pd.Series, b: pd.DataFrame) -> list[str]:
    return [m for m in b.index if not (b.loc[m, "low"] <= row[m] <= b.loc[m, "high"])]
# END SOLUTION

# %%
try:
    B = bands(history, MARGINS)
    flagged = outside(new.iloc[0], B)
except NameError:  # safety net
    B = pd.DataFrame({m: {"low": history[m].min() - w, "high": history[m].max() + w} for m, w in MARGINS.items()}).T
    flagged = [m for m in B.index if not (B.loc[m, "low"] <= new.iloc[0][m] <= B.loc[m, "high"])]
    outside = lambda row, b: [m for m in b.index if not (b.loc[m, "low"] <= row[m] <= b.loc[m, "high"])]
print(B.round(3))
print("outside the band in November:", flagged)
Q.check(set(flagged) == {"null_discount", "piece_share", "price_ratio", "piece_ratio_p95"}, "all four metrics leave their band")
Q.check(outside(fixed.iloc[0], B) == [], "the producer's corrected file stays inside every band")
undeclared = sorted(set(nov_columns) - set(DECLARED))
print("columns in the file that the contract does not declare:", undeclared)

# %% [markdown]
# 🔍 Read the profile again and name the three changes in the producer's words: which column was renamed, which
# value is now a default, and which column changed its meaning? Which metric points at each?

# %% [markdown]
# ## 4 · Contract clauses and the quarantine (8')
#
# The schema tests describe the shape. A contract also states the meaning: the unit, what a default is, what may be
# missing, and the range a batch must stay in.
#
# ✏️ **Exercise** · Write `CLAUSES`: a list of dicts with `id`, `check` (a function of the batch's profile row and
# its column list, returning True when the clause holds) and `meaning` (one sentence for the producer). Write at
# least four: no undeclared column; `discount_pct` present on at least 98% of lines; the piece share inside its band;
# prices before VAT (median ratio inside its band). Then `gate(profile_row, columns)` returning the failed clauses.

# %%
# BEGIN SOLUTION
CLAUSES = [
    {"id": "no_undeclared_column", "check": lambda p, cols: set(cols) <= set(DECLARED),
     "meaning": "Every column in the file is declared; a new or renamed column is announced first."},
    {"id": "discount_present", "check": lambda p, cols: p["null_discount"] <= 0.02,
     "meaning": "discount_pct is sent on every line, 0 when there is no discount; empty is not 0."},
    {"id": "unit_as_entered", "check": lambda p, cols: B.loc["piece_share", "low"] <= p["piece_share"] <= B.loc["piece_share", "high"],
     "meaning": "unit is what the clerk chose; a blank unit is rejected, never filled with a default."},
    {"id": "prices_before_vat", "check": lambda p, cols: B.loc["price_ratio", "low"] <= p["price_ratio"] <= B.loc["price_ratio", "high"],
     "meaning": "unit_price_sar is the price before value added tax, as on the price list."},
]


def gate(profile_row: pd.Series, columns: list[str]) -> list[str]:
    return [c["id"] for c in CLAUSES if not c["check"](profile_row, columns)]
# END SOLUTION

# %%
try:
    failed_nov, failed_fix = gate(new.iloc[0], nov_columns), gate(fixed.iloc[0], fix_columns)
except NameError:  # safety net
    failed_nov = ["no_undeclared_column", "discount_present", "unit_as_entered", "prices_before_vat"]
    failed_fix = []
print("November batch fails:", failed_nov)
print("corrected batch fails:", failed_fix)
Q.check(len(failed_nov) >= 4 and failed_fix == [], "the clauses hold the November batch and pass the corrected one")
quarantine = Q.lab_dir("D2_4") / "quarantine"
quarantine.mkdir(exist_ok=True)
(quarantine / "order_lines_2026-11-07.reason.txt").write_text(
    "Held: " + ", ".join(failed_nov) + "\n", encoding="utf-8")
print("held in", quarantine.relative_to(Q.LABS))

# %% [markdown]
# ## ✱ Stretch · What each change did to the margin
#
# Undo one change at a time on a copy of the November batch and measure the margin of the week after each step.

# %%
# BEGIN SOLUTION
steps = {}
con.execute("CREATE OR REPLACE TABLE s AS SELECT * FROM nov")
steps["as loaded"] = con.execute(MARGIN.format(t="s")).fetchall()[0]
con.execute("UPDATE s SET discount_pct = f.discount_pct FROM nov_fixed f WHERE s.order_id = f.order_id AND s.line_no = f.line_no")
steps["discount restored"] = con.execute(MARGIN.format(t="s")).fetchall()[0]
con.execute("UPDATE s SET unit = f.unit FROM nov_fixed f WHERE s.order_id = f.order_id AND s.line_no = f.line_no")
steps["unit restored"] = con.execute(MARGIN.format(t="s")).fetchall()[0]
con.execute("UPDATE s SET unit_price_sar = f.unit_price_sar FROM nov_fixed f WHERE s.order_id = f.order_id AND s.line_no = f.line_no")
steps["VAT removed"] = con.execute(MARGIN.format(t="s")).fetchall()[0]
print(pd.DataFrame(steps, index=["revenue", "margin", "margin_pct"]).T)
# END SOLUTION

# %% [markdown]
# ## Checkpoint
#
# 1. Why did a not-null test pass on `unit` when one carton line in four had no unit chosen?
#    <details><summary>Answer</summary>The new release fills a blank unit with the default <code>piece</code>, so the
#    value is present and accepted. A default looks like data; only its share, against history, shows the change.</details>
# 2. The loader turned the renamed `discount_percent` into an empty `discount_pct`. Which line of staging turned
#    "empty" into "no discount"?
#    <details><summary>Answer</summary><code>coalesce(discount_pct, 0)</code>. Missing became a plausible zero, and
#    revenue rose by the discount of every line.</details>
# 3. Why are the bands built from four accepted weeks and not from a number chosen once?
#    <details><summary>Answer</summary>The normal range is a fact about the data: the piece share moves between
#    about 14% and 16% week to week. A band from history is narrow enough to catch a change and wide enough not to
#    alert every week; its margin is written down so it can be reviewed.</details>
#
# **Carry forward.** Lab 3.3 writes the supplier feed's contract in the Open Data Contract Standard; the clauses here
# are the kind of rule it adds to the column list.
