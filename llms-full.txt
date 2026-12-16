---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.3.1"
scope: "course"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/ae-306/"
---

# Modern Data Engineering

Build one tested batch pipeline from raw extracts to an open table, and the point-in-time features a model trains and serves on

Participants build one batch pipeline end to end for a private importer and wholesaler of food and household goods (the case organisation, fictional), whose margin report nobody trusts. They query raw extracts with analytical SQL, lay files out for the queries that run, ingest an API and a database change feed incrementally, guard the feeds against loud and silent upstream changes, model a star schema with a slowly changing supplier dimension, write tested transformations and a data contract, orchestrate them, and land the result in an open table format that a second engine reads. The same data feeds a model: participants build its training set with point-in-time joins and a feature pipeline that gives training and serving the same values. Day four adds distributed processing and streaming.

- **Audience:** Practitioners: engineers and analysts who already write SQL and work with Python dataframes, and who now need a batch pipeline that is incremental, tested, held by a contract and able to feed both reports and models.
- **Prerequisites:** FN-102 Command Line, Git and Reproducible Projects; FN-104 SQL and Data Wrangling; AE-201 Machine Learning Foundations and Model Evaluation; Writes SQL joins, grouping and simple window functions; Filters and joins tables with a Python dataframe library; Commits with Git from a shell; Setup: a laptop CPU with uv, or Google Colab. No model, no key, no Docker, no cloud account. Run 00_setup_check before Day 1; see labs/README.md.
- **Case study:** A food and household goods wholesaler: A fictional private importer and wholesaler of food and household goods (the case organisation) in three cities, City C1 to City C3, selling to 240 shops, restaurants and hotels and buying from 18 suppliers in five countries. Its finance controller does not trust the monthly margin report. Participants rebuild it as one pipeline: order extracts, a paginated supplier price API, a supplier change feed and a shipment event stream, all synthetic, generated with a fixed seed and planted with the problems the labs find.

## Outcomes

- LO1 (Applied): Analyse raw transactional extracts with analytical SQL, including joins to the value valid on a date and incremental predicates, given three months of synthetic orders, shipments and prices in columnar files
- LO2 (Applied): Implement incremental ingestion from an API and a change feed, keeping supplier history as a slowly changing dimension, given a paginated API and a feed with updates and deletes
- LO3 (Performance): Design a dimensional model at a stated grain and build it as tested, version-controlled transformations, given the finance team's five margin questions
- LO4 (Performance): Build an orchestrated pipeline with a data contract, profile checks, quality gates, retries and backfills that fails safely when an upstream feed breaks or changes its meaning, given a supplier feed that changes its schema without notice and an order feed that changes silently
- LO5 (Applied): Design file layouts and an open table format for the queries that run, with partitioning, schema evolution and time travel, and read the table from a second engine, given a week of the query log, the margin mart and one schema change
- LO6 (Applied): Build point-in-time training sets and a feature pipeline whose training and serving values come from one definition, given the customer reorder model and the sales app's own feature code

## Day 1: Store and query

#### [day1#title] Store and query

*SDAIA Academy · Modern Data Engineering*

Day 1

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · AE-306

#### [day1#agenda] Store and query

*Today*

- **Session 1 · Platform shapes**: Transactional and analytical systems, ELT, and the layers of a lakehouse, placed on the wholesaler's workloads
- **Session 2 · Analytical SQL on a single node**: Query extracts in place with an in-process engine and reproduce a number before trusting it
- **Session 3 · Point-in-time joins**: Training rows as of each order: closed label windows, as-of joins and history from the past only
- **Session 4 · Partition design for the queries that run**: Read the query log, then partition and sort for the filters most runs use, and measure what each query reads

### Session 1: Platform shapes

#### [day1#s1] Platform shapes

*Session 1*

- Tell a transactional workload from an analytical one by its access pattern
- Measure a point lookup and an aggregate on a row store and a column store
- Place a workload in a layer and justify it in one sentence

Course map: Day 1 of 4, session 1 of 4

#### [day1#margin-problem] A wholesaler's margin report is wrong, and nobody can say by how much

*The case for the week*

- **The case organisation**: a fictional private importer and wholesaler of food and household goods in three cities, City C1 to City C3
- 240 business customers, 18 suppliers in five countries, three currencies
- An order database, nightly extracts, a supplier price API, a change feed, shipment events
- All synthetic, written with a fixed seed: every number in this course can be reproduced

- **The finance controller.** Signs the monthly margin. Does not trust it.
- **The procurement data owner.** Owns the supplier price feed.
- **The sales lead.** Wants a model that flags customers about to stop ordering.

#### [day1#two-access-patterns] The sales app and finance ask the same database opposite questions

*Transactional and analytical*

|  | Sales app (transactional) | Finance (analytical) |
| --- | --- | --- |
| Rows touched | a few, found by key | millions, scanned |
| Columns | all of one row | a few of every row |
| Writes | many small, concurrent | none, or a nightly batch |
| Who waits | a person, in milliseconds | a report, in seconds |

#### [day1#rows-or-columns] A row store keeps each order together; a column store keeps each field together

*Storage layout*

- **Row store (SQLite, PostgreSQL).** One read returns a whole order line. An index on `order_id` finds it without scanning. Summing one field reads every field.
- **Column store (DuckDB, warehouses).** A sum reads only `qty`, `unit_price_sar` and `discount_pct`, compressed and in batches. Fetching one whole row touches every column file.

#### [day1#lookup-vs-aggregate-measured] Each engine wins its own question by more than ten times

*Lab 1.1 · full run, 552,090 lines*

|  | Point lookup (one order) | Monthly aggregate |
| --- | --- | --- |
| SQLite (rows, indexed) | **0.04 ms** | 662 ms |
| DuckDB (columns) | 1.87 ms | **56 ms** |

Same lines, same SQL, one laptop. Your numbers will differ; the direction will not.

#### [day1#elt-load-then-transform] Copy first, transform where the analysis runs

*ELT*

**Extract** nightly copy of orders → **Load** unchanged, into raw → **Transform** SQL in the analytical engine

- Loading before transforming keeps the evidence: a wrong rule can be fixed and re-run on the raw copy.
- The transformation runs on the engine built for scans, not on the order database.

#### [day1#raw-staging-marts] Raw, staging and marts: each layer has one job

*Layered refinement*

- **Raw.** Exactly as received, dated, never edited. The extracts, the API pages, the change feed.
- **Staging.** Typed, deduplicated, one row per key. One model per source table.
- **Marts.** Facts and dimensions that answer finance's questions. Tested.

Some teams call them bronze, silver and gold. The names matter less than the rule: each layer reads only the one before.

#### [day1#warehouse-lake-lakehouse] Warehouse, lake, lakehouse: where the tables live and who can read them

*Three platform shapes*

| Shape | Storage | Read by | Good at |
| --- | --- | --- | --- |
| Warehouse | the engine's own format | that engine | modelled, tested tables; SQL |
| Lake | open files (Parquet, JSON) on object storage | any engine | cheap raw history; no tables, no transactions |
| Lakehouse | open files plus an open table format | several engines | tables with snapshots and schema changes over open files |

#### [day1#checkpoint-1] The dashboard on the order database

*Checkpoint*

**Question:** Finance points a dashboard at the wholesaler's order database and refreshes the monthly margin every five minutes. What breaks first?

- A. Nothing: the dashboard only reads
- B. The sales app slows down while the scans run
- C. The database runs out of disk
- D. The margin becomes correct because it is live

#### [day1#lab-1-1] Ten workloads, three layers

Lab 1.1 · 25 min

Time a point lookup and a monthly aggregate in SQLite and DuckDB, then place ten of the wholesaler's workloads in transactional, warehouse or lakehouse layers and justify each.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_1_platform_shapes.ipynb)

- [ ] Open the order database and the extracts (4 min)
- [ ] A point lookup and an aggregate, in both engines (7 min)
- [ ] Place ten workloads, with a reason each (10 min)
- [ ] Compare with the key and defend one difference (4 min)
- [ ] ✱ Stretch: Where would a nightly copy of the order database live, and why?

### Session 2: Analytical SQL on a single node

#### [day1#s2] Analytical SQL on a single node

*Session 2*

- Query CSV and JSON files in place with DuckDB
- Join lines to a price list valid on the order date
- Reproduce a reference figure and explain each difference

Course map: Day 1 of 4, session 2 of 4

#### [day1#duckdb-in-process] DuckDB runs inside Python and reads files where they are

*An analytical engine in your notebook*

```python
# file: Lab 1.2
import duckdb
con = duckdb.connect()
con.sql("""
  SELECT status, count(*) AS orders
  FROM read_csv('data/raw/extracts/orders.csv')
  GROUP BY ALL""")
```

No server, no load step: a CSV, Parquet or JSON file is a table. The same SQL later runs on a warehouse.

#### [day1#profile-before-query] Profile the grain before you add anything up

*Before any sum*

- **18,630** lines in the extract
- **18,403** distinct (order, line) keys

Two questions first: what is one row (the grain), and do the keys say so? Here they do not: 227 lines are there twice.

#### [day1#joins-that-multiply] A join can multiply rows as easily as it drops them

*Joins*

| Join | What happens to the order lines |
| --- | --- |
| lines to orders on `order_id` | same count: each line has one order |
| lines to prices on `product_id` only | one row per price version: the count grows |
| orders to customers, inner | orders of an erased customer disappear |

> **Count before and after every join.** A join that changes the count without a reason you can state is a defect.

#### [day1#price-valid-on-date] Join each line to the price valid on its order date

*Cost at the right price*

```sql
-- file: Lab 1.2 · step 2
JOIN read_csv('prices.csv') AS pr
  ON pr.product_id = l.product_id
 AND o.order_date BETWEEN pr.valid_from
                     AND coalesce(pr.valid_to, DATE '9999-12-31')
```

- 58 products, 102 price versions: prices changed inside the quarter.
- Costing with today's price moves last month's margin every time procurement updates a price.
- Cartons become pieces first: `qty * units_per_carton`.

#### [day1#reproduce-before-trust] Summing every extract line reproduces the report nobody trusts

*Lab 1.2 · the gap*

| August | Revenue (SAR) | Margin % |
| --- | --- | --- |
| Old report | 23,219,590 | 24.23 |
| Finance's reference | 22,305,918 | 24.27 |

Revenue is 4.1 percent too high, and the percentage hides it: both revenue and cost are inflated together.

#### [day1#ai-off-lab] Lab 1.2 is done without an AI assistant

*How this lab runs*

- The evidence for this outcome is your queries and your note on two defects.
- Later labs allow an AI tutor for hints. Day 3 adds the skill that matters with assistants: verifying the SQL they write.
- The supervised entry and exit checks of SQL and modelling are AI-off too. Together they are 20% of your result.

- **Why.** You can only check a generated query if you can write and reason about one yourself.

#### [day1#checkpoint-2] Above the reference

*Checkpoint*

**Question:** Your September revenue is 7 percent above finance's reference and the margin percentage is almost the same. Which check do you run first?

- A. Compare every price with the ERP
- B. Check the currency conversion
- C. Count rows against distinct order-line keys
- D. Round each line before summing

#### [day1#lab-1-2] Reproduce the monthly margin

Lab 1.2 · 25 min

Query the raw extracts in place and reproduce finance's monthly margin without AI assistance; trace the gap to two defects and write them down.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_2_margin_sql.ipynb)

- [ ] Read the extracts in place and profile them (5 min)
- [ ] Revenue and cost per line, with the price valid on the order date (8 min)
- [ ] The monthly margin against finance's reference (6 min)
- [ ] Find the two defects and write the note (6 min)
- [ ] ✱ Stretch: An incremental predicate: recompute only the month that changed

### Session 3: Point-in-time joins

#### [day1#s3] Point-in-time joins

*Session 3*

- Build a label from a window that has closed
- Join a changing value as of each row's moment with an as-of join
- Test that no feature reads data from at or after the moment

Course map: Day 1 of 4, session 3 of 4

#### [day1#training-row-moment] A training row is a customer at a moment

*The same data feeds a model*

1. **Before t** the features: only what was known
2. **t** the order is placed; the model scores it
3. **After t** the label: did the customer order again within 7 days?

- Sales wants a weekly list of customers who are about to go quiet.
- Each confirmed order is one training row. Its moment `t` is when it was created.
- A value from after `t` in a feature is the answer, copied into the question.

#### [day1#label-window-closed] A label needs a window that has closed

*Lab 1.3 · step 1*

- **4,682** orders with a closed 7-day window
- **19.2%** of them: no reorder within 7 days
- **368** orders after 24 October: left out

The data ends on 31 October. An order placed on 28 October has had three days to be followed by another. Labelled now, it would count as "no reorder" by mistake.

#### [day1#todays-table-leaks] Today's customer table already knows how the story ended

*Lab 1.3 · step 2*

| Status in the CRM today | Training orders | No reorder in 7 days |
| --- | --- | --- |
| active | 4,540 | 18.2% |
| dormant | 129 | 51.9% |

- **When was "dormant" written?** On 28 October, by a credit review of customers with no order for 21 days. It was decided from the very orders the label counts.

The model looks strong offline and learns nothing it can use when it scores a new order.

#### [day1#as-of-join] An as-of join takes the latest value at or before each row's moment

*The value at the time*

```sql
-- file: Lab 1.3 · step 3
SELECT l.*, h.credit_limit_sar
FROM labels l
ASOF LEFT JOIN credit_hist h
  ON l.customer_id = h.customer_id   -- the same customer
 AND l.t >= h.valid_ts              -- the latest limit not after t
```

- Each label row gets at most one history row: no fan-out, by construction.
- LEFT keeps a row with no history and gives it NULL.
- Session 2's price join, for a history with start dates only.

#### [day1#as-of-measured] 330 training rows had a different credit limit at the time

*Lab 1.3 · step 3*

- **330** rows where the limit then differs from the limit today
- **13** rows with no history: the erased customer, kept with NULL

Rows before and after the join: 4,682 and 4,682.

#### [day1#past-only-history] History features read the past only: strictly before the moment

*Lab 1.3 · step 4*

```sql
-- file: three features per training row
LEFT JOIN past p
  ON p.customer_id = w.customer_id
 AND p.created_at < w.t                       -- before t, never at t
...
count(p.created_at) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY) AS orders_30d,
round(epoch(w.t - max(p.created_at)) / 86400, 2)                     AS days_since_prev
```

You wrote windows over rows in FN-104. Here the window is over time before each row: the last 30 days, and the latest earlier order.

#### [day1#boundary-off-by-one] One character changes 4,646 of 4,682 rows: < against <=

*The boundary*

| Join condition | The previous order of the order at t | days_since_prev |
| --- | --- | --- |
| `p.created_at < w.t` | the last order before it | the real gap: 3.7 days on average, NULL for a first order |
| `p.created_at <= w.t` | the order itself | 0, on every row that changes |

> **A model learns the boundary.** Trained on zeros, it meets real gaps at scoring time and every customer looks unusual.

#### [day1#known-at-time] A fact can be used once it has arrived, not when it happened

*Event time and arrival time*

- The extracts land once a night, at 03:00.
- At 14:00 the warehouse holds nothing from today: today's earlier orders are invisible to a model that reads it.
- Training on what happened, when serving sees what arrived, is a quieter leak.

**1,221** training rows whose orders_30d changes when only last night's load is visible

#### [day1#training-set-tests] Two tests on every training set: one row per label, nothing from the future

*Tests on a training set*

| Test | Query | Lab 1.3 |
| --- | --- | --- |
| One row per labelled order | `count(*) = count(DISTINCT order_id) = rows of labels` | 4,682 = 4,682 |
| No source at or after t | `count(*) WHERE newest_source >= t` is 0 | 0 |
| Each as-of value is the latest before t | compare with `arg_max(value, valid_ts)` over rows before t | 0 differ |

Keep each row's newest source timestamp until the file is written.

#### [day1#checkpoint-future-feature] Which feature reads the future?

*Checkpoint*

**Question:** A training set predicts whether an order is paid late. Its features come from the orders before each order, the customer's segment from today's customer table, and the price valid on the order date. Offline accuracy is far above the pilot's. Where do you look first?

- A. The price valid on the order date
- B. The orders before each order
- C. The segment from today's customer table
- D. The size of the training sample

#### [day1#lab-1-3] A training set as of each order

Lab 1.3 · 25 min

Label each confirmed order by whether the customer orders again within seven days, see what a join to today's customer table leaks, and build the credit limit and order-history features as of each order.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_3_point_in_time.ipynb)

- [ ] The label and its closed window (5 min)
- [ ] The join to today's table, and what it predicts (5 min)
- [ ] The credit limit as of each order, with an as-of join (7 min)
- [ ] Order history from the past only (8 min)
- [ ] ✱ Stretch: Features as of the last nightly load

### Session 4: Partition design for the queries that run

#### [day1#s4] Partition design for the queries that run

*Session 4*

- Choose a partition column from a query log by its share of runs and its number of values
- Sort rows inside files so that row-group statistics can skip
- Measure the files and bytes each layout makes a query read

Course map: Day 1 of 4, session 4 of 4

#### [day1#layout-after-format] You chose Parquet in FN-104; today you choose how its rows are laid out

*From FN-104*

- **Format (FN-104).** Typed, compressed columns. A scan reads only the columns it names.
- **Order inside a file.** Which rows sit together, so a reader can skip the rest.
- **Folders and files.** Which files a query opens at all, and how many of them.

The format makes a scan cheaper. The layout decides how much is scanned. Both are chosen for the queries that run.

#### [day1#query-log-first] Start from the query log, not from the table

*Lab 1.4 · step 1*

| Query | Who | Filters on | Runs a week |
| --- | --- | --- | --- |
| Q1, Q2: margin by category or city, one month | finance | month | 65 |
| Q3: one customer's lines, last 90 days | sales | customer_id, order_date | 60 |
| Q4: one product's quantities, one month | procurement | month, product_id | 30 |
| Q5: revenue of the last seven days | dashboard | order_date | 70 |
| Q6: every line of the quarter | audit | nothing | 1 |

#### [day1#filter-shares] Nearly every run filters on the order date, at one grain or another

*Lab 1.4 · step 1*

| Item | Value |
| --- | --- |
| order_date | 57.5% |
| month | 42.0% |
| customer_id | 26.5% |
| product_id | 13.3% |

Share of the week's 226 runs that filter on each column. Month and date together: 225 of 226 runs.

#### [day1#partition-key-rules] Partition on a column most runs filter on and that has few values

*Choosing the partition column*

- **Filtered often.** Month: 99% of runs through the date.
- **Few values.** 3 months, against 92 days and 240 customers.
- **Never updated.** An order's month does not change, so rows never move folder.
- **Big files.** Each partition large enough that its footer is a small part of the read.

Customer fails two tests: one run in four filters on it, and it has 240 values.

#### [day1#row-group-statistics] Each row group keeps the minimum and maximum of every column

*Inside a Parquet file*

- A reader checks the footer first and skips the row groups whose range cannot match the filter.
- Shuffled rows: every group spans every date, so nothing is skipped.
- Sorted rows: each group covers a few days.

| Rows | Groups that may hold 14 Sep |
| --- | --- |
| shuffled | 7 of 7 |
| sorted by date | 2 of 15 |

#### [day1#sort-inside-partitions] Sort inside each partition by the next most common filter

*The second filter*

- Inside the month folder, write the rows ordered by `customer_id`, then `order_date`.
- Sales' query for one customer then finds that customer in one or two row groups of each month.
- The partition serves 99% of runs when a date filter also names the month; the sort order serves the next 27% at no extra file.

- **In a table format.** The same idea is a sort order or clustering key that the table records, so every writer and every compaction keeps it.

#### [day1#hive-partitions] A folder per month lets the reader skip whole files

*Partitioning*

```sql
-- file: Lab 1.4 · step 3
COPY big TO 'by_month' (FORMAT parquet, PARTITION_BY (month));
-- by_month/month=2026-08/…  month=2026-09/…  month=2026-10/…
SELECT … FROM read_parquet('by_month/*/*.parquet', hive_partitioning = true)
WHERE month = '2026-09'      -- Scanning Files: 1/3
```

The September query reads 2.8 MB of 9.6 MB. At this size the time hardly changes; on object storage the bytes are the bill.

#### [day1#too-many-small-files] Partition by day and customer and a full scan is 180 times slower

*The opposite mistake*

- **3,841** files, most under a kilobyte
- **15 ms → 2,725 ms** one file against all of them

Every file has a footer to open and a request to make. Partition on a column that queries filter by and that has few values.

#### [day1#checkpoint-4] The query that reads everything

*Checkpoint*

**Question:** The lines are partitioned by month, yet a query for September still scans all three folders. The filter is `WHERE strftime(order_date, '%Y-%m') = '2026-09'`. Why?

- A. Parquet cannot prune folders
- B. The row groups are not sorted
- C. Three folders are too few to prune
- D. The filter is on order_date, not on the partition column month

#### [day1#lab-1-4] A layout chosen from the query log

Lab 1.4 · 25 min

Read a week of queries against the order lines, then lay them out sorted and partitioned by month, and measure the row groups, files and bytes each query reads, including the cost of too many small files.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_4_columnar.ipynb)

- [ ] Read the query log (5 min)
- [ ] Row groups and their statistics (6 min)
- [ ] Partition by month and query one month (8 min)
- [ ] Too many small files, measured (6 min)
- [ ] ✱ Stretch: Prove the pruning in the query plan

#### [day1#day-1-recap] Three things to keep from today

*Day 1*

- **Reproduce before you trust.** Analytics runs on a copy. Count against keys, join on the valid price, match a reference to the riyal.
- **Train on what was known.** Labels from closed windows; features as of each moment, from the past only.
- **Lay files out for the reads.** Partition by what most runs filter on, sort by the next filter, avoid small files.

#### [day1#tomorrow-ingest] Tomorrow the data stops arriving as tidy extracts

*Day 2 · Ingest and guard*

- A paginated supplier price API that throttles you and re-sends corrections
- A change feed with duplicates, events out of order and a deleted supplier
- A new release of the order app that changes what the data means without changing its shape

Before tomorrow: make sure `uv run python -c "import dlt"` works, or open Lab 2.1 in Colab once.

## Day 2: Ingest and guard

#### [day2#title] Ingest and guard

*SDAIA Academy · Modern Data Engineering*

Day 2

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · AE-306

#### [day2#agenda] Ingest and guard

*Today*

- **Session 1 · Ingesting from APIs**: Pages, cursors, rate limits and loads that can run twice
- **Session 2 · Declarative ingestion pipelines**: The same load as a declared resource: cursor, merge, schema evolution and load state
- **Session 3 · Change data capture, merge and history**: Change events, ordering by log position, MERGE, and supplier history as a type 2 dimension
- **Session 4 · Silent upstream changes**: A renamed column, a default fill or a changed meaning passes every schema test: profile each batch against accepted ones and write the meaning into the contract

#### [day2#review-day-1] The re-sent batch, one day later

*Review of Day 1*

**Question:** Tonight's extract re-sends the lines of 2 November, as it did for 14 September. Which rule in your margin query keeps the report right without anyone noticing?

- A. Exclude the lines of 14 September
- B. Keep one row per order and line number
- C. Keep confirmed orders only
- D. Report the margin percentage only

### Session 1: Ingesting from APIs

#### [day2#s1] Ingesting from APIs

*Session 1*

- Follow every page of a cursor-paginated API
- Back off on 429 responses
- Store load state with the data so a re-run adds nothing

Course map: Day 2 of 4, session 1 of 4

#### [day2#supplier-api-shape] Twenty records a page, a cursor to the next, and a 429 every few calls

*The wholesaler's supplier price API*

```json
// file: GET /prices?updated_since=…
{"data": [{"price_id": "PR-00009", "product_id": "P-1006",
           "supplier_name": "مؤسسة مورد الحبوب S-02", "cost": "81.22",
           "currency": "SAR", "unit": "carton",
           "valid_from": "2026-07-01", "updated_at": "2026-06-24T20:17:00+03:00"}, …],
 "next_cursor": "WyIiLCAyMF0="}
```

- Corrections come back later with the same `price_id` and a newer `updated_at`.
- The cursor is opaque: send it back, never parse it.

#### [day2#paging-and-backoff] Follow every page; on a 429, wait and repeat the same request

*Lab 2.1 · step 2*

```python
# file: fetch_since
while True:
    resp = requests.get(f"{base}/prices", params=params, timeout=10)
    if resp.status_code == 429:
        time.sleep(float(resp.headers.get("Retry-After", "1")))
        continue                       # same params: same page
    resp.raise_for_status()
    page = resp.json(); records += page["data"]
    if not page["next_cursor"]:
        break
    params = {"cursor": page["next_cursor"]}
```

#### [day2#two-decisions-idempotent] A key and a stored cursor make a load safe to repeat

*Loads that can run twice*

- **A key for one record version.** `(price_id, updated_at)`, enforced on insert. A version loaded twice is stored once.
- **The cursor stored with the data.** The highest `updated_at` loaded, in a table of the same database. The next run asks only for what is newer.

> **Idempotent** means running it again changes nothing. Retries, restarts and backfills all depend on it.

#### [day2#rerun-adds-nothing] The second run adds nothing; new data adds exactly the new versions

*Lab 2.1 · step 4*

| Run | Rows inserted | Requests |
| --- | --- | --- |
| First, API as of 15 October | 99 | 7 |
| Again, nothing new | 0 | 1 |
| After 31 October | 28: 3 new prices, 25 corrections | 2 |

Raw keeps both versions of each corrected price: 102 prices, 127 versions.

#### [day2#rows-and-cursor-together] Store the rows and the cursor in one transaction

*The failure in between*

**BEGIN** → **Insert** new versions → **Update** the cursor → **COMMIT**

Cursor first and a crash loses data silently. Rows first and a crash re-reads, which the key absorbs. Both together and neither can happen.

#### [day2#checkpoint-1] The doubled table

*Checkpoint*

**Question:** A colleague's supplier load stores the cursor correctly, but after a crash and a re-run the table holds twice the rows for one day. Which decision was missing?

- A. A smaller page size
- B. Keeping the cursor in a file
- C. More retries on 429
- D. A key on the record version, enforced on insert

#### [day2#lab-2-1] An incremental, idempotent API load

Lab 2.1 · 25 min

Load the paginated supplier price API into DuckDB with a stored cursor, survive rate limits, and show that a re-run adds no duplicates.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_1_api_ingestion.ipynb)

- [ ] One request: read the page and the cursor (4 min)
- [ ] Follow every page, back off on 429 (7 min)
- [ ] Load with a key and a stored cursor (8 min)
- [ ] Run it twice, then after new data (6 min)
- [ ] ✱ Stretch: Keep the rows and the cursor in one transaction

### Session 2: Declarative ingestion pipelines

#### [day2#s2] Declarative ingestion pipelines

*Session 2*

- Declare a REST resource with an incremental cursor and a primary key
- Absorb a new source column and find it in the schema
- Read a pipeline's load state and load history

Course map: Day 2 of 4, session 2 of 4

#### [day2#declare-not-write] Declare the key, the cursor and the merge; the library does the rest

*Declarative ingestion*

```python
# file: Lab 2.2 · step 1
@dlt.resource(name="supplier_prices", primary_key="price_id",
              write_disposition="merge")
def supplier_prices(base_url,
                    updated_at=dlt.sources.incremental("updated_at", initial_value="")):
    params = {"updated_since": updated_at.last_value}
    … # the same paging loop as Lab 2.1
    yield page["data"]

pipeline.run(supplier_prices(api.url))
```

#### [day2#dlt-state-and-loads] The library stores what you wrote by hand: state and load history

*Lab 2.2 · step 2*

| Table in the destination | Holds | In Lab 2.1 |
| --- | --- | --- |
| `supplier_prices` | the data, plus `_dlt_load_id` on each row | raw.supplier_prices |
| `_dlt_pipeline_state` | the cursor (`last_value`) | raw._load_state |
| `_dlt_loads` | one row per load package, with its status | nothing |
| `_dlt_version` | each version of the schema | nothing |

#### [day2#schema-evolution] In October the supplier adds a column, and the table grows one

*Lab 2.2 · step 3*

- First run (API as of September): 93 prices, no `incoterm`.
- Second run: the column appears in the table and in a new schema version.
- Older rows hold NULL: no value existed when they were sent.

| incoterm | prices |
| --- | --- |
| CIF | 10 |
| DAP | 9 |
| FOB | 15 |
| NULL | 68 |

#### [day2#evolve-or-freeze] Evolve in raw; decide on purpose everywhere after it

*What should a pipeline do with a new column?*

- **evolve.** Add the column. Nothing is lost. The default.
- **freeze.** Fail the load. Someone decides.
- **discard value.** Load the row, drop the field.
- **discard row.** Skip the whole record.

The stretch of Lab 2.2 freezes the columns: a record with an unknown field fails the load and the table is unchanged.

#### [day2#merge-proves-itself] Prove the merge against the source, not against the library's word

*Lab 2.2 · step 4*

- **102** prices stored
- **0** duplicate price ids
- **0** prices not at their latest version

The reference is computed from the source file: the latest version of each price id. The 25 corrections are applied.

#### [day2#checkpoint-2] The column that appeared

*Checkpoint*

**Question:** The supplier API starts sending `incoterm`. The wholesaler's raw layer and its margin mart both read the feed. What should happen in each?

- A. Raw adds the column; the mart waits until a model uses it
- B. Raw drops it; the mart adds it
- C. Both fail until someone approves
- D. Both add it automatically

#### [day2#lab-2-2] The supplier load with dlt

Lab 2.2 · 25 min

Rebuild the supplier price load with dlt, absorb the new incoterm column, and inspect the stored state and load history.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_2_dlt_pipeline.ipynb)

- [ ] Declare the resource and run the pipeline (7 min)
- [ ] Read what was created: tables, columns, state (5 min)
- [ ] New data with a new column: run again (7 min)
- [ ] Prove the merge: no duplicates, corrections applied (6 min)
- [ ] ✱ Stretch: Freeze the schema and watch the next new column fail

### Session 3: Change data capture, merge and history

#### [day2#s3] Change data capture, merge and history

*Session 3*

- Read a change event envelope and order events by log position
- Apply updates and deletes to a copy with MERGE
- Keep history as a type 2 dimension with valid ranges

Course map: Day 2 of 4, session 3 of 4

#### [day2#log-based-cdc] Read the database's log, not its tables

*Change data capture*

1. **Supplier table** procurement edits
2. **Write-ahead log** every committed change
3. **Change events** c, u, d with before and after
4. **Your copy** merged, and history

Polling the table with "changed since" misses deletes and every change between two polls. The log has all of them, in commit order.

#### [day2#change-event-envelope] The envelope carries the row before, the row after and the log position

*One change event*

```json
// file: supplier_changes.jsonl
{"op": "u",
 "before": {"supplier_id": "S-07", "country": "AE", "currency": "AED", …},
 "after":  {"supplier_id": "S-07", "country": "SA", "currency": "SAR", …},
 "source": {"table": "suppliers", "lsn": 7006317, "ts_ms": 1788242880000},
 "ts_ms": 1788242880298}
```

- `source.lsn`: the order the database committed. `ts_ms` outside: when the event was sent.
- A delete has `after` null; a create has `before` null.

#### [day2#order-by-log-position] Delivery repeats and reorders; the log position does not

*Lab 2.3 · step 1*

| Arrival | lsn | Change to supplier S-15 |
| --- | --- | --- |
| 11 | 7,005,180 | e-mail becomes accounts6@… |
| 12 | **7,004,499** | payment terms 30 days (older) |
| 13 | 7,005,956 | e-mail becomes accounts7@… |

38 events: 3 delivered twice, 1 after a newer change. Applied by arrival, event 12 would put the old e-mail back.

#### [day2#merge-latest-state] MERGE applies the latest change per supplier in one statement

*Lab 2.3 · step 2*

```sql
-- file: DuckDB
MERGE INTO suppliers AS t USING latest AS s
  ON t.supplier_id = s.sid
WHEN MATCHED AND s.op = 'd' THEN DELETE
WHEN MATCHED THEN UPDATE SET name_en = s.name_en, country = s.country, …
WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (…) VALUES (…)
```

18 suppliers, S-12 deleted, S-19 and S-20 created: 19 rows, and `EXCEPT` both ways against the source finds nothing.

#### [day2#scd-type-2] A type 2 dimension keeps one row per version, with a validity range

*History*

| supplier | country | valid_from | valid_to |
| --- | --- | --- | --- |
| S-07 | AE | 1 Aug | 1 Sep |
| S-07 | SA | 1 Sep | (current) |
| S-12 | TR | 1 Aug | 10 Oct (deleted) |

52 versions, 19 current, no overlapping ranges. `valid_from` inclusive, `valid_to` exclusive: every moment belongs to one version.

#### [day2#checkpoint-3] Two events, which one wins?

*Checkpoint*

**Question:** Two updates for supplier S-15 reach your pipeline. The second to arrive has a lower log position than the first. Which one should your copy keep?

- A. The one that arrived last
- B. The one with the later outer ts_ms
- C. The one with the higher log position
- D. Either: they will reconcile later

#### [day2#lab-2-3] Supplier changes and their history

Lab 2.3 · 25 min

Apply the supplier change feed of updates and deletes, reconcile with the source, and keep supplier history as a slowly changing dimension with correct validity ranges.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_3_cdc_scd.ipynb)

- [ ] Read the feed: duplicates and out-of-order events (5 min)
- [ ] Latest state per supplier with MERGE (7 min)
- [ ] Reconcile with the source snapshot (4 min)
- [ ] Type 2 history with valid ranges (9 min)
- [ ] ✱ Stretch: As-of join: margin by supplier country at order time

### Session 4: Silent upstream changes

#### [day2#s4] Silent upstream changes

*Session 4*

- Tell a loud schema break from a silent change of meaning
- Profile a batch against bands built from accepted batches
- Write contract clauses for meaning and hold a batch that breaks them

Course map: Day 2 of 4, session 4 of 4

#### [day2#batch-passed-margin-jumped] The November batch passed every test, and the week's margin more than doubled

*Lab 2.4 · step 1*

| First week of November | Revenue (SAR) | Margin |
| --- | --- | --- |
| As loaded | 6,092,150 | 49.6% |
| As the producer corrected it | 5,237,566 | 22.4% |

- The order app shipped a new release on 1 November. Nobody told the data team.
- Not null, accepted values, unique key, every product exists, positive amounts: all pass.

#### [day2#loud-and-silent-changes] A loud change breaks the load; a silent change breaks the meaning

*Two kinds of upstream change*

|  | Loud | Silent |
| --- | --- | --- |
| Example | a required column disappears; a type no longer parses | a renamed column arrives empty; a default fills a blank; a unit or tax changes |
| What fails | the load, or a schema test | nothing: every value is present and valid |
| Who notices | the pipeline, at night | a reader of the report, weeks later |
| What catches it | the schema in the contract (Day 3) | the profile of each batch against accepted ones |

#### [day2#rename-arrives-empty] A renamed column arrives as an empty one, and staging turns empty into zero

*Silent change 1*

```sql
-- file: the loader and staging, as they ran
-- loader: declared columns by name; missing ones become NULL, extra ones are dropped
CAST(NULL AS INTEGER) AS discount_pct      -- the file now says discount_percent
-- staging, written months ago for a different reason:
qty * unit_price_sar * (1 - coalesce(discount_pct, 0) / 100) AS revenue
```

- The share of lines with no discount value went from 0% to 100% in one batch.
- Every discount disappeared from revenue: 68,961 riyals in one week.

#### [day2#default-fill] A default fill turns "not entered" into a plausible value

*Silent change 2*

- The old app refused a line without a unit. The new one saves a blank unit as its default, `piece`.
- One carton line in four is now booked as pieces, at the carton's price.
- Cost is counted per piece, so cost fell and the margin rose by about a million riyals.

| Week | Share of lines in pieces |
| --- | --- |
| 4 to 25 October (four weeks) | 14.1% to 16.1% |
| 1 to 7 November | **37.2%** |

#### [day2#changed-meaning-vat] Same column, new meaning: prices now include value added tax

*Silent change 3*

**1.00 → 1.15** median of price sent ÷ list price

- `unit_price_sar` is still a positive number in riyals.
- From 1 November it includes 15% VAT, which the wholesaler collects for the state and does not keep.
- Revenue rose by 785,623 riyals that were never the wholesaler's.

#### [day2#batch-profile] Profile each batch with a few numbers that move when the meaning moves

*Lab 2.4 · step 2*

| Metric | Four accepted weeks | November | Catches |
| --- | --- | --- | --- |
| Lines with no discount | 0.000 | 1.000 | the rename |
| Share of lines in pieces | 0.141 to 0.161 | 0.372 | the default fill |
| Median price ÷ list price | 1.00 | 1.15 | the tax |
| 95th percentile, piece lines | 1.0 | 27.6 | the default fill |

Plus one check on the file itself: a column the contract does not declare, `discount_percent`.

#### [day2#bands-from-history] Set each band from accepted batches and a written margin, not from a guess

*Lab 2.4 · step 3*

| Metric | Band |
| --- | --- |
| Lines with no discount | up to 0.02 |
| Share of lines in pieces | 0.091 to 0.211 |
| Median price ÷ list price | 0.97 to 1.03 |

- Band = lowest to highest of the accepted weeks, widened by a margin you write down.
- Too narrow, and a normal week alerts. Too wide, and a real change passes.
- The producer's corrected file falls inside every band.

#### [day2#meaning-in-the-contract] Write the meaning into the contract, so the producer can see it too

*Lab 2.4 · step 4*

| Clause | Meaning, in the producer's words |
| --- | --- |
| `no_undeclared_column` | A new or renamed column is announced before it is sent. |
| `discount_present` | discount_pct is sent on every line, 0 for no discount; empty is not 0. |
| `unit_as_entered` | A blank unit is rejected, never filled with a default. |
| `prices_before_vat` | unit_price_sar is the price before tax, as on the price list. |

#### [day2#hold-and-ask] Hold the batch, tell the producer which clause failed, keep last week's mart

*What the pipeline does*

1. **Land** the file in raw, unchanged
2. **Profile** compare with the bands
3. **Hold** quarantine with the failed clauses
4. **Release** the corrected file passes; load it

Four clauses failed on 7 November. The corrected file passed all four and loaded the next morning.

#### [day2#checkpoint-silent-change] Which check would have caught it?

*Checkpoint*

**Question:** A courier feed starts sending parcel weight in grams instead of kilograms. Every value is a positive number, no column changed its name, and the row count is normal. Which check catches the change on the first batch?

- A. A not-null test on the weight
- B. A range test that the weight is positive
- C. A schema test on names and types
- D. The median weight against the accepted batches' band

#### [day2#lab-2-4] The batch that passed every test

Lab 2.4 · 25 min

Run the schema tests on the first November week of order lines, profile it against four accepted weeks, find three silent changes and write the contract clauses that hold it.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_4_silent_changes.ipynb)

- [ ] The batch passes the schema tests (4 min)
- [ ] Profile the last four accepted weeks and the new batch (7 min)
- [ ] Bands from history, and the three changes (6 min)
- [ ] Contract clauses and the quarantine (8 min)
- [ ] ✱ Stretch: What each change did to the margin

#### [day2#day-2-recap] Three things to keep from today

*Day 2*

- **Loads that can run twice.** A key on the version and a cursor stored with the data, in one transaction.
- **The log decides the order.** Deduplicate and order change events by log position; keep history as versions with ranges.
- **Valid is not the same as right.** Profile each batch against accepted ones; hold what changed its meaning and ask the producer.

#### [day2#tomorrow-model-test] Tomorrow the loaded data becomes finance's star schema, tested and scheduled

*Day 3 · Model and test*

- Grain first: one row per line of a confirmed order
- Models as SQL files in git, rebuilt only where they changed
- A contract on the supplier feed that holds when the feed breaks at night

Before tomorrow: read finance's five margin questions in `labs/data/reference/finance_answers.json`.

## Day 3: Model and test

#### [day3#title] Model and test

*SDAIA Academy · Modern Data Engineering*

Day 3

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · AE-306

#### [day3#agenda] Model and test

*Today*

- **Session 1 · Dimensional modelling**: State the grain, then facts and dimensions that answer finance's questions
- **Session 2 · Transformations as code**: SQL models in git, environments, and plans that rebuild only what changed
- **Session 3 · Data quality tests and contracts**: Tests on data, a contract with the producer, and a gate that holds when the feed breaks
- **Session 4 · Orchestration**: Assets with dependencies, partitions, retries, blocking checks and backfills

#### [day3#review-day-2] A supplier moves country

*Review of Day 2*

**Question:** Supplier S-07, a canning supplier, moved from the UAE to Saudi Arabia on 1 September. Finance asks for August's margin by supplier country. Which supplier table gives the right answer?

- A. The type 2 history, joined on the order's creation time
- B. The merged copy of the supplier table
- C. The snapshot of 1 August
- D. The change feed itself

### Session 1: Dimensional modelling

#### [day3#s1] Dimensional modelling

*Session 1*

- State the grain of a fact table in one sentence and test it
- Build dimensions with an unknown member and a type 2 supplier
- Find and fix a fan-out before it reaches a report

Course map: Day 3 of 4, session 1 of 4

#### [day3#five-finance-questions] Finance asks five questions of the margin every month

*Start from the questions*

| # | Question | Needs |
| --- | --- | --- |
| 1 | Revenue, cost and margin by month | a date |
| 2 | By customer type and city | the customer |
| 3 | By supplier country at the time of the order | the supplier version |
| 4 | By category and month | the product |
| 5 | By city after freight | freight, counted once |

#### [day3#grain-first] State the grain in one sentence before anything else

*Dimensional modelling*

- **The wholesaler's grain.** One row per line of a confirmed order.

- Facts are the numbers that add up at that grain: pieces, revenue, cost, freight.
- Dimensions are what you group and filter by: date, customer, product, supplier.
- A fact at another grain (freight per shipment) must be brought to this one, or get its own table.

#### [day3#margin-star] One fact table, four dimensions around it

*Lab 3.1 · step 1*

- **dim_customer.** type, city; plus an unknown member
- **fct_order_line.** order_id, line_no, order_date, customer_id, product_id, supplier_key; qty_pieces, revenue, cost, freight
- **dim_product.** category, units per carton

- **dim_supplier (type 2).** one row per version: country valid from, valid to
- **date.** order_date, and the month derived from it

#### [day3#type-2-join-as-of] The fact points to the supplier version that was valid when the order was created

*Lab 3.1 · step 3*

```sql
-- file: building fct_order_line
LEFT JOIN mart.dim_supplier s
  ON s.supplier_id = lines.supplier_id
 AND lines.created_at >= s.valid_from      -- the version had started
 AND lines.created_at <  s.valid_to        -- and had not yet ended
```

- It is the same question as Day 1's as-of join: which value held at this row's moment?
- The fact keeps `supplier_key`, so a later change of country never rewrites past margin.

#### [day3#unknown-member] An unknown member keeps revenue that has lost its customer

*The erased customer*

- C-1187 asked to be erased: the customer row is gone, 13 orders remain.
- An inner join drops their 139,619 riyals from some reports and not others.
- A row `'Unknown'` in the dimension, and the fact points to it: every report shows the same total, with the unknown visible.

#### [day3#freight-fan-out] Join freight per shipment to lines and it is counted 3.9 times

*Lab 3.1 · step 3*

- **772,575** riyals of freight billed
- **3,036,762** after joining it to order lines

Fix: share each shipment's freight among its lines by a stated rule (here, revenue share), or keep a shipment fact at its own grain.

#### [day3#five-answers-match] All five answers match finance's key, and question 5 changes the ranking

*Lab 3.1 · step 4*

| City | Margin | Freight | After freight |
| --- | --- | --- | --- |
| City C2 | 5,795,845 | 220,754 | 5,575,091 |
| City C1 | 5,547,067 | 338,597 | 5,208,470 |
| City C3 | 3,830,144 | 211,589 | 3,618,555 |

Largest difference from the key on any of the five questions: 0.10 riyal, from rounding.

#### [day3#checkpoint-1] Where does freight go?

*Checkpoint*

**Question:** Freight is charged per shipment, one shipment per order, and finance wants margin after freight by product category. What do you add to the star?

- A. Join shipments to the fact in each report
- B. Freight as an attribute of the customer
- C. A freight fact on the line, allocated by a stated rule
- D. One freight total per month, outside the star

#### [day3#lab-3-1] The margin star schema

Lab 3.1 · 25 min

Draw the margin star schema at order-line grain, build it, and check it against the finance team's five margin questions.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_1_star_schema.ipynb)

- [ ] Draw the star: grain, facts, dimensions (6 min)
- [ ] Dimensions with an unknown member (5 min)
- [ ] The fact table, and a grain test (6 min)
- [ ] Five finance questions against the key (8 min)
- [ ] ✱ Stretch: Allocate freight by pieces instead of revenue: which answers move?

### Session 2: Transformations as code

#### [day3#s2] Transformations as code

*Session 2*

- Write staging and mart models as SQL files under version control
- Plan a change in a development environment before production
- Show that a rebuild skips unchanged models

Course map: Day 3 of 4, session 2 of 4

#### [day3#models-as-files] One SQL file per model, in git; the dependencies come from the SQL

*Transformations as code*

```sql
-- file: models/stg_order_lines.sql
MODEL (name stg.order_lines, kind FULL, grain (order_id, line_no));

-- the nightly extract re-sent one day's lines: keep one copy of each line
SELECT CAST(order_id AS BIGINT) AS order_id, CAST(line_no AS INTEGER) AS line_no, …
FROM raw.order_lines
QUALIFY row_number() OVER (PARTITION BY order_id, line_no) = 1
```

Eleven models: six staging, four mart tables, one monthly mart. A review is a diff; a rollback is a revert.

#### [day3#dev-and-prod] Build in dev; promoting to prod moves no data

*Lab 3.2 · step 3*

**plan dev** 11 models built → **check** margin equals the key → **plan prod** 0 models built

Production's views were pointed at the tables dev had built: same model versions, same tables. A virtual environment costs a view per model.

#### [day3#state-aware-rebuild] A change rebuilds what it reaches, and skips the rest

*Lab 3.2 · step 4*

| Change | Kind | Rebuilt | Skipped |
| --- | --- | --- | --- |
| New column in stg_products | non-breaking | 1 | 10 |
| Filter rows in stg_orders | breaking | 3: stg.orders, fct_order_line, margin_monthly | 8 |

#### [day3#full-or-incremental] Rebuild a model in full, or only the time range that is new

*Model kinds*

| Kind | Each run | Use when |
| --- | --- | --- |
| `FULL` | rebuilds every row | the table is small, as all of the wholesaler's are |
| `INCREMENTAL_BY_TIME_RANGE` | rebuilds the days it is given | a fact grows by date and old days do not change |
| `INCREMENTAL_BY_UNIQUE_KEY` | merges changed rows by key | rows change after they arrive |

An incremental model filters its source with the run's range, for example `WHERE order_date BETWEEN @start_ds AND @end_ds`.

#### [day3#verify-agent-sql] A model an assistant wrote runs, has the right grain, and is wrong by 51 million

*Verifying agent-written SQL*

- **116,950,038** revenue of the agent's "margin by product"
- **65,500,535** revenue of the tested mart

Three defects: prices joined without dates, cancelled orders kept, the discount missing. The grain test passes; the reconciliation fails.

#### [day3#checkpoint-2] What rebuilds?

*Checkpoint*

**Question:** You change the rows `stg.orders` returns. The wholesaler's project has eleven models. Which ones does a state-aware plan rebuild?

- A. All eleven
- B. stg.orders and the models downstream of it
- C. stg.orders only
- D. stg.orders and the raw tables it reads

#### [day3#lab-3-2] Models, environments and a state-aware rebuild

Lab 3.2 · 25 min

Build the wholesaler's staging and mart models as version-controlled SQL with SQLMesh, plan them in dev and prod, and show that a change rebuilds only what depends on it.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_2_transformations.ipynb)

- [ ] The project and its first commit (5 min)
- [ ] Write the mart model (6 min)
- [ ] Plan dev, then promote to prod (6 min)
- [ ] Change one model: what rebuilds? (8 min)
- [ ] ✱ Stretch: Review an agent-written model: run it against your tests before you trust it

### Session 3: Data quality tests and contracts

#### [day3#s3] Data quality tests and contracts

*Session 3*

- Write not-null, unique, accepted-value and relationship tests
- Write a data contract for a feed and compile it to SQL checks
- Block a refresh when the contract fails, and say why

Course map: Day 3 of 4, session 3 of 4

#### [day3#four-test-kinds] Four kinds of test cover most of a staging table

*Tests on data*

- **Not null.** every price has an id
- **Unique.** one row per price id
- **Accepted values.** SAR, USD or AED
- **Relationships.** every product exists

A test returns the rows that break a rule: zero rows passes.

#### [day3#data-contract-odcs] The producer and the consumer agree on the feed, in a file both can read

*A data contract*

```yaml
# file: contracts/supplier_prices.odcs.yaml
apiVersion: v3.1.0
kind: DataContract
id: supplier-prices
schema:
  - name: supplier_prices
    properties:
      - name: cost
        logicalType: string
        required: true
        quality:
          - id: cost_positive_number
            type: sql
            query: SELECT count(*) FROM {object} WHERE num({property}) <= 0
            mustBe: 0
```

#### [day3#contract-to-sql] Each rule compiles to one query that returns one number

*Lab 3.3 · step 3*

| Rule | Compiled SQL |
| --- | --- |
| `nullValues` | `SELECT count(*) FROM t WHERE price_id IS NULL` |
| `duplicateValues` | `SELECT count(*) - count(DISTINCT (price_id, updated_at)) FROM t` |
| `invalidValues` | `… WHERE currency NOT IN ('SAR', 'USD', 'AED')` |
| `required` | the column exists in the batch |

Seven quality rules and nine required columns: sixteen checks, all passing on the October feed.

#### [day3#gate-holds] The November batch breaks the contract and the price table does not move

*Lab 3.3 · step 4*

- `cost` renamed to `unit_cost`: `cost_present` fails
- The cost rule cannot run: it fails too
- Hidden behind them: a negative cost, -135.30 on PR-00043
- The fixed batch passes and the refresh runs

- **What the margin reads.** 102 prices before, 102 after the broken batch, unchanged to the halala. October's prices stay until the fix.

#### [day3#meaning-rules-in-contract] Day 2's meaning clauses belong in the same contract file

*From Day 2*

```yaml
# file: contracts/order_lines.odcs.yaml (part)
      - name: discount_pct
        required: true
        quality:
          - id: discount_present
            description: Sent on every line; 0 for no discount. Empty is not 0.
            type: sql
            query: SELECT avg(CASE WHEN {property} IS NULL THEN 1 ELSE 0 END) FROM {object}
            mustBeLessThan: 0.02
```

- A schema rule fails on a broken feed. A profile rule fails on a feed that changed its meaning.
- The description is the sentence the producer agreed to; the threshold is the band from history.

#### [day3#expand-migrate-contract] Expand, migrate, then contract: both fields live until the last consumer moves

*A rename that breaks no one*

1. **1.0.0** freight_sar only
2. **1.1.0 expand** add freight_cost; fill both; a rule says they agree
3. **Migrate** consumers move one at a time; freight_sar still filled
4. **2.0.0 contract** drop freight_sar

Adding a field breaks nobody, so it is a minor version. Removing one breaks whoever still reads it, so it waits, and it is a major version.

#### [day3#cutover-register] Can 2.0.0 drop freight_sar today?

*Read the register, then decide*

| Consumer of the shipment extract | Reads today |
| --- | --- |
| fct_order_line (freight allocation) | `freight_cost` |
| Carrier cost review | `freight_cost` |
| Monthly freight file for finance | `freight_sar` |

- **Parallel check, 14 days of 1.1.0.** 729 rows with both fields; 0 where they disagree.

> **Not yet.** The values agree, but one consumer still reads `freight_sar`. Move it, watch one full cycle of its own run, then ship 2.0.0. Both conditions, every time.

#### [day3#checkpoint-3] The night run

*Checkpoint*

**Question:** The contract fails on a renamed column during the night run, and finance opens the margin report in the morning. What should they find?

- A. A margin computed from whatever columns matched
- B. An empty report until the feed is fixed
- C. A margin with unit_cost mapped to cost automatically
- D. Yesterday's margin, labelled with its last refresh

#### [day3#lab-3-3] A contract that holds

Lab 3.3 · 25 min

Write tests and an ODCS contract for the supplier feed, compile the contract to SQL checks, break the feed on purpose and watch the gate keep the mart unchanged.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_3_contracts.ipynb)

- [ ] Tests on the staged prices (6 min)
- [ ] The contract in YAML (6 min)
- [ ] Compile the contract to SQL checks (6 min)
- [ ] Break the feed: the gate holds (7 min)
- [ ] ✱ Stretch: Quarantine the failing rows instead of blocking: when is that right?

### Session 4: Orchestration

#### [day3#s4] Orchestration

*Session 4*

- Declare the pipeline as assets with dependencies and monthly partitions
- Retry a flaky source and block on a failed check
- Backfill one month after a fix

Course map: Day 3 of 4, session 4 of 4

#### [day3#assets-graph] Declare the tables and what they depend on; the graph follows

*Orchestration*

1. **supplier_prices** retry 3 times
2. **november_batch** contract check, blocking
3. **current_prices**
4. **fct_order_line**
5. **margin_monthly** by month

#### [day3#retry-or-block] Retry the transport; block on the data

*Lab 3.4 · steps 2 and 3*

- **Retried: the API answers 503 twice.** `RetryPolicy(max_retries=3, delay=0.2)`. Two failures, two retries, 127 versions loaded.
- **Blocked: the contract fails.** `blocking=True`. current_prices and fct_order_line: "Not executing".

A second try can fix a timeout. It cannot fix a renamed column.

#### [day3#partitions-backfill] Partition the margin by month and a backfill touches one month

*Lab 3.4 · step 4*

| Month | Margin | Built by run |
| --- | --- | --- |
| 2026-08 | 5,413,128 | the first month's run |
| 2026-09 | 4,807,938 | the second month's run |
| 2026-10 | 4,985,708 | **the backfill** |

The backfill rebuilt October only; August and September keep the runs that built them.

#### [day3#lineage-events] Every run can say what it read and what it wrote

*Lineage*

```json
// file: one OpenLineage-style event
{"eventType": "COMPLETE",
 "run": {"runId": "6e655101-…"},
 "job": {"namespace": "wholesale", "name": "fct_order_line"},
 "inputs": [{"namespace": "wholesale", "name": "current_prices"}],
 "outputs": [{"namespace": "wholesale", "name": "fct_order_line"}]}
```

Lineage answers the auditor's question: which run, from which inputs, produced the number on the report.

#### [day3#alert-owner-can-act] An alert the owner can act on says what failed, what was held and what stayed

*After the block*

| Field | The November supplier batch |
| --- | --- |
| Contract and rule | supplier-prices, cost_present |
| Batch | batch_2026-11-01, 37 rows, kept in raw |
| Not refreshed | current_prices and fct_order_line: "Not executing" |
| In place | October's prices, from the last run that passed |
| Who acts | the supplier feed's owner, named in the contract |

#### [day3#checkpoint-4] Retry or block?

*Checkpoint*

**Question:** Four failures in last week's runs. Which one should a retry policy handle?

- A. The supplier API timed out after 30 seconds
- B. The contract found a negative cost
- C. A model divides by a column that was renamed
- D. The warehouse disk is full

#### [day3#lab-3-4] Assets, a failure, a retry and a backfill

Lab 3.4 · 25 min

Declare the pipeline as Dagster assets on a nightly schedule, watch a retry absorb a flaky API, let the contract check block the mart, fix the feed and backfill one month.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_4_orchestration.ipynb)

- [ ] Assets, their graph and a schedule (6 min)
- [ ] A flaky source and a retry policy (5 min)
- [ ] The broken feed: the check blocks the mart (7 min)
- [ ] Fix, then backfill one month (7 min)
- [ ] ✱ Stretch: Emit lineage events for each run

#### [day3#day-3-recap] Three things to keep from today

*Day 3*

- **Grain, then the star.** One sentence, tested; facts at that grain; unknown members; history by version.
- **Models with state.** Files in git, environments, rebuilds that reach only what changed.
- **Fail safely.** A contract with an owner, a blocking check, retries for the transport, backfills by partition.

#### [day3#tomorrow-scale] Tomorrow the mart leaves DuckDB's file and becomes an open table

*Day 4 · Scale and production*

- An Iceberg table that a second engine reads, at today's snapshot and at last week's
- When a distributed engine pays, measured on a laptop
- Shipment events that arrive late, and the reorder model's features computed one way for training and serving

Before tomorrow: run `uv run python -c "import pyiceberg, dask"`, or open Lab 4.1 in Colab once.

## Day 4: Scale and production

#### [day4#title] Scale and production

*SDAIA Academy · Modern Data Engineering*

Day 4

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · AE-306

#### [day4#agenda] Scale and production

*Today*

- **Session 1 · Open table formats**: Snapshots, schema evolution, partition specs and time travel, read by more than one engine
- **Session 2 · Distributed processing when measured**: Partitions, shuffles and stages, and the measurement that decides whether you need them
- **Session 3 · Streaming fundamentals**: Logs, offsets, delivery guarantees, event time, windows and watermarks, reconciled with batch
- **Session 4 · Feature pipelines for training and serving**: One feature definition for the backfill and the request: parity tests on replayed requests, backfills that do not read the future, and freshness

#### [day4#review-day-3] The run that half failed

*Review of Day 3*

**Question:** Last night the supplier API timed out twice and then answered, and the contract check failed on the November batch. What should the run log show?

- A. The supplier load failed; nothing else ran
- B. Everything refreshed, with two warnings
- C. The load succeeded after retries; the check failed; the prices and the mart were not refreshed
- D. The check was retried three times and then skipped

### Session 1: Open table formats

#### [day4#s1] Open table formats

*Session 1*

- Write a table in an open format with a partition spec
- Evolve its schema without rewriting data
- Query an earlier snapshot from a second engine

Course map: Day 4 of 4, session 1 of 4

#### [day4#why-table-format] A folder of Parquet files is not a table

*Open table formats*

| A table needs | Files alone | A table format adds |
| --- | --- | --- |
| Atomic writes | a reader can see half a write | a new snapshot appears in one commit |
| A schema that changes | old files disagree with new | columns tracked by id |
| Partitions | folder names, filter by hand | a partition spec, hidden from queries |
| History | overwritten | snapshots you can query by id |

#### [day4#iceberg-metadata-layers] Catalogue, metadata, manifests, data files: a reader walks down

*Lab 4.1 · step 2*

1. **Catalogue** points to the current metadata file
2. **metadata.json** schema, partition spec, snapshots
3. **Manifests** data files with column statistics
4. **Parquet** one file per month here

The lab's catalogue is a SQLite file; in production a REST catalogue (Polaris, Nessie, Glue and others) holds the pointer.

#### [day4#hidden-partitioning] Partition by month of the order date; filter on the date

*Lab 4.1 · step 1*

```python
# file: PyIceberg
table = catalog.create_table("mart.margin_lines", schema=lines.schema)
with table.update_spec() as spec:
    spec.add_field("order_date", MonthTransform(), "order_month")
table.append(august_and_september)          # 11,590 lines, 2 files
```

A query on `order_date` prunes months without naming a partition column: the fix for Day 1's checkpoint about the filter that read every folder.

#### [day4#schema-evolution-ids] Add freight in October: a metadata change, not a rewrite

*Lab 4.1 · step 3*

- The new column gets the next id (14); August's files have no column 14 and read it as null.
- The lab checks that every data file of the first snapshot is still there, unchanged.
- A rename changes the name, not the id: old files keep reading correctly.

- **Two snapshots.** The first: August and September. The current: three months with freight.

#### [day4#two-engines-same-answer] PyIceberg and DuckDB give identical answers at both snapshots

*Lab 4.1 · step 4*

| Margin (SAR) | PyIceberg | DuckDB |
| --- | --- | --- |
| Current, 2026-10 | 4,985,707.94 | 4,985,707.94 |
| Current, 2026-08 | 5,413,127.73 | 5,413,127.73 |
| First snapshot | 2 months, no October | 2 months, no October |

```sql
-- file: DuckDB
SELECT … FROM iceberg_scan('…/metadata/00002-….metadata.json',
                           snapshot_from_id = 8043377048285445159)
```

#### [day4#deletes-compaction-expiry] A deleted row stays in its file until maintenance removes it

*Deletes and maintenance*

| Operation | What it writes | What it leaves behind |
| --- | --- | --- |
| Delete or update a row | a rewritten data file, or a **deletion vector** marking the row's position | the old file, still read by earlier snapshots |
| Many small appends | many small data files | slow scans: Day 1's small-files problem |
| **Compaction** | fewer, larger files with the deletes applied | the replaced files, until they expire |
| Expire snapshots | shorter history | nothing: files no snapshot needs are deleted |

Maintenance is scheduled like any other asset. Until it runs, "deleted" means "hidden from the current snapshot".

#### [day4#checkpoint-1] The rename

*Checkpoint*

**Question:** An analyst renames `cost` to `unit_cost` in the Iceberg margin table. What happens to the Parquet files written in August?

- A. They are rewritten with the new name
- B. Nothing: they are read by column id under the new name
- C. They read the column as null from now on
- D. They are dropped with the old snapshots

#### [day4#lab-4-1] The mart as an Iceberg table

Lab 4.1 · 25 min

Write the margin mart to an Iceberg table partitioned by month, add a column, append a month, and read the current and an earlier snapshot from DuckDB with identical results.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_1_table_format.ipynb)

- [ ] Create the table and its partition spec (6 min)
- [ ] Walk the metadata on disk (4 min)
- [ ] Evolve the schema and append (6 min)
- [ ] Two engines, two snapshots (9 min)
- [ ] ✱ Stretch: Expire old snapshots and see which files go

### Session 2: Distributed processing when measured

#### [day4#s2] Distributed processing when measured

*Session 2*

- Explain partitions, shuffles and stages in a distributed engine
- Run the same transformation on a local cluster and a single node
- Decide from measured time and memory, not from habit

Course map: Day 4 of 4, session 2 of 4

#### [day4#partitions-shuffles-stages] Partitions, shuffles and stages

*Distributed processing*

- **Partitions.** The data split into pieces that workers process in parallel.
- **Shuffle.** Rows move between workers so equal keys meet: for joins and group-bys. The expensive step.
- **Stages.** The work between two shuffles; a stage ends where data must move.

#### [day4#broadcast-join] A small table is broadcast, so the join needs no shuffle

*Lab 4.2 · step 3*

```
# file: Dask's optimised plan
Sum(TreeReduce)
  Sum(GroupByChunk)
    Filter: valid_from <= order_date <= valid_to
      BlockwiseMerge: on product_id
        FromPandas  npartitions=8   (the lines)
        FromPandas  npartitions=1   (102 prices)
```

Each partition of lines meets the whole price list where it is; the month sums combine in a tree.

#### [day4#one-node-wins] At a million lines, one node is 160 times faster and uses a 27th of the memory

*Lab 4.2 · full run*

| Lines | DuckDB, one node | Dask, local cluster |
| --- | --- | --- |
| 176,650 | 0.13 s | 5.8 s |
| 1,059,900 | 0.16 s, 9 MB | 26.7 s, 243 MB |
| 4,239,600 | 0.51 s | 95.8 s |

The cluster never caught up on a 32 GB laptop. Same answer from both, to the riyal.

#### [day4#when-a-cluster] Choose a cluster when one machine cannot hold the work, not before

*The decision*

- The data, with the working space of the query, no longer fits one machine's memory and disk.
- A deadline that one machine cannot meet, shown by a measurement.
- Many independent jobs at once, where the cluster is shared.

> **The wholesaler:** three months of lines are a few megabytes. Ten years would be under a gigabyte. One node.

#### [day4#checkpoint-2] Which engine?

*Checkpoint*

**Question:** Your largest table is 3 GB of order lines and your laptop has 16 GB of memory. A colleague proposes a Spark cluster for the nightly margin. What do you answer?

- A. Yes: Spark is the standard for data engineering
- B. Yes, once the table passes 4 GB
- C. Wait until finance complains about speed
- D. One node, and measure again when the data grows

#### [day4#lab-4-2] One node or a local cluster

Lab 4.2 · 25 min

Run the heaviest transformation, the as-of margin join, on Dask in local cluster mode and on DuckDB, and compare run time and peak memory at two data sizes.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_2_distributed.ipynb)

- [ ] The heaviest transformation on one node (5 min)
- [ ] The same on a local cluster (8 min)
- [ ] Read the task graph: where is the shuffle? (5 min)
- [ ] Time and memory at two sizes (7 min)
- [ ] ✱ Stretch: Find the size at which the cluster wins on your laptop

### Session 3: Streaming fundamentals

#### [day4#s3] Streaming fundamentals

*Session 3*

- Consume a log by offset and commit progress
- Make a consumer idempotent under at-least-once delivery
- Window by event time with a watermark and reconcile with batch

Course map: Day 4 of 4, session 3 of 4

#### [day4#log-offsets-groups] A log, offsets and consumer groups

*Streaming fundamentals*

- Producers append events; each gets the next **offset**.
- A consumer group commits the offset it will read next, so a restart resumes there.
- Several groups read the same log independently: operations and finance each have their own position.

- **Lab 4.3.** 2,312 shipment events, one partition, read in batches of 100, committed after each batch.

#### [day4#at-least-once] A crash before the commit replays the batch: count by key, not by event

*Lab 4.3 · step 2*

- **747** deliveries, counting events
- **709** deliveries, by shipment id

The consumer crashed at offset 1,049 with its last commit at 1,000, and the carriers sent 55 events twice. Keyed by shipment, the replay changes nothing.

#### [day4#event-time-watermark] Window by when it happened; close the window when the watermark passes

*Event time*

1. **Event time** delivered on 21 October
2. **Watermark** latest event time minus allowed lateness
3. **Window closes** 21 October emitted
4. **Late event** dropped and logged

#### [day4#watermark-tradeoff] A longer watermark answers later and drops less

*Lab 4.3 · step 4 and stretch*

| Item | Value |
| --- | --- |
| 1 hour | 22 dropped |
| 1 day | 9 dropped |
| 3 days | 0 dropped |

Every delivery the stream misses is a late event the watermark dropped; the daily batch recount (709 deliveries) repairs it.

#### [day4#checkpoint-3] One hour or one day?

*Checkpoint*

**Question:** Operations wants yesterday's deliveries on the screen each morning; finance closes the month from the batch. Which watermark fits operations?

- A. Short, with the late events logged and the batch reconciling
- B. Three days, so nothing is ever dropped
- C. No watermark: count events as they arrive
- D. Replace the stream with the nightly batch

#### [day4#lab-4-3] Shipment events with a watermark

Lab 4.3 · 25 min

Consume shipment events from a local single-broker log, survive a crash without double counting, handle late arrivals with a watermark and reconcile daily deliveries with the batch result.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_3_streaming.ipynb)

- [ ] Produce and consume by offset (5 min)
- [ ] Crash, replay and count once (7 min)
- [ ] Daily windows with a watermark (8 min)
- [ ] Reconcile with the batch result (5 min)
- [ ] ✱ Stretch: Two watermarks: what each one drops and how late it answers

### Session 4: Feature pipelines for training and serving

#### [day4#s4] Feature pipelines for training and serving

*Session 4*

- Find the causes of train-serve skew by replaying requests through both paths
- Compute training and serving features from one definition
- Backfill a new feature without reading the future

Course map: Day 4 of 4, session 4 of 4

#### [day4#model-sees-two-numbers] The model learnt from one number and is scored on another

*Back to the reorder model*

- Lab 1.3 built the training set in the warehouse: orders in the last 30 days, their revenue, days since the previous order.
- The sales app scores each order the moment it is saved. Its team wrote the same three features in the app's own code.
- Two pieces of code, one name per feature. AE-201 called the result train-serve skew.

- **What sales saw in the pilot.** Almost no customer was flagged as about to go quiet, though about one order in five is followed by a quiet week.

#### [day4#batch-path-request-path] A batch path computes features for training; a request path computes them for serving

*Where features are computed*

|  | Batch path | Request path |
| --- | --- | --- |
| When | once, over every past moment (a backfill) | for one customer, now, in milliseconds |
| Reads | the warehouse, loaded nightly | the order database, or a store of precomputed values |
| Written by | the data team, in SQL | often the application team, in the app's language |
| Fails how | a value from the future (Lab 1.3) | a different definition, or a stale value |

#### [day4#parity-replayed-requests] Replay past requests through both paths and count the disagreements

*Lab 4.4 · step 2*

| Item | Value |
| --- | --- |
| orders_30d | 100% of 300 |
| revenue_30d | 100% of 300 |
| days_since_prev | 4.7% of 300 |

A parity test: the same customer at the same moment, through each path; equal when they differ by at most 0.05.

#### [day4#three-causes-counted] Three causes, and each one is counted, not guessed

*Lab 4.4 · step 3*

| The app's code | The batch definition | Effect |
| --- | --- | --- |
| `created_at <= at` | strictly before t | the scored order counts itself: +1 on every row |
| any status | confirmed orders only | +1 per cancelled order; 14 rows with a cancelled "previous order" |
| `qty * unit_price_sar` | after the discount | revenue higher by the discount, 1.29% of gross on average |

The check: app minus batch equals 1 plus the cancelled orders in the window, on all 300 rows.

#### [day4#one-definition-two-callers] One definition, called by the backfill and by the request

*Lab 4.4 · step 4*

```python
# file: the feature definition, in one place
def features_sql(requests: str) -> str:   # any table of (order_id, customer_id, t)
    return f"""... FROM {requests} q LEFT JOIN past p
               ON p.customer_id = q.customer_id AND p.created_at < q.t ..."""

backfill = con.sql(features_sql("training"))       # 4,682 past moments
one = serve("C-1044", 51877, now)                    # a one-row table, the same SQL
```

The backfill reproduces all 4,682 training rows; 50 single requests equal the backfill: 0 mismatches.

#### [day4#backfill-new-feature] A backfill computes a new feature as of every past moment, not as of today

*A new feature for an old model*

- Sales asks for `cancelled_30d`. The model needs it for all 4,682 training rows.
- Each value reads only orders created before its own `t`.
- Test: no source timestamp at or after `t`; one value per training row.

- **Backfill or wait?** Backfill when the sources keep their history. When they overwrite it, start logging the feature now and train on it later.

#### [day4#online-freshness] A precomputed value is as old as its last refresh

*Serving from precomputed values*

1. **Nightly batch** computes every customer's features
2. **Online store** one row per customer, keyed for fast reads
3. **Request** reads the row in a millisecond

- At 14:00 the row still holds last night's values: today's orders are missing.
- Train with the same cut-off (Lab 1.3's stretch: 1,221 rows change), or refresh the row from the event stream of Session 3.

#### [day4#feature-store-pattern] A feature store packages definitions, an offline store, an online store and point-in-time joins

*The pattern, packaged*

- **Definitions.** Each feature written once, with its entity, source and freshness.
- **Offline store.** History for training sets, joined as of each row's timestamp.
- **Online store.** The latest value per entity, for requests.
- **Materialisation.** The job that copies fresh values from offline to online.

Open source (Feast) and cloud platforms offer it. The tests of this course still apply: parity, no future, freshness.

#### [day4#checkpoint-train-serve] Where is the skew?

*Checkpoint*

**Question:** A parity test on 500 replayed requests shows that "visits in the last 7 days" differs on every row by exactly 1, while "days since last visit" agrees on all rows. What is the most likely cause?

- A. The online store was refreshed late
- B. The serving code counts the current visit in its own window
- C. The serving code includes cancelled visits
- D. Rounding differences between the two engines

#### [day4#lab-4-4] One feature, two paths

Lab 4.4 · 25 min

Replay 300 past orders through the batch path and the sales app's own feature code, count the mismatches and their causes, and replace both with one definition that serves the backfill and a single request.

[Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_4_feature_parity.ipynb)

- [ ] Read both definitions and predict where they differ (4 min)
- [ ] A parity test on 300 replayed orders (7 min)
- [ ] Three causes, each counted (6 min)
- [ ] One definition for the backfill and the request (8 min)
- [ ] ✱ Stretch: Backfill a new feature without reading the future

#### [day4#day-4-recap] Three things to keep from today

*Day 4*

- **Open tables.** Snapshots, ids, hidden partitions: two engines, one answer, any point in time.
- **Measure before you scale.** One node until a measurement says otherwise; know your shuffles.
- **One definition, two paths.** Training and serving call the same feature code; a parity test proves they agree.

#### [day4#tomorrow-capstone] Tomorrow you build the wholesaler's margin mart from raw sources to an Iceberg table

*Day 5 · Capstone*

- Start from `labs/capstone/`: the starter, the contract, the reference models
- The assessor re-runs your pipeline from a clean checkout
- An eight-minute defence of one modelling decision

Before tomorrow: create an empty public GitHub repository for your submission and read `labs/capstone/README.md`.

## Capstone: Capstone: the margin mart and its defence

#### [day5#title] Capstone: the margin mart and its defence

*SDAIA Academy · Modern Data Engineering*

Capstone

AI Engineering Track · 4 teaching days + capstone day · 8 min talk and demo · AE-306

#### [day5#agenda] How the day runs

*Capstone*

- **The brief, the rubric and the last build**: what the assessor re-runs, then the morning to finish
- **Defences**: eight minutes each, with questions after
- **Review and closing**: the trainer's review, the follow-up task

#### [day5#the-brief] The wholesaler's margin mart, from the raw extracts to an Iceberg table

*What you build*

- **Ingest** the API and the change feed; supplier history as type 2.
- **Model** a star at order-line grain, cost as of the order date.
- **Test** and reconcile with finance's five answers.

- **Gate** each batch with the contract: a broken one changes nothing.
- **Store** the mart as Iceberg, read by a second engine.
- **Feed** the reorder model: features as of each order, one definition, a parity test.

> **Starter:** `labs/capstone/pipeline.py` has the nine steps, each naming the lab it reuses. The first is done.

#### [day5#rerun] The assessor clones your repository and runs it from nothing

*Reproducibility*

```
git clone <your repository>
# then the commands of your README; with the starter:
cd <it>/labs && uv sync
uv run python capstone/pipeline.py
uv run python capstone/pipeline.py --batch broken
uv run python capstone/pipeline.py --backfill 2026-10
```

| Run | Must show |
| --- | --- |
| Fixed batch | row counts and test results equal to your README; exit status 0 |
| Broken batch | the contract's failed checks, the mart not refreshed, and exit status 1 |
| Second run | no new rows from the API |
| Backfill | one month rebuilt, the others untouched |

> **Clone it yourself first,** into a new folder. A file only on your laptop fails the run.

#### [day5#rubric] The rubric

*How the repository is scored*

| Item | Value |
| --- | --- |
| Correctness of the mart | 25% |
| Ingestion and history | 20% |
| Tests and contract | 20% |
| Orchestration and recovery | 15% |
| Table format and features | 10% |
| Reproducibility | 10% |

> **The repository is 60% of your result** and needs at least 60% on this rubric. The defence is 20%, the supervised checks 20%. The pass mark is 70% overall.

#### [day5#defence-format] Eight minutes for each defence

*Format*

- **3 · One modelling decision.** What you chose, the alternative, and the number that shows you were right.
- **3 · A transformation we pick.** What it reads, what it writes, and what would break it.
- **2 · The broken batch.** The run log: what was caught, what stayed in place.

> **AI-full.** Coding agents were allowed. Explaining what they wrote is part of the defence.

#### [day5#running-order] Who defends when

*Running order*

| # | Participant | Transformation selected |
| --- | --- | --- |
| 1 |  |  |
| 2 |  |  |
| 3 |  |  |
| 4 |  |  |
| 5 |  |  |
| 6 |  |  |
| 7 |  |  |
| 8 |  |  |

#### [day5#final-prep] Final prep · 20 minutes

*Before the first defence*

Clone your repository into a new folder and run it twice.

#### [day5#now-presenting] Defence

*Now defending*

#### [day5#review] What the defences showed

*Trainer review*

- **Strongest patterns.** What several marts got right.
- **Common gaps.** What most would fix next.
- **One surprise.** Something nobody expected.

#### [day5#what-next] The follow-up task, and the AE Associate badge

*What next*

- **Follow-up task.** Within four weeks, put one contract gate in front of a feed at work and report what it caught.
- **Keep the repository.** It is the evidence the AE Associate badge looks at.

#### [day5#thanks] Thank you

*SDAIA Academy*

Modern Data Engineering
