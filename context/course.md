---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.4.1"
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

#### [day1#course-map] The course at a glance

*Modern Data Engineering*

### Session 1: Platform shapes

#### [day1#s1] Platform shapes

*Session 1*

- Tell a transactional workload from an analytical one by its access pattern
- Measure a point lookup and an aggregate on a row store and a column store
- Place a workload in a layer and justify it in one sentence

Course map: Day 1 of 4, session 1 of 4

#### [day1#margin-problem] A wholesaler's margin report is wrong, and nobody can say by how much

*The case for the week*

- **The case organisation**: a fictional private importer and wholesaler of food and household goods in three cities
- 240 business customers, 18 suppliers in five countries
- Its data: an order database and nightly copies of it, supplier prices, supplier changes, shipment events. All synthetic.

- **The finance controller.** Signs the monthly margin: revenue minus cost.
- **The procurement data owner.** Owns the supplier prices.
- **The sales lead.** Wants a model that flags customers about to stop ordering.

#### [day1#course-assumes] What this course assumes you know

*Refresher*

- The grain of a table is what one row stands for; its key is the column, or columns, that identify that row.
- A join repeats a row that matches several: a fan-out. An inner join drops unmatched rows; a left join keeps them.
- Parquet is an open file format that stores typed, compressed columns; a scan reads only the columns it names.

More depth: FN-104.

#### [day1#two-access-patterns] The sales app and finance ask the same database opposite questions

*Two kinds of question*

|  | Sales app | Finance |
| --- | --- | --- |
| Rows touched | a few, found by key | millions, scanned |
| Columns | all of one row | a few of every row |
| Writes | many small, at once | none, or a nightly batch |
| Who waits | a person, in milliseconds | a report, in seconds |
| Its name | transactional workload | analytical workload |

#### [day1#rows-or-columns] Keep each order together, or keep each field together

*Storage layout*

- **Row store (SQLite, PostgreSQL).** One read returns a whole order line; an index on `order_id` finds it. Summing one field reads every field.
- **Column store (DuckDB).** A sum reads only `qty`, `unit_price_sar` and `discount_pct`, compressed. Fetching one whole row touches every column.

#### [day1#lookup-vs-aggregate-measured] One order or one monthly sum: which engine is faster?

*The same two questions, timed*

| 552,090 lines, same SQL | One order | Monthly sum |
| --- | --- | --- |
| SQLite (rows, indexed) | 0.04 ms | 662 ms |
| DuckDB (columns) | 1.87 ms | 56 ms |

Each engine wins its own question by more than ten times. Your numbers will differ; the direction will not.

#### [day1#elt-load-then-transform] Copy first, transform where the analysis runs

*From one store to the other*

**Extract** nightly copy of orders → **Load** unchanged, into raw → **Transform** SQL in the analytical engine

This order is called ELT: extract, load, transform. It keeps the evidence: a wrong rule can be fixed and re-run on the raw copy.

#### [day1#raw-staging-marts] Three layers, and each has one job

*Layered refinement*

- **Raw.** Exactly as received, dated, never edited.
- **Staging.** Typed, no repeats, one row per key. One cleaned table per source.
- **Mart.** Tested tables that answer one team's questions, here finance's.

Some teams say bronze, silver and gold. The rule matters more: each layer reads only the one before.

#### [day1#warehouse-lake-lakehouse] Where do the tables live, and who can read them?

*Three platform shapes*

| Storage | Read by | Good at | Shape |
| --- | --- | --- | --- |
| the engine's own format | that engine | modelled, tested tables | Warehouse |
| open files (Parquet, JSON) in cheap cloud storage (object storage) | any engine | raw history; files, not tables | Lake |
| the same open files, plus a layer that makes them tables | several engines | real tables over open files | Lakehouse |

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

#### [day1#duckdb-in-process] Query a CSV file from a notebook

*Raw extracts, first look*

```python
# file: count orders by status
import duckdb
con = duckdb.connect()
con.sql("""
  SELECT status, count(*) AS orders
  FROM read_csv('data/raw/extracts/orders.csv')
  GROUP BY ALL""")
```

No server, no login, no load: DuckDB runs inside Python, and a CSV, Parquet or JSON file is a table.

#### [day1#profile-before-query] One row should be one order line. Is it?

*Before any sum*

- **18,630** lines in the extract
- **18,403** distinct (order, line) keys

227 lines are there twice. To profile a table is to describe it with a few counts like these before you use it.

#### [day1#joins-that-multiply] Three joins: what happens to the number of rows?

*Joins*

| Join | Rows after it |
| --- | --- |
| lines to orders on `order_id` | same count: each line has one order |
| lines to prices on `product_id` only | one per price version: a fan-out |
| orders to customers, inner | orders of an erased customer disappear |

> **Count before and after every join.** A change you cannot explain is a defect.

#### [day1#price-valid-on-date] Join each line to the price valid on its order date

*Cost at the right price*

```sql
-- file: the price join
JOIN read_csv('prices.csv') AS pr
  ON pr.product_id = l.product_id
 AND o.order_date BETWEEN pr.valid_from
                     AND coalesce(pr.valid_to, DATE '9999-12-31')
```

- 58 products, 102 price versions: prices changed inside the quarter.
- Costing with today's price would move last month's margin at every price update.

#### [day1#reproduce-before-trust] August in two reports: how far apart are they?

*The gap to explain*

| August | Revenue (SAR) | Margin % |
| --- | --- | --- |
| Old report: every extract line, summed | 23,219,590 | 24.23 |
| Finance's reference | 22,305,918 | 24.27 |

Revenue is 4.1 percent too high, and the percentage hides it: revenue and cost are inflated together.

#### [day1#ai-off-lab] Lab 1.2 is done without an AI assistant

*How this lab runs*

- The evidence is your own queries and your note on two defects.
- The supervised entry and exit checks are AI-off too: 20% of your result. Later labs allow hints.

- **Why.** You can only check a generated query if you can write one yourself.

#### [day1#checkpoint-2] Above the reference

*Checkpoint*

**Question:** Your September revenue is 7 percent above finance's reference and the margin percentage is almost the same. Which check do you run first?

- A. Compare every price with the price list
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

> **Recap.** A model learns from past rows: the features are its inputs, the label is the answer it learns to predict.

1. **Before t** the features: only what was known
2. **t** an order is placed; the model scores it
3. **After t** the label: does the customer order again within 7 days?

A value from after `t` inside a feature is the answer, copied into the question. That is leakage.

#### [day1#label-window-closed] Which label does an order of 28 October get?

*The end of the data*

The label says whether the customer orders again within 7 days. The data ends on 31 October.

- **368** orders after 24 October: no label yet, left out
- **4,682** orders whose 7 days are over: a closed window
- **19.2%** of them: no reorder within 7 days

#### [day1#todays-table-leaks] Join today's customer table to past orders

*A candidate feature*

| Customer status today | Training orders | No reorder in 7 days |
| --- | --- | --- |
| active | 4,540 | 18.2% |
| dormant | 129 | 51.9% |

- **When was "dormant" written?** On 28 October, for customers with no order in 21 days: decided from the very orders the label counts.

The table already knows how the story ended. The model looks strong on past data and fails on a new order.

#### [day1#as-of-join] Take the latest value at or before each row's moment

*The value at the time*

```sql
-- file: the credit limit at t
SELECT l.*, h.credit_limit_sar
FROM labels l
ASOF LEFT JOIN credit_hist h
  ON l.customer_id = h.customer_id   -- the same customer
 AND l.t >= h.valid_ts              -- the latest limit not after t
```

- This is an as-of join, or point-in-time join.
- Each label row gets at most one history row, so no fan-out.
- LEFT keeps a row with no history and gives it NULL.

#### [day1#as-of-measured] How many of the 4,682 rows had a different credit limit at the time?

*The limit then, the limit now*

- **330** rows where the limit then differs from today's
- **13** rows with no history: the erased customer, kept with NULL

Rows before and after the join: 4,682 and 4,682.

#### [day1#past-only-history] History features read the past only: strictly before the moment

*A customer's own history*

```sql
-- file: two features per training row
LEFT JOIN past p
  ON p.customer_id = w.customer_id
 AND p.created_at < w.t                 -- before t, never at t
...
count(...) FILTER (WHERE p.created_at >= w.t - INTERVAL 30 DAY) AS orders_30d,
epoch(w.t - max(p.created_at)) / 86400           AS days_since_prev
```

- `orders_30d`: the customer's orders in the 30 days before `t`
- `days_since_prev`: the gap to the latest earlier order

#### [day1#boundary-off-by-one] What changes if < becomes <=?

*The boundary*

| Join condition | The "previous order" it finds | days_since_prev |
| --- | --- | --- |
| `p.created_at < w.t` | the last order before it | the real gap: 3.7 days on average |
| `p.created_at <= w.t` | the order itself | 0 on every row; 4,646 of 4,682 rows change |

> **A model learns the boundary.** Trained on zeros, it meets real gaps when it scores, and every customer looks unusual.

#### [day1#known-at-time] An order at 14:00: what does the warehouse know about today?

*Two clocks*

- Nothing. The extracts land once a night, at 03:00.
- Event time is when something happened; arrival time is when the warehouse got it.
- Scoring live orders is called serving. Train only on what had arrived by then.

**1,221** training rows whose orders_30d changes when only last night's load is visible

#### [day1#training-set-tests] Three tests on every training set

*Before anyone trains on it*

| Test | Query | Result |
| --- | --- | --- |
| One row per labelled order | `count(*) = count(DISTINCT order_id)` | 4,682 = 4,682 |
| No source at or after t | `count(*) WHERE newest_source >= t` | 0 |
| Each as-of value is the latest at t | compare with `arg_max(value, valid_ts)` | 0 differ |

Keep each row's newest source timestamp until the file is written.

#### [day1#checkpoint-future-feature] Too good on past data

*Checkpoint*

**Question:** A training set predicts whether an order is paid late. Its features come from the orders before each order, the customer's segment from today's customer table, and the price valid on the order date. Accuracy on past data is far above the pilot's. Where do you look first?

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

#### [day1#layout-after-format] The same rows in Parquet can be cheap or dear to read

*The bytes a query reads*

- **The format.** Parquet: a scan reads only the columns it names.
- **Order inside a file.** Which rows sit together, so a reader can skip the rest.
- **Folders and files.** One folder per value of a column, a partition: a query opens only the folders it needs.

The format makes a scan cheaper. The layout decides how much is scanned.

#### [day1#query-log-first] Start from the query log, not from the table

*What actually runs*

The log lists every query that ran. One week on the order lines:

| Query | Who | Filters on | Runs |
| --- | --- | --- | --- |
| Q1, Q2: margin, one month | finance | month | 65 |
| Q3: one customer, 90 days | sales | customer_id, order_date | 60 |
| Q4: one product, one month | procurement | month, product_id | 30 |
| Q5: revenue, last seven days | dashboard | order_date | 70 |
| Q6: every line | audit | nothing | 1 |

#### [day1#filter-shares] Which columns do the week's 226 runs filter on?

*From runs to shares*

| Item | Value |
| --- | --- |
| order_date | 57.5% |
| month | 42.0% |
| customer_id | 26.5% |
| product_id | 13.3% |

Month is the order date at a coarser grain: together, 225 of 226 runs.

#### [day1#partition-key-rules] Four tests for a partition column

*Choosing the partition column*

- **Filtered often.** Month: 99% of runs, through the date.
- **Few values.** 3 months, against 92 days.
- **Never updated.** An order's month does not change, so rows never move folder.
- **Big files.** Opening a file must cost little beside reading it.

Customer fails two: one run in four filters on it, and it has 240 values.

#### [day1#row-group-statistics] A reader can skip a block of rows without opening it

*Inside a Parquet file*

- Parquet stores rows in blocks, each a row group.
- The file's footer keeps each group's minimum and maximum per column, so a reader skips groups that cannot match.

| Rows | Groups that may hold 14 Sep |
| --- | --- |
| shuffled | 7 of 7 |
| sorted by date | 2 of 15 |

#### [day1#sort-inside-partitions] Sales filters on customer_id. How can the layout help?

*The second filter*

- Sort inside each partition: in the month folder, write the rows ordered by `customer_id`, then `order_date`.
- Sales' query for one customer then opens one or two row groups of each month.
- The partition serves 99% of runs, when a date filter also names the month; the sort serves the next 27%, with no extra file.

#### [day1#hive-partitions] Three folders, one month asked for: what is read?

*One folder per month*

```sql
-- file: write by month, read one month
COPY big TO 'by_month' (FORMAT parquet, PARTITION_BY (month));
-- by_month/month=2026-08/…  month=2026-09/…  month=2026-10/…
SELECT … FROM read_parquet('by_month/*/*.parquet', hive_partitioning = true)
WHERE month = '2026-09'
```

The September query opens 1 file of 3: 2.8 MB of 9.6 MB. This is partition pruning.

At this size the time hardly changes; on object storage the bytes are the bill.

#### [day1#too-many-small-files] What if we partition by day and by customer?

*Finer partitions*

- **3,841** files, most under 4 kilobytes
- **15 ms → 2,725 ms** a full scan: one file against all of them

180 times slower: every file has a footer to open and a request to make.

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

- **Reproduce before you trust.** Count against keys, join on the valid price, match a reference to the riyal.
- **Train on what was known.** Labels from closed windows; features from the past only.
- **Lay files out for the reads.** Partition by the filter most runs use, sort by the next, avoid small files.

#### [day1#tomorrow-ingest] Tomorrow the data stops arriving as tidy extracts

*Day 2 · Ingest and guard*

- Supplier prices served page by page, with corrections sent later
- Supplier changes that arrive twice, out of order, or as a deletion
- A new release of the order app that changes what the data means, not its shape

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

#### [day2#supplier-api-shape] A program asks for prices and gets one page of twenty

*Where supplier prices come from*

```json
// file: GET /prices?updated_since=…
{"data": [{"price_id": "PR-00009", "product_id": "P-1006",
           "supplier_name": "مؤسسة مورد الحبوب S-02", "cost": "81.22",
           "currency": "SAR", "unit": "carton",
           "valid_from": "2026-07-01", "updated_at": "2026-06-24T20:17:00+03:00"}, …],
 "next_cursor": "WyIiLCAyMF0="}
```

- A web address that answers programs is an API (application programming interface).
- Its cursor is a bookmark to the next page: send it back, never parse it.
- Corrections come later: the same `price_id`, a newer `updated_at`.

#### [day2#paging-and-backoff] Follow every page, and wait when the API says so

*Every page, at the API's speed*

```python
# file: fetch_since
while True:
    resp = requests.get(f"{base}/prices", params=params, timeout=10)
    if resp.status_code == 429:
        time.sleep(float(resp.headers.get("Retry-After", "1")))
        continue
    resp.raise_for_status()
    page = resp.json(); records += page["data"]
    if not page["next_cursor"]:
        break
    params = {"cursor": page["next_cursor"]}
```

- An API that caps how often you may call has a rate limit; its answer is 429, too many requests.
- Wait, then repeat the same request: no page is lost.

#### [day2#two-decisions-idempotent] Two decisions make a load safe to repeat

*Loads that can run twice*

- **A key for one record version.** `(price_id, updated_at)`, enforced on insert. A version loaded twice is stored once.
- **A stored cursor.** The highest `updated_at` loaded, kept beside the data. The next run asks only for what is newer: an incremental load.

> A load that changes nothing when it runs again is idempotent. Every retry and restart depends on it.

#### [day2#rerun-adds-nothing] Run the load three times: how many rows does each run add?

*The proof is in the counts*

| Run | Rows inserted | Requests |
| --- | --- | --- |
| First, API as of 15 October | 99 | 7 |
| The same run again | 0 | 1 |
| After 31 October | 28: 3 new prices, 25 corrections | 2 |

Raw keeps both versions of each corrected price: 102 prices, 127 versions.

#### [day2#rows-and-cursor-together] A load writes rows and a cursor. What if it crashes between the two?

*The failure in between*

- Cursor first: the rows are lost, silently.
- Rows first: the next run reads them again, and the key absorbs the repeat.

**BEGIN** → **Insert** new versions → **Update** the cursor → **COMMIT**

Both or neither: steps that succeed or fail together are a transaction.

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

#### [day2#declare-not-write] Say what you want stored, not how to store it

*The same load, with a library*

```python
# file: the supplier prices, with dlt
@dlt.resource(name="supplier_prices", primary_key="price_id",
              write_disposition="merge")
def supplier_prices(base_url,
                    updated_at=dlt.sources.incremental("updated_at", initial_value="")):
    params = {"updated_since": updated_at.last_value}
    … # the same paging loop as Lab 2.1
    yield page["data"]

pipeline.run(supplier_prices(api.url))
```

- You state the key and the cursor; the library does the steps. That style is declarative.
- To merge is to update the rows whose key exists and insert the rest.

#### [day2#dlt-state-and-loads] What does the library keep about each load?

*After the first load*

| Table it creates | Holds | In Lab 2.1 |
| --- | --- | --- |
| `supplier_prices` | the data, plus `_dlt_load_id` on each row | raw.supplier_prices |
| `_dlt_pipeline_state` | the cursor (`last_value`) | raw._load_state |
| `_dlt_loads` | one row per load, with its status | nothing |
| `_dlt_version` | each version of the schema: the columns and their types | nothing |

#### [day2#schema-evolution] In October the supplier starts sending one more field

*The source changes its shape*

- The field is `incoterm`: who pays for the freight.
- The column appears in the table, and in a new schema version. This is schema evolution.
- Older rows hold NULL: no value existed when they were sent.

| incoterm | prices |
| --- | --- |
| CIF | 10 |
| DAP | 9 |
| FOB | 15 |
| none sent | 68 |

#### [day2#evolve-or-freeze] What should a pipeline do with a new column?

*Four possible answers*

- **evolve.** Add the column. Nothing is lost. The default.
- **freeze.** Fail the load. Someone decides.
- **discard value.** Load the row, drop the field.
- **discard row.** Skip the whole record.

Evolve in raw; after raw, decide on purpose.

#### [day2#merge-proves-itself] The library says the merge worked. How would you prove it?

*Evidence for a merge*

- **102** prices stored
- **0** price ids stored twice
- **0** prices not at their latest version

The reference comes from the source file: the latest version of each price id. All 25 corrections are applied.

#### [day2#checkpoint-2] The column that appeared

*Checkpoint*

**Question:** The supplier API starts sending `incoterm`. The wholesaler's raw layer and its margin mart both read the feed. What should happen in each?

- A. Raw adds the column; the mart waits until a reviewed query needs it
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

#### [day2#log-based-cdc] Procurement edits a table all day. How do you keep a copy current?

*Copying a table that keeps changing*

Asking the table "what changed since?" misses deletions, and every change between two questions.

1. **Supplier table** procurement edits
2. **Database log** every change, in order
3. **Change events** create, update, delete
4. **Your copy** merged, with history

So read the log, not the table. Copying a table this way is change data capture (CDC).

#### [day2#change-event-envelope] Each event carries the row before and the row after

*One change event*

```json
// file: supplier_changes.jsonl
{"op": "u",
 "before": {"supplier_id": "S-07", "country": "AE", "currency": "AED", …},
 "after":  {"supplier_id": "S-07", "country": "SA", "currency": "SAR", …},
 "source": {"table": "suppliers", "lsn": 7006317, "ts_ms": 1788242880000},
 "ts_ms": 1788242880298}
```

- A create has no `before`; a delete has no `after`.
- `source.lsn` is the log position: the order in which the database saved the changes.
- The outer `ts_ms` is only when the event was sent.

#### [day2#order-by-log-position] Three events for supplier S-15, in the order they arrived

*Applying the events*

| Arrival | Change | Log position |
| --- | --- | --- |
| 11 | e-mail becomes accounts6@… | 7,005,180 |
| 12 | payment terms become 30 days | 7,004,499 |
| 13 | e-mail becomes accounts7@… | 7,005,956 |

- Event 12 is older than event 11. Applied by arrival, it would put the old e-mail back.
- Of 38 events, 3 came twice and 1 came late. Keep one per log position, in log order.

#### [day2#merge-latest-state] MERGE applies the latest change per supplier

*The copy, in one statement*

```sql
-- file: DuckDB
MERGE INTO suppliers AS t USING latest AS s
  ON t.supplier_id = s.sid
WHEN MATCHED AND s.op = 'd' THEN DELETE
WHEN MATCHED THEN UPDATE SET name_en = s.name_en, country = s.country, …
WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (…) VALUES (…)
```

- 18 suppliers, one deleted, two created: 19 rows.
- Compare the copy with the source, both ways: no difference. That check is reconciliation.

#### [day2#scd-type-2] An August order of supplier S-07: which country does the copy give?

*The copy and an older order*

| supplier | country | valid_from | valid_to |
| --- | --- | --- | --- |
| S-07 | AE | 1 Aug | 1 Sep |
| S-07 | SA | 1 Sep | (current) |
| S-12 | TR | 1 Aug | 10 Oct (deleted) |

- The copy says SA, which is wrong for August. `valid_from` is included, `valid_to` is not: every moment belongs to one version.
- A dimension is a table you group and filter by, such as suppliers.
- Kept like this, it is a type 2 slowly changing dimension: a change adds a row and never overwrites one.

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
- [ ] Reconcile with the source table (4 min)
- [ ] Type 2 history with valid ranges (9 min)
- [ ] ✱ Stretch: As-of join: margin by supplier country at order time

### Session 4: Silent upstream changes

#### [day2#s4] Silent upstream changes

*Session 4*

- Tell a loud schema break from a silent change of meaning
- Profile a batch against bands built from accepted batches
- Write contract clauses for meaning and hold a batch that breaks them

Course map: Day 2 of 4, session 4 of 4

#### [day2#batch-passed-margin-jumped] A new batch arrives, and every test passes

*The first week of November*

No empty values, only accepted values, unique keys, every product exists, positive amounts: all pass.

| 1 to 7 November | Revenue (SAR) | Margin |
| --- | --- | --- |
| As loaded | 6,092,150 | 49.6% |
| After the order app's team corrected it | 5,237,566 | 22.4% |

The order app shipped a new release on 1 November, and nobody told the data team. The week's margin more than doubled.

#### [day2#loud-and-silent-changes] Two ways a change upstream can hurt you

*Upstream: in the system that sends the data*

A loud change breaks the load. A silent change keeps the shape and breaks the meaning.

|  | Loud change | Silent change |
| --- | --- | --- |
| Example | a required column disappears; a type no longer parses | a renamed column arrives empty; a number changes meaning |
| What fails | the load, or a schema test | nothing: every value is present and valid |
| Who notices | the pipeline, at night | a reader of the report, weeks later |
| What catches it | tests on the columns (Day 3) | the profile of each batch against accepted ones |

#### [day2#rename-arrives-empty] The file renames a column. Follow it into revenue

*Silent change 1*

```sql
-- file: the loader and staging, as they ran
-- loader: reads the declared columns by name
CAST(NULL AS INTEGER) AS discount_pct      -- the file now says discount_percent
-- staging, written months ago for a different reason:
qty * unit_price_sar * (1 - coalesce(discount_pct, 0) / 100) AS revenue
```

- The column arrives empty: lines with no discount value went from 0% to 100% in one batch.
- Staging turns empty into zero, so every discount disappeared: 68,961 riyals of extra revenue in one week.

#### [day2#default-fill] The new app saves a blank unit as a piece. Why does the margin rise?

*Silent change 2*

- The old app refused a line without a unit. The new one fills in `piece`: a default fill.
- One carton line in four is now booked as pieces, at the carton's price.
- Cost is counted per piece, so cost fell and the margin rose by about a million riyals.

| Week | Lines in pieces |
| --- | --- |
| 4 to 25 October (four weeks) | 14.1% to 16.1% |
| 1 to 7 November | 37.2% |

#### [day2#changed-meaning-vat] The price column is still a positive number in riyals. What changed?

*Silent change 3*

**1.00 → 1.15** median of price sent ÷ list price

- From 1 November `unit_price_sar` includes 15% value added tax (VAT), which the wholesaler collects for the state and does not keep.
- Revenue rose by 785,623 riyals that were never the wholesaler's.

#### [day2#batch-profile] Profile each batch with numbers that move when the meaning moves

*A few numbers per batch*

| Metric | Four accepted weeks | November | Catches |
| --- | --- | --- | --- |
| Lines with no discount | 0.000 | 1.000 | the rename |
| Share of lines in pieces | 0.141 to 0.161 | 0.372 | the default fill |
| Price ÷ list price, median | 1.00 | 1.15 | the tax |
| Same ratio, piece lines, 95th percentile (95 lines in 100 are at or under it) | 1.0 | 27.6 | the default fill |

Plus one check on the file itself: a column nobody announced, `discount_percent`.

#### [day2#bands-from-history] How far may a number move before we stop the batch?

*When to stop a batch*

- A band runs from the lowest to the highest accepted week, widened by an allowance you write down.
- Too narrow, and a normal week alerts. Too wide, and a real change passes.

| Metric | Allowed |
| --- | --- |
| Lines with no discount | up to 0.02 |
| Share of lines in pieces | 0.091 to 0.211 |
| Price ÷ list price, median | 0.97 to 1.03 |

The corrected file falls inside every band.

#### [day2#meaning-in-the-contract] Write the meaning down, so the team that sends the data sees it too

*Tell the sending team what you rely on*

| Clause | Meaning, in the sending team's words |
| --- | --- |
| `no_undeclared_column` | A new or renamed column is announced before it is sent. |
| `discount_present` | discount_pct is sent on every line, 0 for no discount; empty is not 0. |
| `unit_as_entered` | A blank unit is rejected, never filled with a default. |
| `prices_before_vat` | unit_price_sar is the price before tax, as on the price list. |

Clauses like these belong in a data contract: a written agreement between a feed's producer, the team that sends it, and its consumers.

#### [day2#hold-and-ask] The batch is outside its bands. What happens to it?

*What the pipeline does*

1. **Land** the file in raw, unchanged
2. **Profile** compare with the bands
3. **Hold** set aside with the failed clauses: quarantine
4. **Release** the producer's corrected file passes; load it

Meanwhile finance keeps last week's mart. Four clauses failed on 7 November; the corrected file passed all four and loaded the next morning.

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
- **The log decides the order.** Apply change events by log position; keep history as versions with ranges.
- **Valid is not the same as right.** Profile each batch against accepted ones; hold what changed its meaning and ask the producer.

#### [day2#tomorrow-model-test] Tomorrow the loaded data becomes the tables finance reads, tested and scheduled

*Day 3 · Model and test*

- Grain first: one sentence that says what a row is
- Each table built by a SQL file in git, rebuilt only where it changed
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
- C. The copy taken on 1 August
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

*Before any column*

- **The wholesaler's grain.** One row per line of a confirmed order.

- The numbers that add up at that grain (pieces, revenue, cost, freight) go into a fact table.
- What you group and filter by (customer, product, supplier) goes into the dimensions.
- A number at another grain, such as freight per shipment, must be brought to this one or get its own table.

#### [day3#margin-star] Where does each column go?

*The whole design on one page*

- **fct_order_line.** order_id, line_no, order_date, customer_id, product_id, supplier_key; qty_pieces, revenue, cost, freight

- **dim_customer.** type, city
- **dim_product.** category, units per carton
- **dim_supplier.** type 2: one row per version, with its dates
- **date.** order_date, and its month

One fact table in the middle, dimensions around it: a star schema.

#### [day3#type-2-join-as-of] Which version of the supplier does an order line point to?

*A supplier with two versions*

```sql
-- file: building fct_order_line
LEFT JOIN mart.dim_supplier s
  ON s.supplier_id = lines.supplier_id
 AND lines.created_at >= s.valid_from
 AND lines.created_at <  s.valid_to
```

- The version that was valid when the order was created.
- It is Day 1's as-of question: which value held at this row's moment?
- The fact table keeps `supplier_key`, so a later change of country never rewrites past margin.

#### [day3#unknown-member] 13 orders have lost their customer. Where does their revenue go?

*The erased customer*

- C-1187 asked to be erased: the customer row is gone, the orders remain.
- An inner join drops their 139,619 riyals from some reports and not others.
- Add one row, `'Unknown'`, to the dimension and point those orders to it. That row is an unknown member.
- Every report now shows the same total, with the unknown visible.

#### [day3#freight-fan-out] Join freight, billed per shipment, to the order lines. What is the total?

*Adding freight*

- **772,575** riyals of freight billed
- **3,036,762** after joining it to order lines

A fan-out: each shipment's freight is counted on every one of its lines, 3.9 times on average.

Fix: share the freight among the lines by a stated rule (here, by revenue), or keep a shipment table at its own grain.

#### [day3#five-answers-match] Question 5: does freight change the picture by city?

*Checked against finance's key*

| City | Margin | Freight | After freight |
| --- | --- | --- | --- |
| City C2 | 5,795,845 | 220,754 | 5,575,091 |
| City C1 | 5,547,067 | 338,597 | 5,208,470 |
| City C3 | 3,830,144 | 211,589 | 3,618,555 |

The order holds, but C2's lead over C1 grows from 248,778 to 366,621 riyals.

All five answers match finance's key; the largest difference is 0.10 riyal, from rounding.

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

#### [day3#models-as-files] One SQL file per table, kept in git

*Transformations as code*

```sql
-- file: models/stg_order_lines.sql
MODEL (name stg.order_lines, kind FULL, grain (order_id, line_no));

-- the nightly extract re-sent one day's lines
SELECT CAST(order_id AS BIGINT) AS order_id, CAST(line_no AS INTEGER) AS line_no, …
FROM raw.order_lines
QUALIFY row_number() OVER (PARTITION BY order_id, line_no) = 1
```

- One SELECT in a file, and the table a tool builds from it, is a SQL model. Here "model" means this, not machine learning.
- The tool reads which table needs which from the SQL itself.
- Eleven models in all. In git, a review is a diff and a rollback is a revert.

#### [day3#dev-and-prod] The checked version goes live. How much is rebuilt?

*Try it first, then let finance see it*

An environment is a separate place to build in: **dev** to try a change, **prod** for what finance reads.

**plan dev** 11 models built → **check** margin equals the key → **plan prod** 0 models built

Prod now points at the tables dev had built: what was checked is exactly what goes live.

#### [day3#state-aware-rebuild] You change one of the eleven models. How many are rebuilt?

*After the first build*

| Change | Rebuilt | Skipped |
| --- | --- | --- |
| New column in stg_products | 1 | 10 |
| Filter rows in stg_orders | 3: stg.orders, fct_order_line, margin_monthly | 8 |

- Models that read the changed one, directly or not, are downstream of it. A change that alters their rows is a breaking change.
- A state-aware tool remembers what it built, so it rebuilds only what a change reaches.

#### [day3#full-or-incremental] Rebuild a table in full, or only the part that is new

*When a table gets large*

| Kind | Each run | Use when |
| --- | --- | --- |
| `FULL` | rebuilds every row | the table is small, as all of the wholesaler's are |
| `INCREMENTAL_BY_TIME_RANGE` | rebuilds the days it is given | the table grows by date and old days do not change |
| `INCREMENTAL_BY_UNIQUE_KEY` | merges changed rows by key | rows change after they arrive |

The last two are incremental models: each run reads only its own range, such as `WHERE order_date BETWEEN @start_ds AND @end_ds`.

#### [day3#verify-agent-sql] An assistant wrote "margin by product". It runs, and the grain is right. Accept it?

*Checking SQL you did not write*

- **116,950,038** revenue in the assistant's table
- **65,500,535** revenue of the tested mart

Wrong by 51 million. Prices joined without dates, cancelled orders kept, the discount missing.

The grain test passes; the reconciliation fails. Run both before you accept a generated model.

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
- **Relationships.** every product in the prices exists in the product table

A test is a query that returns the rows that break a rule: zero rows passes.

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
            query: >-
              SELECT count(*) FROM {object}
              WHERE num({property}) <= 0
            mustBe: 0
```

- The shape: `cost` is sent on every record.
- The quality rule: no cost is zero or below.
- The file follows the Open Data Contract Standard (ODCS), so any tool can read it.
- It also names an owner: who to call when it breaks.

#### [day3#contract-to-sql] Each rule becomes one query that returns one number

*From agreement to checks*

| Rule | The query |
| --- | --- |
| `nullValues` | `SELECT count(*) FROM t WHERE price_id IS NULL` |
| `duplicateValues` | `SELECT count(*) - count(DISTINCT (price_id, updated_at)) FROM t` |
| `invalidValues` | `… WHERE currency NOT IN ('SAR', 'USD', 'AED')` |
| `required` | the column exists in the batch |

Seven quality rules and eight required columns: fifteen checks, all passing on the October feed.

#### [day3#gate-holds] In November cost arrives renamed to unit_cost

*The contract at work*

- Two checks fail: `cost_present`, and the cost rule, which cannot run
- The refresh stops. A check that can stop it is a quality gate
- Hidden behind the rename: a negative cost, -135.30 on PR-00043
- The fixed batch passes and the refresh runs

- **What the margin reads.** 102 prices before, the same 102 after the broken batch. October's prices stay until the fix.

#### [day3#meaning-rules-in-contract] Day 2's meaning clauses belong in the same kind of file

*Shape and meaning in one file*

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

- The description is the sentence the producer agreed to; the threshold is the band from history.
- A schema rule fails on a broken feed. A profile rule fails on a feed that changed its meaning.

#### [day3#expand-migrate-contract] The producer must rename freight_sar. How, without breaking a reader?

*A rename that breaks no one*

1. **1.0.0** freight_sar only
2. **1.1.0 expand** add freight_cost; fill both; a rule says they agree
3. **Migrate** consumers move one at a time
4. **2.0.0 contract** drop freight_sar

Both columns live until the last consumer moves: a parallel change.

Adding breaks nobody: a minor version. Removing breaks whoever still reads it: a major version, and it waits.

#### [day3#cutover-register] Can 2.0.0 drop freight_sar today?

*The last step of the rename*

- **14 days of 1.1.0.** 729 rows with both fields; 0 where they disagree.

| Consumer of the shipment extract | Reads today |
| --- | --- |
| fct_order_line (freight) | `freight_cost` |
| Carrier cost review | `freight_cost` |
| Monthly freight file for finance | `freight_sar` |

> **Not yet.** The values agree, but one consumer still reads `freight_sar`. Move it, watch one full cycle of its own run, then ship 2.0.0.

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

*From scripts to a nightly run*

1. **supplier_prices** loads from the API
2. **november_batch** runs the contract check
3. **current_prices**
4. **fct_order_line**
5. **margin_monthly** by month

- A table declared with what it depends on is an asset.
- The tool that runs assets in order, on a schedule, is an orchestrator.

#### [day3#retry-or-block] Two failures in one night: try again, or stop?

*When a step fails*

- **The API answers "busy" (503) twice.** **Retry.** `RetryPolicy(max_retries=3, delay=0.2)`: two failures, two retries, 127 versions loaded.
- **The contract check fails.** **Block.** `blocking=True`: current_prices and fct_order_line are "Not executing".

A second try can fix a timeout. It cannot fix a renamed column.

#### [day3#partitions-backfill] October was blocked and is now fixed. What must run again?

*After the fix*

The margin is partitioned by month: one part, one run.

| Month | Margin | Built by |
| --- | --- | --- |
| 2026-08 | 5,413,128 | its own first run |
| 2026-09 | 4,807,938 | its own first run |
| 2026-10 | 4,985,708 | the new run |

Only October. Running a past period again after a fix or a change is a backfill.

#### [day3#lineage-events] Which run, from which inputs, produced this number?

*The auditor's question*

```json
// file: one OpenLineage-style event
{"eventType": "COMPLETE",
 "run": {"runId": "6e655101-…"},
 "job": {"namespace": "wholesale", "name": "fct_order_line"},
 "inputs": [{"namespace": "wholesale", "name": "current_prices"}],
 "outputs": [{"namespace": "wholesale", "name": "fct_order_line"}]}
```

- Every run writes down what it read and what it wrote.
- Follow these records backwards from the report and you have the number's lineage.

#### [day3#alert-owner-can-act] What must an alert say, so that its reader can act?

*After the block*

| Field | The November supplier batch |
| --- | --- |
| Contract and rule | supplier-prices, cost_present |
| Batch | batch_2026-11-01, 37 rows, kept in raw |
| Not refreshed | current_prices and fct_order_line |
| In place | October's prices, from the last run that passed |
| Who acts | the supplier feed's owner, named in the contract |

#### [day3#checkpoint-4] Retry or block?

*Checkpoint*

**Question:** Four failures in last week's runs. Which one should a retry policy handle?

- A. The supplier API timed out after 30 seconds
- B. The contract found a negative cost
- C. A SQL model divides by a column that was renamed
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

- **Grain, then the star.** One sentence, tested; numbers at that grain; unknown members; history by version.
- **Models with state.** Files in git, environments, rebuilds that reach only what changed.
- **Fail safely.** A contract with an owner, a blocking check, retries for the transport, backfills by month.

#### [day3#tomorrow-scale] Tomorrow the mart leaves DuckDB's own file and opens to other engines

*Day 4 · Scale and production*

- One table that two engines read, as it is today and as it was last week
- When several machines pay, measured on a laptop
- Shipment events that arrive late
- The reorder model's features, computed one way for training and serving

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

*What files alone cannot do*

| A table needs | Files alone | What a layer on top adds |
| --- | --- | --- |
| Writes that appear whole | a reader can see half a write | each write makes a new snapshot: the table as of that write |
| History | overwritten | query an earlier snapshot: time travel |
| A schema that changes | old files disagree with new | columns tracked by id, not by name |
| Partitions | folder names, filtered by hand | the table knows its own partitions |

That layer is an open table format: shared rules for the files that describe the data files.

#### [day4#iceberg-metadata-layers] How does a reader find the right data files?

*Inside an Iceberg table*

1. **Catalogue** points to the current metadata file
2. **metadata.json** schema, partitions, snapshots
3. **Manifests** lists of data files, with column statistics
4. **Parquet** one file per month here

A write prepares new files, then moves the catalogue's pointer in one step. Until then readers see the old snapshot.

#### [day4#hidden-partitioning] The table is partitioned by month. What must a query filter on?

*Partitions the table keeps*

```python
# file: PyIceberg
table = catalog.create_table("mart.margin_lines", schema=lines.schema)
with table.update_spec() as spec:
    spec.add_field("order_date", MonthTransform(), "order_month")
table.append(august_and_september)          # 11,590 lines, 2 files
```

- The table knows that the month comes from `order_date`, so a filter on the date skips the other months. This is hidden partitioning.
- It fixes Day 1's checkpoint, where a filter on the date read every folder.

#### [day4#schema-evolution-ids] October adds a freight column. What happens to August's files?

*A table that changes shape*

- Nothing is rewritten: every data file of the first snapshot is still there, unchanged.
- The new column gets the next id, 14. August's files have no column 14, so they read it as null.
- A rename changes the name, not the id: old files keep reading correctly.

- **Two snapshots.** The first: August and September. The current: three months, with freight.

#### [day4#two-engines-same-answer] Two engines, two snapshots: do the answers match?

*The test of an open table*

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

Same files, nothing exported, the same answer at both moments.

#### [day4#deletes-compaction-expiry] You delete a row from the table. Is it gone from the files?

*Deletes and maintenance*

| Operation | What it writes | What it leaves behind |
| --- | --- | --- |
| Delete a row | a new data file without it, or a deletion vector: a list of rows to skip | the old file, still read by earlier snapshots |
| Append many small batches | many small files | slow scans, as on Day 1 |
| Merge small files: compaction | fewer, larger files, deletes applied | the replaced files, until they expire |
| Expire old snapshots | a shorter history | nothing: unneeded files are deleted |

Until the last step runs, "deleted" means "hidden from the current snapshot".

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

#### [day4#partitions-shuffles-stages] How do several machines share one query?

*More than one machine*

A cluster is several machines that work as one. Each runs workers; each worker takes a share of the rows.

- **Partitions.** The data split into pieces that workers process at the same time.
- **Shuffle.** Rows move between workers so that equal keys meet, for joins and group-bys. The expensive step.
- **Stage.** The work between two moves. It ends where rows must travel.

#### [day4#broadcast-join] Every order line needs its price. Must the lines travel?

*A big table and a small one*

```
# file: Dask's optimised plan
Sum(TreeReduce)
  Sum(GroupByChunk)
    Filter: valid_from <= order_date <= valid_to
      BlockwiseMerge: on product_id
        FromPandas  npartitions=8   (the lines)
        FromPandas  npartitions=1   (102 prices)
```

- No: the 102 prices are copied to every worker. This is a broadcast join.
- Each partition of lines meets the whole price list where it is; only the sums travel.

#### [day4#one-node-wins] One machine or a local cluster: which is faster, and from what size?

*The same query, measured*

| Lines | DuckDB, one node | Dask, local cluster |
| --- | --- | --- |
| 176,650 | 0.13 s | 5.8 s |
| 1,059,900 | 0.16 s, 9 MB | 26.7 s, 243 MB |
| 4,239,600 | 0.51 s | 95.8 s |

Same answer from both, to the riyal. At a million lines, one node is 160 times faster; the cluster never caught up on this laptop.

#### [day4#when-a-cluster] When is a cluster worth it?

*The decision*

- The data, with the query's working space, no longer fits one machine's memory and disk.
- A deadline that one machine cannot meet, shown by a measurement.
- Many independent jobs at once, where the cluster is shared.

> **Until then, one node.** The wholesaler's three months of lines are a few megabytes. Ten years would be under a gigabyte.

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

#### [day4#log-offsets-groups] Shipment events never stop. How does a reader keep its place?

*Streaming: events handled as they arrive*

- Producers add each event to the end of a log; its number there is its offset.
- A reader saves the offset it will read next. After a restart it goes on from there.
- Operations and finance read the same log, each with its own place: two consumer groups.

In the lab: 2,312 shipment events, read in batches of 100, the place saved after each batch.

#### [day4#at-least-once] The reader crashes at offset 1,049; its saved place is 1,000. What is counted twice?

*After a crash*

- **747** deliveries, counting events
- **709** deliveries, by shipment id

- The batch is read again, and the carriers also sent 55 events twice. No event is lost, some come more than once: at-least-once delivery.
- Count by key, not by event, and the repeats change nothing.

#### [day4#event-time-watermark] When can we publish the count for 21 October?

*Late events*

1. **Event time** put each event on the day it happened, not the day it arrived
2. **Wait** newest event time seen, minus the lateness we allow: the watermark
3. **Close** the watermark passes 21 October: publish that day
4. **Too late** an event for that day arrives after: dropped and logged

#### [day4#watermark-tradeoff] How long should we wait for late events?

*Speed against completeness*

| Item | Value |
| --- | --- |
| 1 hour | 22 dropped |
| 1 day | 9 dropped |
| 3 days | 0 dropped |

A longer wait drops less and answers later. The daily batch recount, 709 deliveries, finds what the stream dropped.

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

#### [day4#model-sees-two-numbers] One order in five is followed by a quiet week. The pilot flags almost nobody. Why?

*Back to the reorder model*

- Lab 1.3 built the training features in the warehouse: orders in the last 30 days, their revenue, days since the previous order.
- The sales app scores each order the moment it is saved. Its team wrote the same three features in the app's own code.
- One name, two pieces of code, two values: the model learnt from one number and is scored on another. This is train-serve skew.

#### [day4#batch-path-request-path] One feature, computed in two places

*Where features are computed*

|  | Batch path, for training | Request path, for serving |
| --- | --- | --- |
| When | once, over every past moment | for one customer, now, in milliseconds |
| Reads | the warehouse, loaded nightly | the order database, or values computed earlier |
| Written by | the data team, in SQL | often the app team, in the app's language |
| Fails how | a value from the future | another definition, or an old value |

#### [day4#parity-replayed-requests] Replay 300 past requests through both paths

*Do the two paths agree?*

Same customer, same moment, each path; equal when they differ by at most 0.05. This is a parity test.

| Item | Value |
| --- | --- |
| orders_30d | 100% differ |
| revenue_30d | 100% differ |
| days_since_prev | 4.7% differ |

Every row wrong: look in the definition. A few rows wrong: look in the data.

#### [day4#three-causes-counted] Three causes, and each one is counted, not guessed

*Why they disagree*

| The app's code | The batch definition | Effect |
| --- | --- | --- |
| `created_at <= at` | strictly before t | the scored order counts itself: +1 on every row |
| any status | confirmed orders only | +1 per cancelled order; on 14 rows the "previous order" is a cancelled one |
| `qty * unit_price_sar` | after the discount | revenue too high by the discount, 1.29% on average |

The proof for `orders_30d`: app minus batch equals 1 plus the cancelled orders in the window, on all 300 rows.

#### [day4#one-definition-two-callers] Write the feature once, and let both paths call it

*The fix*

```python
# file: the feature definition, in one place
def features_sql(requests: str) -> str:
    return f"""... FROM {requests} q LEFT JOIN past p
               ON p.customer_id = q.customer_id AND p.created_at < q.t ..."""

backfill = con.sql(features_sql("training"))
one = serve("C-1044", 51877, now)
```

- Training: the same 4,682 rows come out again.
- Serving: 50 single requests against those rows, 0 mismatches.

#### [day4#backfill-new-feature] Sales asks for cancelled_30d. Which value do the 4,682 old rows get?

*A new feature for an old model*

- The value at each row's own moment: only orders created before its `t`. Never today's value.
- Test the backfill: no source timestamp at or after `t`, one value per training row.
- If the source overwrites its history, you cannot backfill: start logging the feature now and train on it later.

#### [day4#online-freshness] Compute the features before the request: fast, but how fresh?

*Serving in a millisecond*

1. **Nightly batch** computes every customer's features
2. **Online store** one row per customer, built for fast reads by key
3. **Request** reads the row in a millisecond

- At 14:00 the row still holds last night's values: today's orders are missing.
- Train with the same cut-off, or refresh the row from Session 3's event stream.

#### [day4#feature-store-pattern] Four parts you have met, in one package

*The same parts as a product*

- **Definitions.** Each feature written once, with its source and how fresh it must be.
- **Offline store.** History for training sets, joined as of each row's moment.
- **Online store.** The latest value per customer, for requests.
- **Materialisation.** The job that copies fresh values from offline to online.

Together they are a feature store. Your tests still apply: parity, nothing from the future, freshness.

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

- **Open tables.** Snapshots, column ids, hidden partitions: two engines, one answer, any point in time.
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

#### [day5#what-next] Take one contract gate back to work

*What next*

- **Follow-up task.** Within four weeks, put one contract gate in front of a feed at work and report what it caught.
- **Keep the repository.** It shows a pipeline you built, tested and can explain, to anyone who asks what you can do.

#### [day5#thanks] Thank you

*SDAIA Academy*

Modern Data Engineering
