---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.4.1"
deck: "day1"
day: 1
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/ae-306/slides/day1.html"
---

# Modern Data Engineering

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
