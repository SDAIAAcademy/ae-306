---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.3.1"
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
