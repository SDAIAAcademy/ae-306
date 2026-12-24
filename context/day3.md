---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.5.1"
deck: "day3"
day: 3
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/ae-306/slides/day3.html"
---

# Modern Data Engineering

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
