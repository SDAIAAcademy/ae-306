---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.5.0"
deck: "day4"
day: 4
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/ae-306/slides/day4.html"
---

# Modern Data Engineering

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
