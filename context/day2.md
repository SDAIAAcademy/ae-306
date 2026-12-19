---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.4.0"
deck: "day2"
day: 2
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/ae-306/slides/day2.html"
---

# Modern Data Engineering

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
