---
course: "Modern Data Engineering"
code: "AE-306"
version: "2027.3.1"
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
