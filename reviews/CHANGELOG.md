# Changes

## 2027.5.1 (2026-12-24)

No outcome, slide id, lab, data or question changed.

- Capstone notes: the deadline of the follow-up task is the one on the slide. The notes no longer ask you to confirm it.

## 2027.5.0 (2026-12-20)

The public text promises only what the course has. No lab, data, checkpoint or answer key changed.

- Removed: the supervised entry and exit checks, which had no paper in the course. Their 20% is shared between the other two parts: the capstone repository is now 75% of the result and the live defence 25%. Passing still needs 70% overall and at least 60% on the capstone rubric.
- Changed: the AI policy names Lab 1.2 only as AI-off (README, `ai-off-lab`).
- Changed: "guided pre-work" had no material behind it. The README now has a short section "Before Day 1" with the topics to revise, the setup check notebook and the practice questions as a self-check, and the format line says so.

## 2027.4.1 (2026-12-20)

Corrections after every lab solution was run again and each figure compared with the slides, the notes and the answer key. No key, data or check changed.

- Fixed: figures on the slides. `too-many-small-files`: most files are under 4 kilobytes, not under one. `boundary-off-by-one`: with `<=` the gap is 0 on every row, and 4,646 of 4,682 rows change; the other 36 have an earlier order 1 to 7 minutes before. `contract-to-sql`: eight required columns and fifteen checks, not nine and sixteen.
- Fixed: notes. `paging-and-backoff`: six requests, and why the lab prints 7. `freight-fan-out`: category freight moves by up to 29% (paper and packaging). `sort-inside-partitions`: Iceberg writers should follow the table's sort order but are not required to.
- Fixed: the capstone brief listed two faults that the old report does not have. It counts cancelled orders and re-sent lines, and it has no freight.
- Fixed: the answer key, Lab 1.2 (the margin matches within 0.18 SAR) and Lab 2.1 (six requests).
- Fixed: Lab 3.4 step 3 now prints the two steps that did not run, where it printed "(none)". Lab 1.4 step 4 shows 6 minutes, as in its task list. A comment in `wholesale_data.py` says that one supplier change is out of order, not two.
- Reworded: de-lo4-owner, de-lo3-grain and de-lo2-delete, so that only the key is right; the explanation of de-lo6-fresh-fraud-feature; the cost in de-lo4-block, now the one in the lab's batch.

## 2027.4.0 (2026-12-19)

Pacing revision: the course now stands on its own, names each term only after the problem it solves, and reveals its points step by step.

- Added: two slides on Day 1, `course-map` (the week on one page) and `course-assumes` (what the course expects you to know). Every other slide keeps its id, its outcome and its place.
- Changed: each term is defined once, on the slide where it is first needed (70 terms, listed in `course.json` under `terms`). Earlier slides, checkpoints, practice items and labs no longer use a term before its definition.
- Changed: content slides reveal their points in steps, five at most, and the notes say what each press shows and what to ask first. Headings that gave the answer away are now questions.
- Changed: no slide or note sends the trainer to another course to explain something; other courses are named only as places to go deeper.
- Changed: lab and step numbers moved from the slides to the notes.
- Changed: the Day 5 slide `what-next` states the follow-up task in the course's own words.
- Changed: wording in two practice items (de-lo1-incremental, de-lo4-block), a gloss in de-lo1-copy-for-finance, and the text of Labs 1.2, 1.4, 2.2 and 2.3. The item de-lo1-incremental moves to Day 2 Session 1, where its idea is taught. No key, code, data or figure changed.

## 2027.3.1 (2026-12-15)

Independent review of the track alignment.

- Fixed: twelve older practice items (de-lo1-prune, de-lo2-rerun, de-lo2-scd, de-lo2-lsn, de-lo3-freight, de-lo3-asof, de-lo4-block, de-lo4-retry, de-lo4-backfill, de-lo5-hidden, de-lo5-snapshot, de-lo5-engines) no longer give the key away as the longest option; six of their stems now carry figures, most from the labs. Keys, key positions and outcomes are unchanged.
- Fixed: stale references after the alignment: the Day 2 kicker of `tomorrow-ingest` ("Ingest and guard"), Polars on Day 2 (it is used only by the setup check), "Day 4 explains the levels" in the notes of `data-contract-odcs` (the levels are FN-106's, applied in AE-207), and "governance" in the Day 3 recap.
- Tightened: `sort-inside-partitions` says the month partition serves 99% of runs only when a date filter also names the month, as checkpoint 4 shows.
- Added: the notes of `past-only-history` and `parity-replayed-requests` say what AE-201 already taught, so Day 1 Session 3 and Day 4 Session 4 read as its next step.
- Fixed: `labs/README.md` now says `cd ae-306/labs` after cloning, and the capstone template links to this repository.
- Changed: the capstone pipeline (reference and starter) exits with status 1 when the contract blocks the batch, a test fails, a step is not built or no test ran, with the reasons on stderr, so that a scheduler or a CI gate fails loudly; status 0 only for a complete, passing run. The capstone README, the template README, the answer key, `course.json` and the Day 5 slide `rerun` say so, and the Day 5 notes give the reference's current figures (14 tests, 15 with the backfill, under two minutes).

## 2027.3.0 (2026-12-14)

Track alignment: three sessions that repeated FN-104 and FN-106 are replaced by topics the AE path did not teach, Day 1 Session 4 is re-aimed, and the practice bank gains exam-style items.

- Replaced: day 1, session 3 "Window functions" (taught in FN-104) by "Point-in-time joins": closed label windows, the leak in today's customer row, as-of joins, history from the past only, arrival time against event time, and tests on a training set. New Lab 1.3 `D1_3_point_in_time.ipynb` with its solution.
- Re-aimed: day 1, session 4 "Columnar files and partitioning" as "Partition design for the queries that run": the choice of file format is recalled from FN-104 in one slide; the session starts from a week of the query log, chooses the partition column by its share of runs, and sorts inside partitions. Lab 1.4 now starts from the query log; the CSV comparison is gone.
- Replaced: day 2, session 4 "Cleaning with dataframes" (taught in FN-104) by "Silent upstream changes": a renamed column that arrives empty, a default fill and a change of meaning (prices with VAT) that pass every schema test; batch profiles, bands from accepted batches, contract clauses for meaning and a quarantine. New Lab 2.4 `D2_4_silent_changes.ipynb`. Day 2 is now "Ingest and guard".
- Replaced: day 4, session 4 "Governance with PDPL and NDMO" (owned by FN-106 and AE-207) by "Feature pipelines for training and serving": train-serve skew found by replaying requests, three causes counted, one feature definition for the backfill and the request, backfilling a new feature, freshness of precomputed values and the feature store pattern. New Lab 4.4 `D4_4_feature_parity.ipynb`.
- Added: `labs/wholesale_more.py` (seed 3061), which writes the customer accounts and credit limit history, the two November weekly order extracts and the query log; planted problems 13 to 15 in the answer key. `wholesale.py` gains `crm`, `TRAINING_SQL`, `training_set`, `FEATURES_SQL` and `features`.
- Added: day 3 slides `type-2-join-as-of`, `full-or-incremental`, `meaning-rules-in-contract` and `alert-owner-can-act`, which tie the type 2 join and the contract to Days 1 and 2.
- Changed: LO6 is now "point-in-time training sets and a feature pipeline with one definition"; LO1, LO4 and LO5 name the as-of join, profile checks and the query log. AE-201 is added to the prerequisites, for the train-serve skew it introduces.
- Changed: the capstone's sixth requirement is the reorder model's point-in-time features with a parity test (`features` step, 4 tests) in place of governance; the rubric line is "Table format and features".
- Removed: Labs `D1_3_windows`, `D2_4_cleaning` and `D4_4_governance`, `data/reference/classification.json`, and five practice items on windows and governance.
- Added: 20 exam-style practice items, one or more per session, with figures and worked explanations.
- Added: the sources "DuckDB: AS OF joins", "Feast: point-in-time joins" and "SQLMesh: model kinds".
- Changed: the case is described, not named: a private importer and wholesaler of food and household goods (the wholesaler). Its suppliers, customers and carriers carry coded labels ("Foods Supplier S-01", "Grocery G-01", "Carrier K1") and its three cities are City C1 to City C3. The helpers are `labs/wholesale.py`, `wholesale_data.py` and `wholesale_more.py`, the order database is `data/raw/orders.sqlite` and the contract id is `supplier-prices`. The data was regenerated with the same seeds: every number in the data, the labs and the slides is unchanged.

## 2027.2.0 (2026-11-24)

- Added: `expand-migrate-contract` and `cutover-register` (day 3, session 3), a rename made without breaking any consumer: expand with both fields, migrate consumers one at a time, contract only after the last one has moved, read from a register of consumers and a parallel check on the shipment extract.
- Added: a second stretch in Lab 3.3, the supplier feed's rename done with both fields until cutover, with its reference solution and checks.
- Added: a practice question on moving consumers through a column rename (`de-lo4-parallel-change`).
- Added: `labs/_tools/freight_cutover.py`, which computes the numbers of `cutover-register`.
- Added: the source "Parallel Change" (Danilo Sato).
- Tightened: `four-test-kinds` and the notes of `contract-to-sql` (day 3).
