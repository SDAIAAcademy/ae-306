# Capstone · The wholesaler's margin mart

The capstone is individual. You build **the margin mart of a private importer and wholesaler of food and household
goods (the case organisation), from the raw extracts to an Apache Iceberg table**, either on the starter in this
folder or on your own code. You publish it in a **public repository**. The assessor re-runs it from a clean checkout.
Then you defend it in an **eight-minute defence**: one modelling decision of your choice, and one transformation the
assessor selects.

## The brief

Finance cannot agree with sales on the gross margin. The old report counts cancelled orders and re-sent lines, joins
freight at the wrong grain and prices every line at today's supplier cost. The wholesaler wants one mart that answers
the finance team's five questions (`data/reference/finance_answers.json`) and that a broken supplier feed cannot
corrupt. Sales wants the same pipeline to feed its reorder model without leaking the future into training.

Your mart must:

1. **Ingest** the supplier price API incrementally (a key per version and a stored cursor: a re-run adds nothing) and
   apply the supplier change feed in log order, keeping supplier history as a type 2 table with no overlapping ranges.
2. **Model** a star schema at order-line grain: the fact, the customer, product and supplier dimensions, and a monthly
   margin table. Each line is costed at the supplier price valid on its order date, and freight is allocated once.
3. **Test** the grain, the keys, the relationships and the reconciliation with finance's answers, and gate every
   supplier batch with the data contract (`contracts/supplier_prices.odcs.yaml`, or your own version of it).
4. **Orchestrate** the steps so that a batch that breaks the contract blocks the refresh and leaves yesterday's mart
   in place, with retries on the API and a backfill of the affected month after the fix. A blocked or failing run
   must fail loudly: it exits with a non-zero status, so that a scheduler or a CI job marks it as failed.
5. **Store** the mart as an Iceberg table partitioned by month, read it from a second engine, and query an earlier
   snapshot.
6. **Feed the reorder model**: a training set with one row per confirmed order whose seven-day window has closed,
   features computed only from what was known before each order (the credit limit valid at the time, the orders of
   the last 30 days, the days since the previous order), and one feature definition that a single request also calls,
   with a parity test that the two agree.

Use the course's synthetic data, or data you generate yourself. No personal data and no internal data from your entity.

## Rubric

| Criterion | Points |
|---|---|
| Correctness of the mart | 25 |
| Ingestion and history | 20 |
| Tests and contract | 20 |
| Orchestration and recovery | 15 |
| Table format and features | 10 |
| Reproducibility | 10 |

The repository is assessed on this rubric. The defence then confirms that the work is yours.

**AI policy.** AI-full: coding agents are allowed. Any transformation an agent wrote must pass your own tests, and
you explain it in the defence. Keep their transcripts and your run logs with timestamps. They are
part of the evidence of authorship, together with the commit history and the defence.

## Your repository

The assessor clones your repository and runs it with nothing else on the machine, so it must hold everything the
pipeline reads. Two ways to get there:

- **Fork the course repository** and build in `labs/capstone/`. Everything the starter imports is already there.
- **Start an empty repository** and copy what the starter needs from `labs/`: `capstone/`, `wholesale.py`,
  `wholesale_data.py`, `wholesale_more.py`, `contract_gate.py`, `contracts/`, `models/`, `data/`, `pyproject.toml` and `uv.lock`, keeping the
  same layout.

Either way, state the exact commands of a run in your README, and try them yourself in a fresh clone before you submit.

## Getting started

```bash
cd labs
uv run python capstone/pipeline.py                  # runs the steps you have built; the others are reported
uv run python capstone/pipeline.py --batch broken   # the November batch that breaks the contract: exit status 1
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month of the mart only
```

`pipeline.py` has the nine steps of the mart, each with a docstring and a `NotImplementedError` to replace. The first
step, landing the raw extracts, is done for you. The run exits with status 0 only when the contract let the batch
through, every step is built and every test ran and passed; otherwise it exits with status 1 and prints the reasons
(`RUN FAILED: ...`), so until your pipeline is complete it fails on purpose. Each run writes `artifacts/capstone/run_report.json` with row counts,
test results and the run time of each step. Commit a copy of the last report of each kind (fixed and broken batch) as
evidence.

The labs closest to each step:

| Step | Start from |
|---|---|
| `ingest_supplier_api` | Lab 2.1 (cursor and keys), Lab 2.2 (the same with dlt) |
| `ingest_supplier_changes` | Lab 2.3 |
| `contract_gate` | Lab 3.3, `contract_gate.py` |
| `build_models` | Lab 3.1 (grain, freight, cost as of the order date), Lab 3.2 (`models/`, SQLMesh) |
| `run_tests` | Lab 1.2 and Lab 3.1 (reconciliation) |
| `backfill`, and orchestration with retries | Lab 3.4 (Dagster): partitions, a retry policy, a blocking check |
| `write_iceberg` | Lab 4.1 |
| `features` | Lab 1.3 (closed labels, as-of joins, the past only), Lab 4.4 (one definition, parity test); `wholesale.FEATURES_SQL` |

You may replace the plain functions with Dagster assets, SQLMesh models or dlt resources. The starter's shape is a
suggestion; the requirements above are not.

## Timeline

| When | What |
|---|---|
| Day 4, after Session 4 | Run the starter. Build ingestion and the contract gate. Copy `TEMPLATE_README.md` as your README. |
| Day 4, evening | Build the models and the tests until finance's five answers reconcile. |
| Day 5, morning | Orchestration and the broken batch, Iceberg, the reorder features. Test a clean clone. Publish. |
| Day 5, afternoon | The eight-minute defence. |

## The defence (eight minutes)

1. **Three minutes.** One modelling decision: what you chose, the alternative, and the number that shows it was right.
2. **Three minutes.** A transformation the assessor selects from your repository: what it reads, what it writes and
   what would break it.
3. **Two minutes.** The run log of the broken batch: what was caught and what stayed in place.

The assessor may ask about any decision in the README.
