<!-- academy:title -->
# Modern Data Engineering

هندسة البيانات الحديثة

AI Engineering Track · SDAIA Academy · AE-306 · Level 300

Build one tested batch pipeline from raw extracts to an open table, and the point-in-time features a model trains and serves on

Participants build one batch pipeline end to end for a private importer and wholesaler of food and household goods (the case organisation, fictional), whose margin report nobody trusts. They query raw extracts with analytical SQL, lay files out for the queries that run, ingest an API and a database change feed incrementally, guard the feeds against loud and silent upstream changes, model a star schema with a slowly changing supplier dimension, write tested transformations and a data contract, orchestrate them, and land the result in an open table format that a second engine reads. The same data feeds a model: participants build its training set with point-in-time joins and a feature pipeline that gives training and serving the same values. Day four adds distributed processing and streaming.

**Format:** Intensive: 4 teaching days of four sessions and a capstone day, with a short revision list before Day 1 and a tracked follow-up task

**Course page:** https://sdaiaacademy.github.io/ae-306/
<!-- /academy:title -->

## Outcomes

| | Outcomes | Level | Evidence |
|---|---|---|---|
| LO1 | Analyse raw transactional extracts with analytical SQL, including joins to the value valid on a date and incremental predicates, given three months of synthetic orders, shipments and prices in columnar files | Applied | queries that reproduce the reference monthly margin and a note on two defects found |
| LO2 | Implement incremental ingestion from an API and a change feed, keeping supplier history as a slowly changing dimension, given a paginated API and a feed with updates and deletes | Applied | loads that add no duplicates on re-run and correct validity ranges |
| LO3 | Design a dimensional model at a stated grain and build it as tested, version-controlled transformations, given the finance team's five margin questions | Performance | a star schema, passing tests and a rebuild that skips unchanged models |
| LO4 | Build an orchestrated pipeline with a data contract, profile checks, quality gates, retries and backfills that fails safely when an upstream feed breaks or changes its meaning, given a supplier feed that changes its schema without notice and an order feed that changes silently | Performance | a run log showing the violation caught, the mart left unrefreshed and a backfill after the fix, and a silently changed batch held with its reasons |
| LO5 | Design file layouts and an open table format for the queries that run, with partitioning, schema evolution and time travel, and read the table from a second engine, given a week of the query log, the margin mart and one schema change | Applied | a layout justified by the query log, identical results from two engines and a query against an earlier snapshot |
| LO6 | Build point-in-time training sets and a feature pipeline whose training and serving values come from one definition, given the customer reorder model and the sales app's own feature code | Applied | a training set in which no feature reads data from at or after its moment, and a parity test with no mismatch between the two paths |

<!-- academy:units -->
## Units

| Unit | Title | Sessions | Slides |
|---|---|---|---|
| Day 1 | Store and query | Platform shapes; Analytical SQL on a single node; Point-in-time joins; Partition design for the queries that run | [`slides/day1.html`](slides/day1.html) |
| Day 2 | Ingest and guard | Ingesting from APIs; Declarative ingestion pipelines; Change data capture, merge and history; Silent upstream changes | [`slides/day2.html`](slides/day2.html) |
| Day 3 | Model and test | Dimensional modelling; Transformations as code; Data quality tests and contracts; Orchestration | [`slides/day3.html`](slides/day3.html) |
| Day 4 | Scale and production | Open table formats; Distributed processing when measured; Streaming fundamentals; Feature pipelines for training and serving | [`slides/day4.html`](slides/day4.html) |
| Capstone | Capstone: the margin mart and its defence |  | [`slides/day5.html`](slides/day5.html) |
<!-- /academy:units -->

## Case study

The course follows **a private importer and wholesaler of food and household goods** (the case organisation, fictional) in three cities, City C1 to City C3. The wholesaler sells to 240 shops, restaurants and hotels and buys from 18 suppliers in five countries. Its finance controller does not trust the monthly margin report, and the course rebuilds it as one pipeline.

The sources are synthetic and generated with a fixed seed (`labs/wholesale_data.py`): three months of order extracts, a paginated supplier price API, a supplier change feed and a shipment event stream. They are planted with the problems the labs find: cancelled orders still counted, lines re-sent by the order system, freight joined at the wrong grain, a supplier batch that breaks its contract, and a deleted customer who survives in history.

<!-- academy:labs -->
## Labs

Every lab is a notebook in `labs/`. Open it in Google Colab from the course page, or run it locally with `uv`. Exercises raise `NotImplementedError` until they are done; the reference versions are in `labs/solutions/`.

| | Session | Lab | File |
|---|---|---|---|
| 1.1 | Day 1 · Session 1 | Ten workloads, three layers | [`D1_1_platform_shapes.ipynb`](labs/D1_1_platform_shapes.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_1_platform_shapes.ipynb) |
| 1.2 | Day 1 · Session 2 | Reproduce the monthly margin | [`D1_2_margin_sql.ipynb`](labs/D1_2_margin_sql.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_2_margin_sql.ipynb) |
| 1.3 | Day 1 · Session 3 | A training set as of each order | [`D1_3_point_in_time.ipynb`](labs/D1_3_point_in_time.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_3_point_in_time.ipynb) |
| 1.4 | Day 1 · Session 4 | A layout chosen from the query log | [`D1_4_columnar.ipynb`](labs/D1_4_columnar.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D1_4_columnar.ipynb) |
| 2.1 | Day 2 · Session 1 | An incremental, idempotent API load | [`D2_1_api_ingestion.ipynb`](labs/D2_1_api_ingestion.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_1_api_ingestion.ipynb) |
| 2.2 | Day 2 · Session 2 | The supplier load with dlt | [`D2_2_dlt_pipeline.ipynb`](labs/D2_2_dlt_pipeline.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_2_dlt_pipeline.ipynb) |
| 2.3 | Day 2 · Session 3 | Supplier changes and their history | [`D2_3_cdc_scd.ipynb`](labs/D2_3_cdc_scd.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_3_cdc_scd.ipynb) |
| 2.4 | Day 2 · Session 4 | The batch that passed every test | [`D2_4_silent_changes.ipynb`](labs/D2_4_silent_changes.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D2_4_silent_changes.ipynb) |
| 3.1 | Day 3 · Session 1 | The margin star schema | [`D3_1_star_schema.ipynb`](labs/D3_1_star_schema.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_1_star_schema.ipynb) |
| 3.2 | Day 3 · Session 2 | Models, environments and a state-aware rebuild | [`D3_2_transformations.ipynb`](labs/D3_2_transformations.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_2_transformations.ipynb) |
| 3.3 | Day 3 · Session 3 | A contract that holds | [`D3_3_contracts.ipynb`](labs/D3_3_contracts.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_3_contracts.ipynb) |
| 3.4 | Day 3 · Session 4 | Assets, a failure, a retry and a backfill | [`D3_4_orchestration.ipynb`](labs/D3_4_orchestration.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D3_4_orchestration.ipynb) |
| 4.1 | Day 4 · Session 1 | The mart as an Iceberg table | [`D4_1_table_format.ipynb`](labs/D4_1_table_format.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_1_table_format.ipynb) |
| 4.2 | Day 4 · Session 2 | One node or a local cluster | [`D4_2_distributed.ipynb`](labs/D4_2_distributed.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_2_distributed.ipynb) |
| 4.3 | Day 4 · Session 3 | Shipment events with a watermark | [`D4_3_streaming.ipynb`](labs/D4_3_streaming.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_3_streaming.ipynb) |
| 4.4 | Day 4 · Session 4 | One feature, two paths | [`D4_4_feature_parity.ipynb`](labs/D4_4_feature_parity.ipynb) · [Open in Colab](https://colab.research.google.com/github/SDAIAAcademy/ae-306/blob/main/labs/D4_4_feature_parity.ipynb) |
<!-- /academy:labs -->

Every lab starts from a supplied reference state (`Q.reference(...)` and `labs/data/`), so none depends on an earlier one. No lab needs a model, an API key, Docker or a cloud account: everything runs on a laptop CPU or on Google Colab. Set `DE_QUICK=1` for a smaller data set in class. See [`labs/README.md`](labs/README.md).

## Capstone

The margin mart from raw sources to an Apache Iceberg table, built on the capstone starter in [`labs/capstone/`](labs/capstone/README.md): incremental ingestion of the supplier API and the change feed with supplier history, a star schema at order-line grain, tested transformations and a data contract, an orchestrated run that blocks on a broken feed, exits with a failure status and backfills after the fix, and the reorder model's point-in-time features computed from one definition with a parity test.

**Submission:** a public GitHub repository link. The assessor re-runs the pipeline from a clean checkout. The README reports row counts, test results and run times, and the commit history and run logs are in the repository. An eight-minute defence follows: one modelling decision, and one transformation the assessor selects.

| Criterion | Points |
|---|---|
| Correctness of the mart | 25 |
| Ingestion and history | 20 |
| Tests and contract | 20 |
| Orchestration and recovery | 15 |
| Table format and features | 10 |
| Reproducibility | 10 |

## Assessment

| Part | Share |
|---|---|
| Capstone repository, on the six-criterion rubric above | 75% |
| Live defence of one modelling decision | 25% |

Passing needs 70% overall and at least 60% on the capstone rubric. The assessor re-runs the pipeline from a clean checkout, compares its row counts with the README, and inspects the commit history and the run logs; in the defence the participant explains one transformation the assessor selects. The certificate is a completion certificate with assessed work.

**AI policy.** AI-off in Lab 1.2. AI-tutor in the other labs: an assistant may hint, but it does not write models or tests. AI-full in the capstone, where any transformation an agent wrote must pass the participant's own tests and be explained in the defence.

**Responsible use.** The data is synthetic and the customers are coded labels. Participants build training sets that read nothing from after the moment of prediction, so a model is not judged on an answer it could not have had, and they prove with a parity test that the model is served the same values it learned from. A batch that breaks its contract, loudly or silently, is held instead of reaching the finance team. Classification and personal data duties are taught in FN-106 and AE-207.

## Prerequisites

- FN-102 Command Line, Git and Reproducible Projects
- FN-104 SQL and Data Wrangling
- AE-201 Machine Learning Foundations and Model Evaluation
- Writes SQL joins, grouping and simple window functions
- Filters and joins tables with a Python dataframe library
- Commits with Git from a shell
- A laptop with [uv](https://docs.astral.sh/uv/), or Google Colab. Run `labs/00_setup_check.ipynb` before Day 1.

## Before Day 1

Revise four topics the course assumes: SQL joins, grouping and simple window functions (FN-104), filtering and joining
tables with a Python dataframe library, Git from a shell (FN-102), and how a model is evaluated (AE-201). Run
[`labs/00_setup_check.ipynb`](labs/00_setup_check.ipynb) once. Then try some questions on the [practice page](https://sdaiaacademy.github.io/ae-306/practice.html) as a self-check: no marks.

<!-- academy:tools -->
## Tools

Each line is a capability; the examples are interchangeable.

- **Single-node analytical engine and dataframes:** DuckDB, Polars
- **Ingestion:** dlt, plain Python with stored load state
- **Transformation framework with tests:** SQLMesh, dbt, plain SQL files with Pandera checks
- **Data contract specification:** Open Data Contract Standard, contract checks compiled to SQL tests
- **Orchestrator:** Dagster, Apache Airflow
- **Open table format and catalogue:** Apache Iceberg with a REST catalogue, Delta Lake, DuckLake
- **Distributed engine:** Apache Spark, Trino
- **Event streaming and lineage:** Apache Kafka, Apache Flink, OpenLineage
- **Feature definitions for training and serving:** Feast, a shared SQL feature definition
<!-- /academy:tools -->

The labs use DuckDB, dlt and plain Python, SQLMesh, the Open Data Contract Standard compiled to SQL checks, Dagster, Apache Iceberg through PyIceberg, and Dask in local mode in place of Spark or Trino, which would need Java or a cluster. A file-backed event log stands in for a Kafka broker.

<!-- academy:sources -->
## Sources

### National references

- [SDAIA: Data Classification Policy](https://sdaia.gov.sa/en/SDAIA/about/Documents/DataClassificationPolicy.pdf)
- [SDAIA: Personal Data Protection Law](https://sdaia.gov.sa/en/SDAIA/about/Documents/PersonalDataProtectionLaw.pdf)

### Modelling, change and contracts

- [Kimball Group: Type 2, add new row](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-2/)
- [Debezium: PostgreSQL connector, change event structure](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Bitol: Open Data Contract Standard (ODCS)](https://bitol-io.github.io/open-data-contract-standard/latest/)
- [Bitol: ODCS data quality](https://bitol-io.github.io/open-data-contract-standard/latest/data-quality/)
- [Danilo Sato: Parallel Change (martinfowler.com)](https://martinfowler.com/bliki/ParallelChange.html)

### Files and table formats

- [Apache Parquet: file format](https://parquet.apache.org/docs/file-format/)
- [Apache Iceberg: table specification](https://iceberg.apache.org/spec/)
- [PyIceberg documentation](https://py.iceberg.apache.org/)

### Tools used in the labs

- [DuckDB documentation](https://duckdb.org/docs/)
- [Polars documentation](https://docs.pola.rs/)
- [dlt documentation](https://dlthub.com/docs/intro)
- [SQLMesh documentation](https://sqlmesh.readthedocs.io/en/stable/)
- [Dagster documentation](https://docs.dagster.io/)
- [Dask documentation](https://docs.dask.org/en/stable/)
- [DuckDB: AS OF joins](https://duckdb.org/docs/stable/guides/sql_features/asof_join)
- [Feast: point-in-time joins](https://docs.feast.dev/getting-started/concepts/point-in-time-joins)
- [SQLMesh: model kinds](https://sqlmesh.readthedocs.io/en/stable/concepts/models/model_kinds/)
<!-- /academy:sources -->

### National references

- Personal Data Protection Law: https://sdaia.gov.sa/en/SDAIA/about/Documents/PersonalDataProtectionLaw.pdf
- Data Classification Policy: https://sdaia.gov.sa/en/SDAIA/about/Documents/DataClassificationPolicy.pdf
- NDMO Data Management and Personal Data Protection Standards: published by the National Data Management Office at https://sdaia.gov.sa/
