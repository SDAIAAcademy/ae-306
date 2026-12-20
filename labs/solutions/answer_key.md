# Answer key, for the trainer

The data is synthetic and generated with fixed seeds (`wholesale_data.py`, seed 306; `wholesale_more.py`, seed 3061), so these figures are the same on
every machine. Figures marked *full* come from a full run; in quick mode (`DE_QUICK=1`) the timing labs use fewer rows
and print smaller numbers, while every answer the labs check stays the same. Timings depend on the laptop: compare the
ratios, not the seconds.

## Planted problems

| # | Problem | Where it is found |
|---|---|---|
| 1 | `order_lines.csv` repeats every line of the orders placed on 14 September (a re-sent batch) | Lab 1.2 |
| 2 | The old margin report counts cancelled orders | Lab 1.2 |
| 3 | Order lines are priced per carton or per piece; cost is per piece | Lab 1.2 |
| 4 | Prices change inside the quarter: cost needs the price valid on the order date | Labs 1.2, 3.1 |
| 5 | Customer C-1187 asked to be erased: the customer row is gone, the orders stay | Labs 1.3 (kept, with no credit limit), 3.1 |
| 6 | The supplier API re-sends corrected prices with a later `updated_at`, and adds `incoterm` in October | Labs 2.1, 2.2 |
| 7 | API costs come per carton or per piece, in SAR, USD or AED, some with Arabic-Indic digits or a decimal comma; supplier names in several Arabic spellings | Labs 3.3, 3.4 (`num()` reads the digits; cleaning with dataframes is FN-104's) |
| 8 | The supplier change feed repeats events and delivers some out of order | Lab 2.3 |
| 9 | Supplier S-07 moves from the UAE to Saudi Arabia on 1 September; S-12 is deleted on 10 October | Labs 2.3, 3.1 |
| 10 | Freight is per shipment (one per order): joining it to lines repeats it | Lab 3.1 |
| 11 | The November supplier batch renames `cost` to `unit_cost` and carries a negative cost | Labs 3.3, 3.4 |
| 12 | Shipment events arrive late (some by days) and some twice | Lab 4.3 |
| 13 | The customer system's current row knows the future: the 28 October credit review set 20 customers dormant and cut their limits | Lab 1.3 |
| 14 | The first November week of order lines, sent after the order app's release, renames `discount_pct` to `discount_percent`, fills a blank unit with `piece` and sends prices with 15% VAT; every schema test passes | Lab 2.4 |
| 15 | The sales app computes the reorder features with its own code: it counts the order being scored, counts cancelled orders and leaves the discount out of revenue (in the lab, not in the data) | Lab 4.4 |

## Expected figures by lab

| Lab | What the participant should find |
|---|---|
| 1.1 | Ten workloads placed against `data/reference/workloads.json`. *Full:* a single-order lookup takes 0.04 ms in SQLite against 1.87 ms in DuckDB; a monthly aggregate 662 ms against 56 ms. |
| 1.2 | August revenue in the old report 23,219,590 SAR against finance's 22,305,918 (+4.1%). Cancelled orders add 913,673 in August; the re-sent lines add 901,432 in September (227 lines, all dated 14 September). The monthly margin matches finance within 0.18 SAR of rounding. |
| 1.3 | 4,682 confirmed orders with a closed seven-day window (368 later ones left out); 899 (19.2%) with no reorder. Joined to today's customer row: active 4,540 orders at 18.2%, dormant 129 at 51.9%, none 13 (C-1187). The credit limit at the time differs from today's on 330 rows; 13 rows have no history. Busy customers (10 or more orders in 30 days): 2,037 rows at 2.1% against 2,645 at 32.4%. Changing `<` to `<=` changes 4,646 of 4,682 rows. *Stretch:* 1,221 rows change `orders_30d` when only last night's load is visible. |
| 1.4 | The query log's 226 weekly runs filter on `order_date` 57.5%, `month` 42.0%, `customer_id` 26.5%, `product_id` 13.3%: partition by month. *Full (745,200 lines):* one Parquet file of 9.62 MB. A one-date query may need 7 of 7 row groups unsorted, 2 of 15 sorted. The September partition is 2.84 MB. 3,841 small files take 2,725 ms against 15 ms for one file. |
| 2.1 | 99 price versions in 6 requests with one 429 (the lab prints 7, because it also counts the request of step 1); a re-run adds 0; the next release adds 28 (3 new prices, 25 corrections). |
| 2.2 | 93 prices, then 102 after the October release; `incoterm` CIF 10, DAP 9, FOB 15, null 68. |
| 2.3 | 38 change events, 3 duplicates, 1 out of order; 19 suppliers; 52 versions, 19 current. No supplier has overlapping ranges. |
| 2.4 | All five schema tests pass on the November week. As loaded: revenue 6,092,150, margin 3,022,369 (49.6%); as corrected: 5,237,566 and 1,172,697 (22.4%). Profile of the four October weeks against November: lines with no discount 0 against 1.0; share of piece lines 0.141 to 0.161 against 0.372; median price to list price 1.00 against 1.15; 95th percentile on piece lines 1.0 against 27.6. All four clauses fail on the batch and pass on the corrected file; the undeclared column is `discount_percent`. *Stretch:* margin 49.6% as loaded, 49.0% with the discount back, 32.5% with units back, 22.4% without VAT. |
| 3.1 | Freight 772,575 SAR from shipments against 3,036,762 after the naive join (3.9 times). 17,665 fact rows. All five finance questions match within 0.10. Margin after freight by city: City C2 5,575,091, City C1 5,208,470, City C3 3,618,555. |
| 3.2 | The dev environment builds 11 models while prod is untouched (0); a non-breaking change rebuilds 1, a breaking change 3. The agent-written SQL totals 116,950,038 against the reference 65,500,535: it joins prices without their dates, keeps cancelled orders and leaves the discount out. |
| 3.3 | The broken batch fails `cost_present` and `cost_positive_number`; the negative cost is on PR-00043; in the stretch, after mapping `unit_cost` back to `cost`, 36 rows are loadable and 1 is quarantined. The fixed batch passes every rule. In the second stretch, the 1.1.0 batch with both fields passes the 1.0.0 contract; 8 of 37 rows disagree (every cost written with the Arabic decimal separator, so unit_cost is 100 times cost); two consumers still read cost, so 2.0.0 waits. |
| 3.4 | The schedule `nightly_refresh_schedule` launches the job `nightly_refresh` (declared and inspected; no daemon runs in the notebook). The API asset succeeds after 2 retries and loads 127 versions; the blocked run leaves `current_prices` and the fact not executed; the backfill rebuilds October only. |
| 4.1 | 11,590 lines, then 6,075 appended; 2 data files; PyIceberg and DuckDB return identical results at both snapshots. |
| 4.2 | *Full:* 176,650 lines DuckDB 0.13 s against Dask 5.8 s; 1,059,900 lines 0.16 s and 9 MB against 26.7 s and 243 MB; 4,239,600 lines 0.51 s against 95.8 s. On one laptop the single node wins at every size. |
| 4.3 | A naive count of 747 deliveries against 709 when counted idempotently; 55 duplicate events. Late events dropped by the watermark: 22 at one hour, 9 at one day, 0 at three days. |
| 4.4 | On 300 replayed orders the app and the batch disagree on `orders_30d` 100%, `revenue_30d` 100% and `days_since_prev` 4.7% (14 rows, each with a cancelled order as the app's previous order). App minus batch equals 1 plus the cancelled orders in the window on every row; the discount is 1.29% of gross revenue. One definition reproduces all 4,682 training rows, and 50 single requests equal the backfill. *Stretch:* `cancelled_30d` is 0 on 2,820 rows and at least 1 on 1,862. |

## Capstone reference

`solutions/capstone_pipeline.py` runs the whole mart in under two minutes on a laptop and passes 14 tests with the
fixed batch and exits with status 0. With `--batch broken` it stops at the contract (`cost_present`,
`cost_positive_number`), does not refresh the mart and exits with status 1, the reasons on stderr (`RUN FAILED: ...`);
any failed test, a step not built or a run with no test also exits with status 1. The starter, before any step is
built, therefore exits with status 1. With `--backfill 2026-10` after the fix it rebuilds October of the monthly mart only and adds a
fifteenth test, that the other months did not change. `_tools/make_capstone_starter.py` writes `capstone/pipeline.py` from it.

## Choices that a trainer may be asked about

- **Dask in local mode** stands in for Spark or Trino in Lab 4.2: Spark needs Java, which a Colab-or-laptop course
  cannot assume. The lesson, that one node wins at this size, is the same.
- **A file-backed log** stands in for a Kafka broker in Lab 4.3, for the same reason; offsets, consumer positions and
  watermarks behave as they would on a single-partition topic.
- **Replaying requests** in Lab 4.4 calls the app's function with a past moment. It is honest here because orders are never
  deleted and `created_at` never changes; where the source is overwritten, log the served features instead.
- **Fixed exchange rates** (`RATES` in `wholesale.py`): USD 3.75, AED 1.0211.
