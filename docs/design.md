# Design note: CDC pipeline on Databricks

## Goal
Apply simulated CDC events (insert, update, delete) to a lakehouse with Bronze, Silver and Gold layers, keeping the current state (SCD Type 1) and the full history (SCD Type 2).

## Source data
Olist Brazilian E-Commerce dataset (9 CSV files) in `/Volumes/cdc_project/landing/raw_files/olist/`.
Profiling: orders 99,441 rows; customers 99,441 rows (96,096 distinct `customer_unique_id`); order_items 112,650; products 32,951; purchases from 2016-09-04 to 2018-10-17.

## CDC event schema
| Field | Meaning |
|---|---|
| event_id | Unique ID of the event |
| op | I insert, U update, D delete |
| event_ts | When the change happened at the source |
| sequence_num | Increasing number in true change order; decides which event wins |
| source_table | orders, customers, order_items or products |
| payload | The row's columns (for deletes, the last known row) |

## Decisions
- Customers are keyed on `customer_id` (orders join on it); `customer_unique_id` is kept as an attribute.
- Events are ordered by `sequence_num`, not by arrival order.
- Landing has one folder per source table: `cdc_events/<table>/batch_000` (snapshot) to `batch_006`.
- Bronze is raw and append-only (Auto Loader, schema evolution, rescued data column); timestamps are cast in Silver.
- Silver uses AUTO CDC: SCD1 for orders, order_items and products; SCD2 for customers. Deletes use `APPLY AS DELETE WHEN op = 'D'`. In SCD2, `__START_AT` and `__END_AT` hold sequence numbers.
- Expectations drop invalid rows, and quarantine tables keep them.
- A clean event log is kept separately from the noisy delivered files, so truth tables give an independent answer key.
- Gold is built as materialized views in the same pipeline; Change Data Feed is enabled on Silver.
- The job rebuilds everything from scratch on each run (simulator, Bronze reset, pipeline full refresh).

## Questions for review
1. Is `customer_id` the right SCD2 key?
2. Are a cutoff of 2018-01-01 and 6 batches acceptable?
3. Is it acceptable to generate cancellations synthetically?
