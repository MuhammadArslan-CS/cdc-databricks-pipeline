# CDC Data Pipeline on Databricks

An end-to-end Change Data Capture (CDC) pipeline on Databricks (Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, Lakeflow Jobs, Delta Lake). It ingests inserts, updates and deletes from a simulated source system, applies them with the Medallion architecture (Bronze → Silver → Gold), and keeps both the current state (SCD Type 1) and the full history (SCD Type 2).

Author: <Muhammad Arslan>

## Architecture

```mermaid
flowchart LR
    A["Olist CSV files<br/>(UC Volume)"] --> B["CDC simulator<br/>02_simulator"]
    B --> C["Landing<br/>JSON CDC events (UC Volume)"]
    C --> D["Bronze<br/>Auto Loader, append-only"]
    D --> E["Silver<br/>AUTO CDC: SCD1 + SCD2<br/>expectations + quarantine"]
    E --> F["Gold<br/>materialized views"]
    F --> G["AI/BI dashboard"]
    B --> H["Truth tables<br/>(expected final state)"]
    E -.->|reconcile| H
```

| Layer | Contents | Technique |
|---|---|---|
| Landing | Raw JSON CDC files in a Unity Catalog Volume | Simulator notebook |
| Bronze | Append-only raw events plus ingest metadata | Auto Loader (`cloudFiles`), schema evolution, rescued data column |
| Silver | `orders`, `order_items`, `products` (SCD1), `customers` (SCD2) | `AUTO CDC INTO` with `SEQUENCE BY sequence_num`, `APPLY AS DELETE WHEN op = 'D'` |
| Quarantine | Rows that fail data quality rules | Expectations plus quarantine tables |
| Gold | Daily sales, order funnel, order status counts, delivery SLA | Materialized views |

All objects live in Unity Catalog: catalog `cdc_project`, schemas `landing`, `bronze`, `silver`, `gold`.

## Dataset

[Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle, CC BY-NC-SA 4.0): about 100k real orders from 2016 to 2018 across 9 CSV files. Orders move through statuses with a timestamp for each step, which makes realistic update events possible.

## Repository structure

```
README.md
docs/design.md                 design note (event schema, decisions)
notebooks/
  00_setup                     catalog, schemas, volume
  01_profiling                 row counts, keys, nulls, status mix
  02_simulator                 CDC simulator (parameterised)
  03_bronze                    Auto Loader ingestion
  04_demo_new_column           scenario 7 demo
  05_demo_restart              scenario 9 demo
pipelines/cdc_silver.sql       Silver and Gold (Lakeflow Declarative Pipeline)
```

## Setup

1. Use a Databricks Free Edition workspace (serverless compute is enough).
2. Create the catalog `cdc_project` (Catalog → Create catalog), then run:
   ```sql
   CREATE SCHEMA IF NOT EXISTS cdc_project.landing;
   CREATE SCHEMA IF NOT EXISTS cdc_project.bronze;
   CREATE SCHEMA IF NOT EXISTS cdc_project.silver;
   CREATE SCHEMA IF NOT EXISTS cdc_project.gold;
   CREATE VOLUME IF NOT EXISTS cdc_project.landing.raw_files;
   ```
3. Download the Olist dataset from Kaggle, unzip it, and upload the 9 CSV files to `/Volumes/cdc_project/landing/raw_files/olist/`.
4. Import the notebooks from `notebooks/` into the workspace.
5. Create an ETL pipeline named `cdc_silver` (default catalog `cdc_project`, default schema `silver`) and paste `pipelines/cdc_silver.sql` into its transformation file.
6. Create the job `cdc_end_to_end` (see below).

## How to run

**Option 1: the job (no manual steps).** `cdc_end_to_end` has three tasks:

1. `simulator`: notebook `02_simulator`
2. `bronze`: notebook `03_bronze` with parameter `reset_bronze = true`
3. `silver_gold`: the `cdc_silver` pipeline, with a full refresh

A failure email notification is configured on the job. A full run takes about 6 minutes.

**Option 2: by hand.** Run `02_simulator`, then `03_bronze`, then run the `cdc_silver` pipeline.

The job rebuilds everything from scratch on each run (the simulator rewrites its files, Bronze is reset, the pipeline does a full refresh), so results are repeatable.

### Simulator parameters (widgets)

| Widget | Default | Meaning |
|---|---|---|
| `cutoff_date` | 2018-01-01 | Orders placed up to this date form the initial snapshot |
| `num_batches` | 6 | Number of change batches |
| `seed` | 42 | Makes every run repeatable |
| `reset` | true | Delete and recreate the event files |
| `city_changes` | 1500 | Customers who move city (SCD2 history) |
| `delete_pct` | 1.0 | Percent of orders deleted |
| `gdpr_deletes` | 500 | Customers deleted |
| `dup_pct` | 1.0 | Percent of events sent twice |
| `late_pct` | 2.0 | Percent of updates that arrive one batch late |
| `schema_change_batch` | 4 | Batch from which the new column `sales_channel` appears |

## CDC event schema

Every event, for every table, has the same envelope:

| Field | Meaning |
|---|---|
| `event_id` | Unique ID of the event |
| `op` | `I` insert, `U` update, `D` delete |
| `event_ts` | When the change happened at the source |
| `sequence_num` | Increasing number in true change order; decides which event wins |
| `source_table` | `orders`, `customers`, `order_items` or `products` |
| `payload` | The row's columns (for deletes, the last known row) |

Files are written to `cdc_events/<table>/batch_000` (the snapshot) up to `batch_006`.

## Edge cases injected by the simulator

| Case | Amount in the default run |
|---|---|
| Customer city changes | 1,451 customers |
| Cancellations (orders that were really canceled or unavailable) | 1,234 |
| Deleted orders / their items / deleted customers | 994 / 1,101 / 500 |
| Duplicate events | about 1% (2,181 order events) |
| Late updates (arrive one batch late, so out of order) | 3,263 order updates; 1,936 orders affected |
| New column `sales_channel` in orders | from batch 4 |
| Malformed records | 5 orders with no `order_id`, 5 items with a negative price |

## Design decisions

- **Ordering by `sequence_num`**, not by arrival order or `event_ts`: the newest sequence wins, so duplicates and out-of-order events resolve themselves.
- **`customers` is keyed on `customer_id`** (orders join on it). `customer_unique_id` is kept as an attribute.
- **Bronze keeps raw data.** Timestamps stay as strings in Bronze and are cast in Silver.
- **One landing folder per source table**, so each Bronze table has a clean schema.
- **SCD2 for customers.** `__START_AT` and `__END_AT` hold sequence numbers (not dates), because the sequence column is `sequence_num`. A current row has `__END_AT` empty.
- **Data quality:** expectations drop invalid rows, and quarantine tables keep them for inspection. An unknown `op` code fails the update.
- **Clean event log versus delivered files.** The simulator keeps a clean log (`sim_events_*`) and writes noisy files (duplicates, late, malformed) from it. The truth tables are computed from the clean log, so there is an independent answer key.
- **Change Data Feed is enabled on the Silver tables** so downstream consumers can read only what changed.
- **Gold is built as materialized views in the same pipeline**, so one pipeline run refreshes Silver and Gold in the right order.

## Data quality rules

| Table | Rule | Action |
|---|---|---|
| orders | `order_id` not null; `sequence_num` not null | drop row (also stored in `orders_quarantine`) |
| orders, order_items, products, customers | `op` in (I, U, D) | fail the update |
| order_items | `order_id`, `order_item_id` not null; `price >= 0` | drop row (also stored in `order_items_quarantine`) |
| products, customers | key not null | drop row |

## Test scenarios and results

| # | Scenario | Expected | Evidence | Status |
|---|---|---|---|---|
| 1 | Initial full load | Counts equal the snapshot | `batch_000` loaded to Bronze: 45,430 orders, 45,430 customers, 51,234 items, 32,951 products | ✓ |
| 2 | Status update on an existing order | SCD1 row updated in place | Silver `orders` equals `truth_orders` (no difference in either direction) | ✓ |
| 3 | Customer changes city | SCD2: old row closed, new current row | Moved customers have two rows: old `__END_AT` filled, new one empty | ✓ |
| 4 | Delete event | Row removed (SCD1) or closed (SCD2) | 98,447 orders and 111,549 items in Silver after 994 / 1,101 deletes; 500 deleted customers closed | ✓ |
| 5 | Duplicate event | No duplicate rows | 2,181 duplicate order events in Bronze, none in Silver | ✓ |
| 6 | Out-of-order events | Latest `sequence_num` wins | 1,936 orders with out-of-order arrival; Silver still equals the truth table | ✓ |
| 7 | New column appears | Schema evolves, pipeline does not break | `04_demo_new_column`: Bronze stopped safely, the retry added `coupon_code`, Silver unchanged | ✓ |
| 8 | Malformed record | Lands in quarantine, pipeline continues | 5 rows in `orders_quarantine`, 5 in `order_items_quarantine` | ✓ |
| 9 | Pipeline restart mid-run | No data loss, no double-apply | `05_demo_restart`: <add your result> | <✓> |

### Reconciliation (Silver and Gold against the truth tables)

| Table | Rows | Matches truth |
|---|---|---|
| Bronze `orders_raw` / `customers_raw` / `order_items_raw` / `products_raw` | 267,164 / 101,988 / 114,383 / 32,951 | n/a (raw, includes duplicates) |
| Silver `orders` | 98,447 | ✓ |
| Silver `order_items` | 111,549 | ✓ |
| Silver `products` | 32,951 | ✓ |
| Silver `customers` (SCD2) | 100,892 versions, 98,941 current | ✓ |
| Gold total revenue | 13,347,174.8 | ✓ equals the truth tables |

The full job rebuild gives identical results on every run.

## Dashboard

`CDC Olist Dashboard` has three charts: revenue per day, the order funnel (created → approved → shipped → delivered), and on-time delivery percentage by month.

## Known limitations

- The Databricks Git folder integration returned an I/O error on this Free Edition workspace, so the code was exported and added to GitHub manually.
- The pipeline SQL refers to the catalog name `cdc_project` directly; change it if you use another catalog.
- Only updates are delivered late; inserts and deletes arrive on time.
- The job rebuilds from scratch on every run, which suits a demo but is not how an incremental production job would run.
- The first and last months of the dataset have very few orders, so the monthly on-time percentage is noisy there.

## Credits

Data: Olist Brazilian E-Commerce Public Dataset on Kaggle (CC BY-NC-SA 4.0, non-commercial use).
