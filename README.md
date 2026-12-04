# CDC Data Pipeline on Databricks (Olist)

An end-to-end Change Data Capture (CDC) pipeline built on Databricks. It ingests inserts, updates and deletes from a simulated source system, applies them with the Medallion architecture (Bronze → Silver → Gold), and keeps both a current-state view (SCD Type 1) and full history (SCD Type 2).

- **Platform:** Databricks Free Edition, serverless compute, Unity Catalog
- **Dataset:** [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle, CC BY-NC-SA 4.0). The data is not included in this repo.
- **Source system:** a file-based CDC simulator that writes Debezium-style JSON events into a Unity Catalog Volume

---

## Architecture

```mermaid
flowchart LR
    A[Olist CSVs<br/>UC Volume] --> B[Simulator notebook<br/>02_simulator]
    B -->|Debezium-style JSON<br/>batch_000..N| C[(Landing<br/>UC Volume)]
    C -->|Auto Loader<br/>03_bronze| D[(Bronze<br/>append-only raw events)]
    D -->|Lakeflow Declarative Pipeline<br/>AUTO CDC + expectations| E[(Silver<br/>SCD1 + SCD2)]
    D -.->|bad records| Q[(Quarantine)]
    E -->|Materialized views<br/>Change Data Feed enabled| F[(Gold)]
    F --> G[AI/BI Dashboard]
    J{{Lakeflow Job<br/>cdc_end_to_end}} -.orchestrates.-> B
    J -.-> D
    J -.-> E
```

| Layer | Contents | Technique |
|---|---|---|
| Landing | Raw JSON CDC files in a UC Volume | Simulator notebook |
| Bronze | Append-only raw events + ingest metadata (`<table>_raw`) | Auto Loader (`cloudFiles`), schema evolution, rescued data column |
| Silver | `orders` (SCD1), `order_items` (SCD1), `products` (SCD1), `customers` (SCD2) | `AUTO CDC INTO` with `SEQUENCE BY sequence_num`, `APPLY AS DELETE WHEN op = 'D'` |
| Quarantine | Rows failing expectations | `EXPECT ... ON VIOLATION DROP ROW` plus quarantine tables |
| Gold | Daily sales, order funnel, order status counts, delivery SLA | Materialized views, Change Data Feed enabled on Silver |

Unity Catalog layout: catalog `cdc_project`, schemas `landing`, `bronze`, `silver`, `gold`.

---

## CDC event format

Every event is a JSON record with Debezium-style metadata plus the row payload:

| Field | Meaning |
|---|---|
| `op` | `I` (insert), `U` (update), `D` (delete) |
| `event_ts` | When the change happened at the source |
| `sequence_num` | Monotonic ordering key used by `SEQUENCE BY` |
| `source_table` | Source table name |
| `payload` | The row data |

### Simulated edge cases

The simulator starts from a snapshot of orders as of **2018-01-01** (45,430 orders), then replays later changes as batches `batch_001` to `batch_006`. It injects:

- customer city changes (1,451)
- order cancellations (1,234)
- deletes (994 orders, 1,101 order items, 500 customers)
- duplicate events
- late and out-of-order events
- a new column (`sales_channel`) from batch 4
- malformed records (5 orders and 5 order items in batch 4)

It also builds **truth tables** (`truth_orders`, `truth_customers`, `truth_order_items`, `truth_products`, `truth_customers_history`) in `cdc_project.landing`. These are the ground truth that Silver is reconciled against.

---

## Repository structure

```
.
├── README.md
├── notebooks/
│   ├── 01_profiling.ipynb          # Olist profiling (row counts, keys, nulls)
│   ├── 02_simulator.ipynb          # CDC simulator (parameterised)
│   ├── 03_bronze.ipynb             # Auto Loader ingestion into Bronze
│   ├── 04_...                      # Gold / checks (as applicable)
│   └── 05_demo_restart.ipynb       # Scenario 9: restart mid-batch demo
├── pipelines/
│   └── cdc_silver/                 # Lakeflow Declarative Pipeline SQL (Silver)
├── gold/                           # Gold materialized view SQL
├── jobs/
│   └── cdc_end_to_end.json         # Job definition (optional export)
└── docs/
    └── dashboard.png               # Screenshot of the AI/BI dashboard
```

> Adjust file names to match what you actually committed.

---

## Setup

1. Create a Databricks Free Edition workspace (serverless compute is sufficient).
2. Create the catalog and schemas:
   ```sql
   CREATE CATALOG IF NOT EXISTS cdc_project;
   CREATE SCHEMA IF NOT EXISTS cdc_project.landing;
   CREATE SCHEMA IF NOT EXISTS cdc_project.bronze;
   CREATE SCHEMA IF NOT EXISTS cdc_project.silver;
   CREATE SCHEMA IF NOT EXISTS cdc_project.gold;
   CREATE VOLUME IF NOT EXISTS cdc_project.landing.raw_files;
   ```
3. Download the Olist dataset from Kaggle and upload the 9 CSVs to
   `/Volumes/cdc_project/landing/raw_files/olist/`.
4. Import the notebooks from `notebooks/` into the workspace.
5. Create the Lakeflow Declarative Pipeline `cdc_silver` (SQL) from `pipelines/cdc_silver/` with default catalog `cdc_project` and default schema `silver`.

No secrets or hard-coded credentials are used. Catalog, schema and volume paths are set through notebook parameters.

---

## How to run

### One click (recommended)

Run the Lakeflow Job **`cdc_end_to_end`**. It chains:

1. `02_simulator`: regenerates snapshot, change batches, edge cases and truth tables
2. `03_bronze` with `reset_bronze=true`: ingests all batches into Bronze
3. `cdc_silver` pipeline with full refresh: applies CDC into Silver, then refreshes Gold

It takes about 6 minutes end to end and sends an email on failure.

### Step by step

Run `02_simulator`, then `03_bronze`, then start the `cdc_silver` pipeline, then check the Gold tables and the dashboard.

For incremental runs (new batch arrives), run `03_bronze` with `reset_bronze=false` and start the pipeline **without** full refresh.

---

## Results

| Table | Rows (current state) |
|---|---|
| `silver.orders` | 98,447 (5 malformed rows quarantined) |
| `silver.order_items` | 111,549 (5 malformed rows quarantined) |
| `silver.customers` (current) | 98,941 |
| `silver.customers` (SCD2 history) | 100,892 |
| `silver.products` | 32,951 |

All Silver tables were reconciled with `EXCEPT` queries against the truth tables in both directions; both returned zero rows. Gold revenue matches the truth (difference 0).

---

## Test scenarios

| # | Scenario | Expected result | Status |
|---|---|---|---|
| 1 | Initial full load | Silver row counts = snapshot counts | Passed |
| 2 | Status update on existing order | SCD1 row updated in place | Passed |
| 3 | Customer changes city | SCD2: old row closed (`__END_AT` set), new current row | Passed |
| 4 | Delete event | Row removed (SCD1) / closed (SCD2) | Passed |
| 5 | Duplicate event | No duplicate rows | Passed |
| 6 | Out-of-order events | Latest `sequence_num` wins | Passed |
| 7 | New column appears in source | Schema evolves; pipeline doesn't break | Passed (first ingest fails with `UNKNOWN_FIELD_EXCEPTION`, retry succeeds) |
| 8 | Malformed record | Lands in quarantine, pipeline continues | Passed |
| 9 | Pipeline restart mid-batch | No data loss or double-apply | **[update after demo]** |

Idempotency: the simulator was run twice and produced identical fingerprints, and the job can be re-run end to end with identical Silver state.

---

## Design decisions

- **File-based simulator instead of a real database.** Keeps everything inside Databricks Free Edition. Events carry Debezium-style metadata so a real Debezium source could replace it later.
- **Append-only Bronze.** Raw events are never modified. Duplicates and out-of-order events are resolved in Silver, not Bronze.
- **`sequence_num` as the ordering key.** `event_ts` can tie or arrive late; a monotonic sequence is deterministic. `AUTO CDC` uses it in `SEQUENCE BY`, so replay order does not matter.
- **Timestamps cast in Silver.** Bronze stores them as strings (as delivered in JSON), so Bronze never fails on format issues.
- **SCD1 vs SCD2 split.** Orders, items and products only need the current state. Customers keep history because address changes matter analytically.
- **Expectations plus quarantine.** Bad records are dropped from Silver and kept in quarantine tables for inspection, so the pipeline keeps running.
- **Schema evolution with rescued data.** Auto Loader is set to evolve schema and keep a rescued data column. A new column makes the stream stop once, then pick the new column up on restart.
- **Truth tables for verification.** The simulator computes the expected final state independently, so reconciliation is a real check rather than a self-comparison.
- **Change Data Feed on Silver.** Enabled to allow incremental downstream propagation.

---

## Known limitations

- The Databricks Git folder integration was not usable in this workspace, so code was committed to GitHub manually.
- The job rebuilds Bronze (`reset_bronze=true`) and does a full Silver refresh each run; it is a demo job, not an incremental production schedule.
- Stretch items (foreachBatch + `MERGE INTO`, pytest, Asset Bundle, real Postgres + Debezium source) are not implemented.

---

## Dashboard

![CDC Olist Dashboard](docs/dashboard.png)

Three charts on Gold: revenue over time, order funnel by status, and on-time delivery.

---

## Credits

Dataset: Olist, *Brazilian E-Commerce Public Dataset by Olist* (Kaggle), licensed CC BY-NC-SA 4.0.
