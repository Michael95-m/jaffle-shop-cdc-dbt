# Jaffle Shop CDC — dbt & DuckDB

An analytics engineering project that reconstructs the current state of orders and payments from CDC events, maintains customer history, and produces a daily revenue mart for Finance.

**Stack** — Python, DuckDB, dbt Core, uv and Git.

## Architecture

```mermaid
flowchart TD
    A[Raw order CDC] --> B[stg_cdc_orders]
    C[Raw payment CDC] --> D[stg_cdc_payments]
    E[Customer exports] --> F[stg_customers]
    B --> G[int_order_events]
    D --> H[int_payment_events]
    G --> I[int_orders_latest]
    H --> J[int_payments_latest]
    I --> K[fct_orders]
    J --> L[fct_payments]
    F --> M[snap_customers]
    M --> N[dim_customers]
    K --> O[fct_order_payments]
    L --> O
    N --> O
    O --> P[fct_daily_revenue]
    P --> Q[Finance reconciliation]
    R[Finance reference CSV] --> Q
```

The raw layer preserves delivered events and ingestion metadata. Staging handles data types, the intermediate layer resolves CDC history, and the marts expose current entities and business metrics. The payment detail fact provides a traceable path from individual payments to daily revenue.

## Model design

| Model | Grain | Materialization |
|---|---|---|
| `stg_cdc_orders` | One row per delivered order event | View |
| `stg_cdc_payments` | One row per delivered payment event | View |
| `stg_customers` | One row per customer in the latest export | View |
| `int_order_events` | One row per distinct order event | View |
| `int_payment_events` | One row per distinct payment event | View |
| `int_orders_latest` | One row per order ID, including delete markers | Incremental, delete+insert |
| `int_payments_latest` | One row per payment ID, including delete markers | Incremental, delete+insert |
| `fct_orders` | One row per current order | Incremental, merge |
| `fct_payments` | One row per current payment | Incremental, merge |
| `snap_customers` | One row per historical customer version | Snapshot |
| `dim_customers` | One row per historical customer version | Table |
| `fct_order_payments` | One row per current payment | Incremental, merge |
| `fct_daily_revenue` | One row per UTC order date and payment method | Incremental, merge |

## Ingestion and incremental processing

- **Raw ingestion.** [scripts/load_data.py](scripts/load_data.py) appends CDC events, preserves duplicate deliveries, replaces the daily customer export, and loads the Finance reference with Batch 1. A SHA-256 file manifest records each delivery and row count. Matching reruns are skipped and changed files for an already-loaded batch are rejected. Data changes and the completion marker commit in one transaction.
- **Schema evolution.** Batch 2 introduces `gateway` in payments. The loader adds the nullable column, inserts by column name, and the staging model supplies a typed NULL before the column exists. Both batches therefore expose a stable staging schema.
- **CDC deduplication and ordering.** Intermediate event models keep the earliest delivery of each event ID. Latest-state models use the maximum stored `ingested_at` as an inclusive watermark to identify affected entity IDs. They reread all events for those IDs and select the highest LSN, with event ID as a deterministic tie-breaker.
- **Current state.** The latest-state models replace affected keys using delete+insert and retain delete markers. The current order and payment facts use merge to apply inserts, updates and explicit deletes.
- **Payment details.** A payment may change because its own event, order event or customer version changes. The detail merge compares these three identifiers using null-safe comparisons. It reads the complete current payment set so that a payment that disappears upstream can be deleted from the detail fact.
- **Daily revenue.** The model recomputes all eligible date/method groups and merges by the composite key of order date and payment method. It updates changed totals and removes groups that disappear entirely.

### Assumptions and limitations

- All source timestamps are UTC. Revenue is assigned to the order creation date in UTC.
- Event IDs identify repeated deliveries of the same event. Higher LSN represents later source state. Event ID resolves an LSN tie deterministically. Conflicting payloads for an identical event ID would require investigation.
- The two deliveries are loaded in order, and dbt builds the first customer snapshot before Batch 2 replaces the export. The loader checks Batch 1 ingestion completion. The build sequence is enforced operationally.
- The inclusive ingestion watermark rechecks its boundary. Its value comes from winning events, so stale events can cause additional reprocessing. Events arriving with ingestion timestamps below the saved watermark could be missed. A durable processed-delivery checkpoint would improve this.
- Customer `updated_at` changes whenever tracked attributes change. Between-export changes that are never observed cannot be reconstructed by the snapshot.
- The supplied schema change is known in advance. Unexpected additions, dropped required fields and incompatible types need explicit schema validation.
- A current customer with `is_test = true` is excluded from revenue. Orders with no matching current customer are treated as non-test, consistent with the explicit Finance exclusion rule. Three current orders lack a matching current customer in the Batch 2 warehouse. This assumption should be confirmed with Finance.
- Changes to transformation logic or source corrections that do not change the version identifiers may require a full refresh. At this data volume, the detail and revenue models scan their complete inputs and selectively write changes. At larger volumes, affected-key processing and durable checkpoints would reduce unnecessary reads.

## Customer history and PII

The timestamp-based dbt snapshot uses `customer_id` and source `updated_at` to maintain SCD Type 2 history. Hard deletes invalidate the open version. The Batch 2 dimension has 515 versions, including 500 current customer records.

Name, email and phone remain in the raw customer data, staging customer view and snapshot. The snapshot is stored in `analytics_pii`, and the reporting dimension and downstream facts omit those personal fields. The data and local database are excluded from Git.

DuckDB schema separation provides organization. Production deployment would require enforced access restrictions, secure storage and a policy for retention of customer history. The local warehouse file contains the PII-bearing tables.

## Data quality and incremental verification

The project has nine data tests:

- Unique and non-null IDs in the current order and payment facts (four tests).
- At most one open customer version and no overlapping customer validity periods (two tests).
- Payment ID preservation in the detail fact.
- Daily revenue equivalence with the original independent orders-based calculation.
- Finance revenue reconciliation.

The final replay used a fresh database. Batch 1 was loaded and built before Batch 2 was loaded and built incrementally. The six incremental results were copied to a comparison schema, then the six models were fully refreshed while retaining the customer snapshot. Bidirectional `EXCEPT ALL` comparisons verified the complete rows, including duplicate occurrences.

| Model | Incremental rows | Full refresh rows | Differences |
|---|---:|---:|---:|
| `int_orders_latest` | 3,055 | 3,055 | 0 |
| `int_payments_latest` | 3,633 | 3,633 | 0 |
| `fct_orders` | 3,042 | 3,042 | 0 |
| `fct_payments` | 3,633 | 3,633 | 0 |
| `fct_order_payments` | 3,633 | 3,633 | 0 |
| `fct_daily_revenue` | 120 | 120 | 0 |

Both builds completed all 12 models and the snapshot successfully. Eight data tests passed; the Finance test identified 31 mismatches after Batch 1 and four after Batch 2.

See [Batch 1 build](evidence/batch_1/build.txt), [Batch 2 build](evidence/batch_2/build.txt), [full-refresh build](evidence/full_refresh_build.txt), [row-level comparison](evidence/incremental_vs_full_refresh.txt).

## Finance reconciliation

The revenue mart groups eligible successful payments by UTC order creation date and payment method. It excludes returned or deleted orders and test customers. The order count is the distinct order count within each group; the amount is the sum of payment amounts converted from cents to dollars using decimal arithmetic. The detail fact records every applicable payment exclusion reason.

After Batch 2, 27 of 31 Finance groups matched exactly. All four discrepancies occur on April 13, 2018. Differences below are warehouse minus Finance.

| Payment method | Finance orders | Warehouse orders | Order difference | Finance USD | Warehouse USD | USD difference |
|---|---:|---:|---:|---:|---:|---:|
| Bank transfer | 52 | 42 | -10 | 1,592.00 | 1,461.00 | -131.00 |
| Coupon | 57 | 48 | -9 | 944.00 | 805.00 | -139.00 |
| Credit card | 279 | 240 | -39 | 9,086.00 | 7,862.00 | -1,224.00 |
| Gift card | 40 | 30 | -10 | 1,324.00 | 1,059.00 | -265.00 |
| **Total of affected groups** | **428** | **360** | **-68** | **12,946.00** | **11,187.00** | **-1,759.00** |

The combined order count is the sum of method-specific distinct counts. A single order may contribute to multiple methods.

Investigation found 66 current orders created on April 13 with no payment CDC event in either supplied delivery. Seven were returned and the remaining 59 satisfy the order and customer eligibility rules. The [missing-payment analysis](analyses/missing_payment_events.sql) returns those 59 distinct order IDs, all with a completed status, providing a list for upstream investigation. The pattern supports missing payment events as the likely cause of the shortfall across all four methods. Finance provides aggregate totals, so the exact missing payments and their methods cannot be determined from the available data. The reconciliation test continues to report these four groups as failures, preserving the measured warehouse results.

See the [Batch 1 differences](evidence/batch_1/reconciliation_details.csv) and [Batch 2 differences](evidence/batch_2/reconciliation_details.csv).

## Continuous integration

[GitHub Actions](.github/workflows/ci.yml) validates Python syntax, SQLFluff linting of models, tests and analyses, and dbt project configuration on pushes and pull requests. The workflow runs using locked dependencies and the example DuckDB profile. It performs static checks without the assessment CSVs. The local replay evidence above covers data-dependent execution and reconciliation.

## How to run

Use a fresh checkout with no existing `warehouse.duckdb`. Install Python 3.11–3.14 and uv, and place the supplied assessment CSVs in the following structure:

```text
data/
  batch_1/
    cdc_orders.csv
    cdc_payments.csv
    customers.csv
  batch_2/
    cdc_orders.csv
    cdc_payments.csv
    customers.csv
  finance_daily_revenue.csv
```

From the repository root:

```bash
uv sync --locked
cp profiles.yml.example profiles.yml
uv run --locked dbt debug --profiles-dir .

# Batch 1
uv run --locked python scripts/load_data.py 1
uv run --locked dbt build --profiles-dir .

# Inspect Batch 1 before loading the next delivery.
# Batch 2
uv run --locked python scripts/load_data.py 2
uv run --locked dbt build --profiles-dir .
```

The Finance test returns a nonzero exit code for the documented differences in both builds. Review the output after each build and confirm the remaining models and tests passed before proceeding. To rerun the Finance test and persist the discrepancy rows:

```bash
uv run --locked dbt test --profiles-dir . --select assert_finance_daily_revenue --store-failures
```

To reproduce the missing-payment investigation, compile the analysis and execute the resulting SQL against the Batch 2 warehouse:

```bash
uv run --locked dbt compile --select missing_payment_events --profiles-dir .
```

The compiled query is available at `target/compiled/jaffle_shop_cdc/analyses/missing_payment_events.sql`.

The data sources and license are described in [NOTICE.md](NOTICE.md) and [LICENSE-jaffle_shop](LICENSE-jaffle_shop).

## Future improvements

- Use processed-delivery checkpoints and affected-key processing to reduce full-table reads and handle late deliveries.
- Validate unknown source columns, required fields and incompatible schema changes. Record approved nullable additions.
- Add tests for accepted CDC operation/status values, relationship exceptions and complete source delivery.
- Extend monitoring for freshness, failed reconciliations and pipeline retries.
- Enforce PII access controls and retention policies.
- Extend CI with synthetic fixtures for automated incremental loading and regression tests.
