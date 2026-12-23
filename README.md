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

- **Raw** — preserves delivered events and ingestion metadata.
- **Staging** — standardizes column names and data types.
- **Intermediate** — deduplicates CDC events and resolves the latest source state.
- **Marts** — expose current entities, customer history and Finance metrics.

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

### Raw ingestion

The [Python loader](scripts/load_data.py) uses the following strategies:

| Source | Load strategy |
|---|---|
| Orders and payments | Append all CDC events, including repeated deliveries |
| Customers | Replace with the latest complete export |
| Finance reference | Load once with Batch 1 |

**Idempotency and reliability**

- Record SHA-256 file hashes and row counts in a manifest.
- Skip a previously loaded batch when its file hashes match.
- Reject changed files for an already-loaded batch.
- Commit raw data, manifest entries and the batch completion marker in one transaction.

### Schema evolution

- Batch 2 introduces the nullable `gateway` column in payments.
- The loader adds the column and inserts records by column name.
- Staging inspects the raw schema and returns a typed NULL before `gateway` exists.

This keeps the staging schema stable across deliveries.

### CDC event processing

- Deduplicate by `event_id`, retaining the earliest delivery.
- Identify affected entity IDs using an inclusive `ingested_at` watermark.
- Reread all historical events for affected IDs.
- Select the highest LSN, with event ID as a deterministic tie-breaker.
- Use `delete+insert` to replace affected latest-state rows, including delete markers.

### Incremental marts

| Model | Merge behavior |
|---|---|
| Current orders and payments | Insert new records, update changed events and apply explicit deletes |
| Payment details | Compare payment, order and customer version identifiers with null-safe comparisons |
| Daily revenue | Recalculate eligible groups and merge by UTC order date and payment method |

The payment detail and daily revenue models read their full current inputs. This allows their merges to delete records or groups that disappear upstream.

### Assumptions and limitations

**Source and business rules**

- All source timestamps are UTC.
- Revenue belongs to the UTC order creation date.
- Repeated event IDs identify identical source events. Conflicting payloads need investigation.
- Higher LSN represents later source state.
- Customer `updated_at` changes whenever tracked attributes change.
- Orders with no matching current customer are assumed to be non-test. Three current orders in Batch 2 have no matching customer. This assumption needs confirmation from Finance.

**Operational dependencies**

- Load Batch 1 and build its snapshot before Batch 2 replaces the customer export.
- The loader checks Batch 1 ingestion completion. The dbt build order is enforced operationally.
- Customer changes occurring entirely between exports cannot be reconstructed.
- The known `gateway` addition is handled explicitly. Unexpected schema changes require validation.

**Incremental limitations**

- The inclusive watermark comes from winning events. Stale events can cause extra reprocessing.
- Deliveries with ingestion timestamps older than the watermark could be missed.
- Source corrections or logic changes that leave version identifiers unchanged may require a full refresh.
- Full-input scans in the detail and revenue marts are acceptable at the supplied volume. At larger scale, affected-key processing and durable delivery checkpoints could reduce reads.

## Customer history and PII

### SCD Type 2

- Snapshot strategy — timestamp, using source `updated_at`.
- Business key — `customer_id`.
- Hard deletes invalidate the open version.
- The Batch 2 dimension contains **515 versions**, including **500 current customers**.

### PII handling

| Layer | Name, email and phone |
|---|---|
| Raw customer data | Retained |
| Staging customer view | Retained |
| Snapshot (`analytics_pii`) | Retained for history |
| Customer dimension and reporting facts | Excluded |

- Source files and the local DuckDB database are excluded from Git.
- The local database contains PII-bearing tables, and schema separation organizes them.
- Production deployment would require enforced access controls, secure storage and retention policies.

## Data quality and incremental verification

The project has nine data tests:

- Unique and non-null IDs in the current order and payment facts (four tests).
- At most one open customer version and no overlapping customer validity periods (two tests).
- Payment ID preservation in the detail fact.
- Daily revenue equivalence with the original independent orders-based calculation.
- Finance revenue reconciliation.

### Incremental versus full refresh

The validation used a fresh database.

1. Load Batch 1 and run the initial dbt build.
2. Load Batch 2 and run the incremental build.
3. Copy all six incremental models into a comparison schema.
4. Fully refresh those six models while retaining customer snapshot history.
5. Compare complete rows in both directions with `EXCEPT ALL`, including duplicate occurrences.

| Model | Incremental rows | Full refresh rows | Differences |
|---|---:|---:|---:|
| `int_orders_latest` | 3,055 | 3,055 | 0 |
| `int_payments_latest` | 3,633 | 3,633 | 0 |
| `fct_orders` | 3,042 | 3,042 | 0 |
| `fct_payments` | 3,633 | 3,633 | 0 |
| `fct_order_payments` | 3,633 | 3,633 | 0 |
| `fct_daily_revenue` | 120 | 120 | 0 |

**Build results**

- All 12 models and the customer snapshot built successfully in both batches.
- Eight data quality tests passed in both batches.
- The final Batch 2 Finance reconciliation identified four discrepancies, detailed below.

See [Batch 1 build](evidence/batch_1/build.txt), [Batch 2 build](evidence/batch_2/build.txt), [full-refresh build](evidence/full_refresh_build.txt), [row-level comparison](evidence/incremental_vs_full_refresh.txt).

## Finance reconciliation

### Business rules

- Include successful payments only.
- Exclude returned orders, deleted orders and test customers.
- Group by UTC order creation date and payment method.
- Count distinct orders within each group.
- Sum payment amounts in dollars using decimal arithmetic.
- Record every applicable exclusion reason in the payment detail fact.

### Batch 2 reconciliation

- **27 of 31 Finance groups** matched exactly.
- All four discrepancies occur on April 13, 2018.
- Differences are calculated as warehouse minus Finance.

| Payment method | Finance orders | Warehouse orders | Order difference | Finance USD | Warehouse USD | USD difference |
|---|---:|---:|---:|---:|---:|---:|
| Bank transfer | 52 | 42 | -10 | 1,592.00 | 1,461.00 | -131.00 |
| Coupon | 57 | 48 | -9 | 944.00 | 805.00 | -139.00 |
| Credit card | 279 | 240 | -39 | 9,086.00 | 7,862.00 | -1,224.00 |
| Gift card | 40 | 30 | -10 | 1,324.00 | 1,059.00 | -265.00 |
| **Total of affected groups** | **428** | **360** | **-68** | **12,946.00** | **11,187.00** | **-1,759.00** |

The total order count sums distinct counts across payment methods. One order can contribute to multiple methods.

### Missing-payment investigation

- **66** current orders created on April 13 have no payment CDC event in either supplied delivery.
- **7** of those orders were returned.
- **59** satisfy the order and customer eligibility rules, all with a completed status.
- The [missing-payment analysis](analyses/missing_payment_events.sql) returns the 59 distinct order IDs for upstream investigation.

Missing upstream payment events are the likely cause of the shortfall. Finance provides aggregate totals, so identifying the exact missing payments and their methods requires additional source data.

The reconciliation test continues to report these four groups as failures.

See the [Batch 1 differences](evidence/batch_1/reconciliation_details.csv) and [Batch 2 differences](evidence/batch_2/reconciliation_details.csv).

## Continuous integration

[GitHub Actions](.github/workflows/ci.yml) runs on pushes and pull requests.

- Install locked dependencies.
- Check Python syntax.
- Lint models, tests and analyses with SQLFluff.
- Validate dbt configuration with `dbt parse`.

CI performs static checks without the assessment CSVs. The local replay evidence covers data-dependent execution and reconciliation.

## How to run

### Prerequisites

- Fresh checkout without an existing `warehouse.duckdb`.
- Python 3.11–3.14 and uv.
- Supplied assessment CSVs in the following structure.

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

### Setup and two-batch build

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

**Build verification**

- The Finance reference covers the complete reporting period.
- Inspect the first build before loading Batch 2. Evaluate the final Finance comparison after both deliveries have been processed.
- After Batch 2, the Finance test returns a nonzero exit code for the four documented discrepancies.
- Verify that all other models and tests pass.

### Reproduce the Finance investigation

To rerun the reconciliation and persist discrepancy rows, use:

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
