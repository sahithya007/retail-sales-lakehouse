# Retail Sales Lakehouse

A medallion-architecture (bronze / silver / gold) ETL pipeline in **Python + DuckDB**.
No cloud account needed — DuckDB runs embedded, so the whole lakehouse is one file.

## Architecture

```mermaid
flowchart LR
    A[Retail sales CSV] --> B[(Bronze<br/>raw_sales<br/>as-is + load timestamp)]
    B --> C[(Silver<br/>sales<br/>deduped, typed, cleaned)]
    C --> D[(Gold<br/>fact_sales + dim_product<br/>+ dim_customer)]
    D --> E[daily_revenue]
    D --> F[top_products]
    D --> G[customer_segments]
    C -.-> Q{{Data quality checks}}
```

| Layer | What happens |
|---|---|
| **Bronze** | Raw CSV loaded exactly as received, plus a `_loaded_at` audit column. Supports incremental loads (known `order_id`s are skipped). |
| **Silver** | Deduplication by `order_id`, null-customer / negative-amount / invalid-date rows removed, proper type casting (`DATE`, `DECIMAL`, `INTEGER`). |
| **Gold** | Star schema (`fact_sales`, `dim_product`, `dim_customer` with Gold/Silver/Bronze segments) plus aggregates: daily revenue, top products, customer segments. |

Data-quality checks (null-customer %, positive-amount %, duplicate orders) run every
pipeline execution, with thresholds configured in `config.yaml`.

## Setup

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Run

```bash
python run_pipeline.py                # full load (generates sample data if missing)
python run_pipeline.py --incremental  # only new order_ids are loaded into bronze
```

Sample output:

```
Pipeline result: {'bronze_loaded': 504, 'silver_rows': 500,
  'quality': {'null_customer_pct': 0.2, 'positive_amount_pct': 99.8,
              'silver_duplicate_orders': 0, 'passed': True}}
Total revenue: ...
Top 5 products: ...
Customer segments: ...
```

The sample generator deliberately injects 4 dirty rows (a duplicate, a null customer,
a negative amount, an invalid date) so the silver-layer cleaning is visible: 504 raw
rows become 500 clean rows.

## Tests

```bash
pytest -q
```

Tests cover the end-to-end run (dirty-row removal, quality gates), gold aggregate
reconciliation against silver, and incremental-load idempotency.

## Project structure

```
config.yaml            # database path, source CSV, quality thresholds
run_pipeline.py        # CLI entry point
src/generate_data.py   # deterministic sample-data generator
src/pipeline.py        # bronze / silver / gold transforms + quality checks
tests/test_pipeline.py # pytest suite
data/sample/           # generated sample CSV
```

## Skills demonstrated

Python, SQL, DuckDB, medallion architecture, ETL design, data-quality checks,
star-schema modelling, incremental loading, YAML configuration, pytest.
