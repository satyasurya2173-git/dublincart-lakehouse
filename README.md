# DublinCart Intelligence Platform: end-to-end data lakehouse

A medallion-architecture lakehouse (Bronze → Silver → Gold) for **DublinCart**, a fictional
Dublin online grocery, built with **PySpark** and **Delta Lake**, with role-based access control
on every table and an access audit log.

> **Data note:** all data is synthetic (`scripts/generate_data.py`): 20,000 customers, 400
> products, 200,000 orders (about 1.2 million order lines), with deliberate mess such as re-sent
> orders, zero quantities, unknown SKUs and inconsistent Dublin area codes.

## Architecture

```
landing/ (raw files)          BRONZE                 SILVER                     GOLD
customers.csv  ─────────▶  customers  ─────────▶  customers (typed,     ─▶  daily_sales_by_area
products.csv   ─────────▶  products              area codes fixed)        product_monthly
orders/*.jsonl ─────────▶  orders     ─────────▶  orders (latest only)     customer_summary
 (nested items)          as-is + _ingested_at    order_lines (exploded)
                           + _source_file         rejected_order_lines
                                  │
             governance: every read goes through governed_read(role, table)
             → FULL / MASKED (personal data hidden) / DENY, logged to access_audit.jsonl
```

## Results

| Measure | Result |
|---|---|
| Rows processed | 201,967 raw orders → 200,000 unique orders → 1,193,952 clean order lines |
| Bad lines caught | 6,028 rejected lines kept in `silver.rejected_order_lines` (nothing silently dropped) |
| Governance coverage | **100%**: 44 of 44 role × table pairs have an explicit policy |
| Audit verification | 44 of 44 access attempts logged with the decision the policy requires; no personal data leaked in masked reads |
| Query latency | **91.4% lower** querying Gold vs raw files (9.34 s → 0.80 s over three business questions, median of 5 runs, identical answers) |

Benchmark detail (`docs/benchmark_results.json`, local machine, 2 cores):

| Business question | Raw files | Gold | Reduction |
|---|---|---|---|
| Revenue by delivery area, last 90 days | 4.20 s | 0.41 s | 90.3% |
| Top 10 products in a month | 2.27 s | 0.16 s | 93.0% |
| Repeat customers and their revenue share | 2.87 s | 0.23 s | 91.9% |

## Role-based access

| Role | Bronze | Silver | Gold |
|---|---|---|---|
| data_engineer | FULL | FULL | FULL |
| data_analyst | DENY | MASKED (email, phone, name hidden) | FULL |
| finance | DENY | DENY | FULL |
| marketing | DENY | DENY | customer_summary, product_monthly only |

## How to run

Requires Python 3.10+ and Java 17 or 21.

```bash
pip install -r requirements.txt
python scripts/generate_data.py          # ~100 MB of raw files in data/landing/
python -m src.dublincart.pipeline        # bronze -> silver -> gold -> governance check
python -m src.dublincart.benchmark       # raw vs gold latency
pytest -q                                # 6 tests
```

The first run downloads the Delta Lake jars from Maven automatically. To run without Delta
(plain Parquet files, same code and results), set `DUBLINCART_FORMAT=parquet` before
running. The tests use Parquet mode.

## Project structure

```
scripts/generate_data.py        synthetic landing-zone data
src/dublincart/spark.py         SparkSession (Delta config) and table read/write helpers
src/dublincart/bronze.py        raw ingestion with lineage metadata
src/dublincart/silver.py        cleaning, typing, de-duplication, exploding nested items
src/dublincart/gold.py          business aggregates
src/dublincart/governance.py    role policies, masking, audit log, verification
src/dublincart/pipeline.py      orchestration with dependencies, retries, timings, run log
src/dublincart/benchmark.py     latency benchmark with answer-equality checks
tests/test_lakehouse.py         6 tests
```

Tools: PySpark, Delta Lake, Spark SQL, Python, pytest.
