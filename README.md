# Lakehouse Data Pipeline (PySpark + Delta Lake)

An end-to-end **medallion-architecture** data pipeline built with PySpark and Delta Lake on NYC Yellow Taxi trip data. It ingests raw files, validates and cleans them, builds analytics-ready tables, and runs automated data-quality checks. It runs locally and on Databricks serverless compute.

## Architecture

```mermaid
flowchart LR
    A[Raw Parquet files] --> B[Bronze: raw Delta + lineage]
    B --> C[Silver: cleaned and validated]
    B --> Q[Quarantine: rejected rows + reason]
    C --> D[Gold: hourly demand]
    C --> E[Gold: zone-daily metrics]
    C --> F[Quality checks]
    D --> F
    F --> G[(quality_log)]
    D --> H[SQL queries]
    E --> H
```

| Layer | Table | What happens |
|---|---|---|
| Bronze | `bronze_trips` | Raw files landed in Delta with `source_file` and `ingested_at` lineage columns. No rows dropped. |
| Silver | `silver_trips` | Renamed columns, validation rules, de-duplication, derived fields (duration, speed, tip %). Partitioned by month. |
| Silver | `silver_rejected_trips` | Rows that failed a rule, kept with a `reject_reason` so data loss is auditable. |
| Gold | `gold_hourly_demand` | Trips, average distance/duration, revenue and tip % per day and hour. |
| Gold | `gold_zone_daily` | Trips, revenue and average fare per pickup zone and day. |
| Ops | `quality_log` | Every check result from every run, appended over time. |

## Design decisions

- **Quarantine instead of silent drops.** Invalid rows go to a separate Delta table with a reason, so the cleaning logic can be audited and tuned.
- **Pure transformation functions.** `silver.clean()` takes a DataFrame and returns `(valid, rejected)`, which makes it unit-testable without touching storage.
- **Quality gate.** The pipeline fails loudly if any check fails, including a reconciliation check that gold trip totals match silver row counts.
- **Runs anywhere.** `spark_session.py` detects Databricks and otherwise builds a local Delta-enabled session.

## Dataset

NYC TLC Yellow Taxi trip records (Parquet), published by the NYC Taxi & Limousine Commission. Download one or more monthly files from the official TLC trip-record data page and place them in `data/raw/`. Raw data is git-ignored.

## Setup

Requirements: Python 3.10+, Java 11 or 17.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

The first run downloads the Delta Lake jars, so it needs an internet connection.

## Run

```bash
python -m src.run_pipeline                    # full pipeline
python -m src.run_pipeline --steps silver gold quality   # selected steps
python -m src.run_sql                         # run the analytics queries
python -m pytest                              # unit tests
```

## Running on Databricks

1. In Databricks, create a Git folder from this repository.
2. Open `notebooks/run_on_databricks.py`, attach serverless compute and run the first two cells. They create the schema and a volume called `raw`.
3. Upload the raw Parquet files to that volume.
4. Run the remaining cells. Each layer is saved as a Unity Catalog table.

## Project structure

```
src/
  config.py          paths and validation thresholds
  spark_session.py   local / Databricks session factory
  storage.py         Delta folders locally, Unity Catalog tables on Databricks
  bronze.py          raw ingestion
  silver.py          cleaning, validation, quarantine
  gold.py            aggregate tables
  quality_checks.py  automated checks + quality_log
  run_pipeline.py    pipeline entry point
  run_sql.py         runs sql/queries.sql
notebooks/run_on_databricks.py  Databricks entry point
sql/queries.sql      analytics queries on the gold layer
tests/test_silver.py unit tests for the cleaning logic
```

## Results

Run on 27 December 2026 on three months of real data (January to March 2024), locally with Spark 3.5.1 and Delta Lake 3.2.0 in WSL on a 4-core Ryzen 3 3200G with 3 GB of Spark driver memory. The full pipeline took 4 min 27 s.

The same three months were also run on Databricks serverless compute through `notebooks/run_on_databricks.py`. That run took 42 seconds and passed all 15 quality checks. Its rejection counts and gold row counts matched the local run, as did the hourly table's 8,447,354 trips and total revenue.

![Databricks run: 15 of 15 checks passed in 42 seconds](docs/databricks-run.png)

| Stage | Rows |
|---|---|
| Bronze (raw trips) | 9,554,778 |
| Silver (valid trips) | 8,447,354 (88.4%) |
| Quarantined | 1,107,423 (11.6%) |
| Duplicates removed | 1 |
| Gold: hourly demand | 2,185 |
| Gold: zone-daily metrics | 19,680 |

All 15 data-quality checks passed, and trip totals and revenue match across the silver table and both gold tables.

**Why rows were quarantined** (each row is counted under the first rule it fails)

| Reason | Rows |
|---|---|
| `bad_passenger_count` | 730,018 |
| `bad_distance` | 140,948 |
| `bad_fare` | 120,554 |
| `duration_too_short` | 109,524 |
| `duration_too_long` | 6,102 |
| `implausible_speed` | 268 |
| `pickup_out_of_range` | 9 |

**Known limitation:** 628,250 of the `bad_passenger_count` rows have no passenger count but pass every rule checked before it, so many are probably real trips. Gold trip and revenue totals are therefore likely too low.

**Sample of the gold table `gold_hourly_demand`** (18 January 2024, evening peak, from the Databricks run)

| Date | Hour | Trips | Avg distance (mi) | Avg duration (min) | Revenue ($) | Avg tip (%) |
|---|---|---|---|---|---|---|
| 2024-01-18 | 16:00 | 6,156 | 3.32 | 17.93 | 188,491.13 | 22.85 |
| 2024-01-18 | 17:00 | 7,036 | 2.76 | 15.94 | 197,263.63 | 24.1 |
| 2024-01-18 | 18:00 | 8,133 | 2.61 | 14.7 | 219,263.77 | 24.53 |
| 2024-01-18 | 19:00 | 6,784 | 2.93 | 13.84 | 188,009.83 | 24.54 |
| 2024-01-18 | 20:00 | 6,126 | 3.26 | 13.7 | 166,444.95 | 23.15 |

**Sample query output: busiest pickup hours**

| Hour | Trips |
|---|---|
| 18:00 | 609,185 |
| 17:00 | 588,127 |
| 16:00 | 542,485 |
| 19:00 | 535,261 |
| 15:00 | 531,968 |

## Roadmap

- [ ] Add a baseline model (for example trip-duration or demand prediction) tracked with MLflow
- [ ] Incremental loads with Delta `MERGE` instead of full overwrite
- [ ] Orchestrate with Databricks Workflows
- [ ] Dashboard on the gold tables
