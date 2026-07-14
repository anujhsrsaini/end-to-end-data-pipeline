# Nightly Analytical Data Pipeline: Identity Resolution ETL

An idempotent, nightly Python ETL pipeline that extracts raw data from two PostgreSQL source schemas (`ecom` and `saas`), resolves customer identities across them, and loads them atomically into a unified analytical target schema in a local SQLite warehouse.

---

## 1. Architecture Diagram

```
           +--------------------------+      +--------------------------+
           |    E-commerce Source     |      |       SaaS Source        |
           |  (PG Schema: `ecom.`)    |      |   (PG Schema: `saas.`)   |
           +------------+-------------+      +------------+-------------+
                        |                                 |
                        | pg8000 (least-privilege connection)
                        v                                 v
           +--------------------------+      +--------------------------+
           |   stg_ecom_customers     |      |     stg_saas_users       |
           |    stg_ecom_orders       |      |    stg_saas_accounts     |
           |                          |      |  stg_saas_subscriptions  |
           +------------+-------------+      +------------+-------------+
                        |                                 |
                        +----------------+----------------+
                                         |
                                         v [src/transform]
                            (Normalized Email Match Heuristic)
                                         |
                        +----------------+----------------+
                        |                |                |
                        v                v                v
           +------------------------+ +------------------+ +-------------------------+
           |     dim_customer       | |   fact_orders    | |fact_subscription_events |
           | (Unified Identities)   | |(Normalized Sales)| |  (SaaS Subscriptions)   |
           +------------+-----------+ +--------+---------+ +------------+------------+
                        |                      |                        |
                        +----------------------+------------------------+
                                               | (SQLite Transactional Write-Ahead Log)
                                               v
                                   [ warehouse/warehouse.db ]
```

---

## 2. Core Design Decisions

* **SQLite as Warehouse**: Source credentials are strictly read-only (`SELECT` only), meaning we cannot create staging schemas in the source Postgres database. A local SQLite database (`warehouse/warehouse.db`) serves as our analytical warehouse, offering zero infrastructure footprint and complete local portability.
* **Write-Ahead Logging (WAL)**: Enabled on SQLite so that any analyst queries running concurrently see either the complete pre-write state or the post-commit state of a table, never a partial load.
* **Full Reload Load Strategy**: Since data volumes are small (~10K customers, ~40K orders, ~2.5K SaaS subscriptions), a nightly full reload takes only **~4 seconds**. This keeps implementation simple, keeps transformations pure, and makes pipeline execution trivially idempotent without watermarking complexity.
* **Cron-based Orchestration**: The pipeline is triggered nightly via a simple crontab entry (detailed in [docs/cron.md](file:///home/anuj/Personal/DataBuoy-Projects-Testing/End%20to%20End%20Pipeline/docs/cron.md)). At our current scale, introducing Airflow or Prefect would solve scale and dependency problems we do not have.

---

## 3. Observability & Health Checks

The pipeline has a dedicated monitoring tool ([src/monitoring.py](file:///home/anuj/Personal/DataBuoy-Projects-Testing/End%20to%20End%20Pipeline/src/monitoring.py)) that distinguishes between:
1. **Liveness Checks**: Evaluates whether the pipeline is running as scheduled. It alerts if the latest successful execution occurred more than **25 hours ago** or if the last run status is `'failed'`.
2. **Correctness & Integrity Checks**: 
   * **Absolute Row Count**: Alerts if any target table contains `0` rows.
   * **Relative Volume Drift**: Compares current table row counts against the prior successful run. It triggers an alert if any table's row count drops by **> 20%** (indicative of extraction filters dropping data or API degradation).
   * **Data Quality (Orphan Rates)**: Measures the percentage of fact rows that reference a non-existent customer in `dim_customer`. Alerts are triggered if the orphan rate exceeds **10%** in `fact_orders` or **15%** in `fact_subscription_events`.

---

## 4. Runbook: Cold-Start Setup

Follow these steps to run the pipeline and monitoring suite from a fresh checkout:

### 1. Prerequisites
Ensure you have Python 3.10+ installed.

### 2. Environment Setup
Create a virtual environment and install dependencies:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Credentials Configuration
Create a `.env` file at the root of the project using the example format:
```bash
cp .env.example .env
```
Populate `.env` with the read-only PostgreSQL source credentials provided for the ecommerce and SaaS schemas.

### 4. Run the ETL Pipeline
To execute the ingestion, transformation, and load layers:
```bash
python -m src.main
```
* **Exit Code 0**: Means a clean success (all steps completed).
* **Exit Code 1**: Indicates a `failed` run (aborted extract) or a `partial_success` (one database was offline but others loaded).

### 5. Run Observability Health Checks
To run the monitoring suite standalone and print the status report:
```bash
python -m src.monitoring
```
* **Exit Code 0**: All checks passed.
* **Exit Code 1**: A critical check (stale run, >20% volume drop, or high orphan rate) failed.

---

## 5. Honesty Box: Production Gaps & Next Steps

This portfolio code represents a functional, lightweight, local-first ETL pipeline. In a production environment, the following gaps would need to be addressed:

1. **Alert Routing**: Currently, `src/monitoring.py` writes a report to stdout and exits non-zero, relying on Cron to email the administrator. In production, we would integrate this with PagerDuty or send structured JSON payloads to a Slack webhook channel for real-time alerting.
2. **Target Warehouse Migration**: SQLite is used for portability. A production version would target a cloud data warehouse (e.g., Snowflake or BigQuery) and utilize `dbt` to run modeling, schema validation, and SQL-based tests.
3. **Fuzzy Identity Resolution**: Matching is currently done using a deterministic exact/normalized email match heuristic. This misses matches where emails contain typos or customers use different emails for retail vs. SaaS. We would replace this with a probabilistic linkage tool (like the `dedupe` library) to run fuzzy name/email matching.
4. **Strict Schema Constraints**: SQLite doesn't enforce foreign keys or types strictly by default. In production, dim-to-fact relationships would be enforced by warehouse primary key checks and validated using data quality tests (e.g. `dbt test` or `Great Expectations`).
