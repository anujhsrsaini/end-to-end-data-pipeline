# Milestone 4: Monitoring Plan

This plan establishes the observability strategy for the nightly ETL data pipeline, distinguishing between **liveness** failures (whether the pipeline ran at all) and **correctness** failures (whether the data written is complete, accurate, and consistent).

---

## 1. What is Monitored

The observability layer is implemented in [src/monitoring.py](file:///home/anuj/Personal/DataBuoy-Projects-Testing/End%20to%20End%20Pipeline/src/monitoring.py) and queries both the target warehouse tables and execution logs stored in `_pipeline_run_metadata`.

1. **Liveness & Freshness**: Monitors if the pipeline is running as scheduled. It extracts the timestamp of the latest successful load and compares it to the current time.
2. **Volume Drift**: Measures total rows written to `dim_customer`, `fact_orders`, and `fact_subscription_events`. It evaluates changes relative to the prior successful run to detect data drops.
3. **Data Quality (Orphan Rates)**: Tracks the percentage of fact rows that reference a non-existent customer in `dim_customer` (orphans). This is a critical check for integrity under a full-reload architecture.
4. **Execution Status**: Tracks consecutive and recent job failures.

---

## 2. Alert Triggers and Thresholds

Alerts are divided into **Critical** (page on-call immediately, exits non-zero) and **Warning** (log warning, notify via Slack/email next business morning, exits zero).

| Metric | Target / Scope | Alert Threshold | Severity | Alert Trigger |
| :--- | :--- | :--- | :--- | :--- |
| **Freshness** | All Target Tables | > 25 hours since last successful run | Critical | Pipeline cron failed, hung, or was skipped |
| **Run Status** | Overall | Latest run status is `'failed'` | Critical | Exception raised during extraction, transform, or load |
| **Volume (Absolute)** | Key Tables | Row count = 0 | Critical | Source tables truncated or extract failed to read rows |
| **Volume Drift** | Key Tables | Row count drop > 20% compared to prior run | Critical | Source API/DB issue, ingestion query bug, or filter error |
| **Orphan Rate** | `fact_orders` | Null `unified_customer_id` rate > 10% | Critical | Identity resolution bug or mismatch in Customer IDs |
| **Orphan Rate** | `fact_subscription_events` | Null `unified_customer_id` rate > 15% | Critical | Identity resolution bug or mismatch in SaaS User/Account IDs |
| **Orphan Rate** | `fact_subscription_events` | Null `unified_customer_id` rate > 8% | Warning | Slight drift in SaaS source matching (standard is ~5.35%) |
| **Failure Rate** | Overall | > 2 failures in last 5 runs | Warning | Transient source network or credential issues |

---

## 3. On-Call Response Runbook

When a critical alert is triggered, the on-call engineer should follow these steps:

### Case A: Pipeline Stale / Freshness Failure (Liveness)
1. **Check execution environment**: Verify if the server hosting the cron job is online and healthy.
2. **Review cron logs**: Inspect `/home/anuj/Personal/DataBuoy-Projects-Testing/End to End Pipeline/logs/` for the latest dated log. Check if the pipeline exited with a Python traceback.
3. **Verify source connectivity**: Check if the Supabase Postgres instance or SaaS API is down. Run a manual ping or verify credentials in `.env`.

### Case B: Volume Drift (Correctness)
1. **Locate the drop**: Identify which table (`dim_customer`, `fact_orders`, or `fact_subscription_events`) suffered the drop.
2. **Inspect source vs staging**: Query the Postgres source tables using `psql` to see if row counts dropped at the source itself (legitimate business event, e.g., schema migration) or if rows were filtered out during extraction.
3. **Roll back if necessary**: Since SQLite uses WAL mode and the load is transactional, the warehouse holds the last successful run's data. Do not force-run the pipeline until the root cause is resolved.

### Case C: Orphan Rate Spike (Integrity)
1. **Identify unmatched keys**: Run a query in SQLite to extract the primary emails and IDs of orphans in `fact_subscription_events`.
2. **Audit Identity Resolution**: Check `src/transform/dim_customer.py` to see if the matching logic (exact email vs normalized email) failed to map keys due to a new character encoding or schema change in source tables.
