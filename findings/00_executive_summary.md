# Executive Summary

This end-to-end data engineering project delivers a nightly ETL pipeline that extracts e-commerce and SaaS source databases into a unified, clean SQLite warehouse. The implementation demonstrates code quality, reliability, and robust observability.

Here are the three primary takeaways from this project:

1. **High-Performance Nightly Ingestion**:
   The full pipeline runs end-to-end in **4.06 seconds**, well within the nightly batch window. It extracts and loads **10,000 customer records** and **40,000 orders** from the `ecom` schema, alongside **2,556 users**, **1,250 accounts**, and **2,113 subscriptions** from the `saas` schema. The ingestion is fully idempotent and transactional, using SQLite WAL mode to guarantee atomic writes.

2. **Cross-Source Identity Resolution**:
   By normalizing and matching customer email addresses across distinct sources, the pipeline resolves identities to create a single customer dimension. Out of **12,426 unified customer profiles** in `dim_customer`, the pipeline resolved **130 customer matches** across both schemas, leaving **9,870 ecom-only** and **2,426 saas-only** profiles. The integrity checks reveal a **0.0% orphan rate** in `fact_orders` and a **5.35% orphan rate** (113 subscriptions) in `fact_subscription_events`, indicating a small, acceptable historical gap in SaaS source data mapping.

3. **Automated Observability & Drift Detection**:
   The monitoring script ensures pipeline liveness and data correctness. It triggers a critical page-out alert if data freshness lags by more than **25 hours** or if the latest run status is `'failed'`. Correctness checks monitor relative data volume drift, triggering an alert if a table's row count drops by more than **20%** compared to the prior run, or if fact table orphan rates exceed **10%** (orders) or **15%** (subscriptions).
