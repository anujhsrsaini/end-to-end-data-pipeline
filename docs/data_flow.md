# Data Flow

Nightly, single Python process, cron-triggered. Each source is extracted and
staged independently so one source's failure doesn't block the other.

```mermaid
flowchart TB
    subgraph SRC_ECOM["ecom schema"]
        EC[customers 10K]
        EO[orders 40K]
    end

    subgraph SRC_SAAS["saas schema"]
        SU[users 2.5K]
        SA[accounts 1.25K]
        SS[subscriptions 2.1K]
    end

    EC --> STG_EC[stage: ecom_customers]
    EO --> STG_EO[stage: ecom_orders]
    SU --> STG_SU[stage: saas_users]
    SA --> STG_SA[stage: saas_accounts]
    SS --> STG_SS[stage: saas_subscriptions]

    STG_EC --> MATCH{{"match on\nlower(trim(email))"}}
    STG_SU --> MATCH

    MATCH -->|exact / normalized email match| HUB[dw.dim_unified_customer]
    MATCH -->|ecom row, no saas match| HUB
    MATCH -->|saas row, no ecom match| HUB

    STG_EO -->|normalize status casing| FCT_O[dw.fct_ecom_orders]
    STG_SS --> FCT_S[dw.fct_saas_subscriptions]
    STG_SA --> FCT_S

    HUB -.unified_customer_id.-> FCT_O
    HUB -.unified_customer_id.-> FCT_S

    STG_EC & STG_EO & STG_SU & STG_SA & STG_SS --> LOG[dw.pipeline_run_log]
```

## Sequence, in words

1. **Extract.** Connect to `ecom` and `saas` independently. Dimension-sized
   tables (`customers`, `users`, `accounts`) pull in full; fact tables
   (`orders`, `subscriptions`) pull incrementally by watermark
   (`created_at`/`start_date` > last successful run, clamped to `now()`).
   A connection failure on one source does not stop extraction of the other.
2. **Stage.** Each extract lands in its own staging table before anything is
   transformed — this is the recovery point if the run dies partway through.
3. **Match.** `ecom_customers` and `saas_users` are joined on
   `lower(trim(email))`. Three outcomes per row: matched (exact or
   normalized), ecom-only, saas-only. Duplicate match keys on either side are
   resolved by a fixed tiebreaker (lowest source id) and the collision count
   is recorded.
4. **Build hub.** Matched/unmatched rows are upserted into
   `dw.dim_unified_customer` keyed on `(ecom_customer_id, saas_user_id)`.
5. **Build facts.** `ecom_orders` (status normalized to lowercase) and
   `saas_subscriptions` are upserted into their fact tables, each carrying
   `unified_customer_id` looked up from the hub built in step 4.
6. **Swap.** Each target table is loaded via staging + one-transaction swap,
   so a mid-run failure leaves the previous night's data intact.
7. **Log.** One row written to `dw.pipeline_run_log` per run: status
   (`success` / `partial_success` / `failed`), row counts per source, match
   collision count, and error message if any.
