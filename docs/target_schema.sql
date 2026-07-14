-- Target schema for the unified customer pipeline.
-- Lives in its own schema so it's clearly separate from the raw `ecom`/`saas` sources.
create schema if not exists dw;

-- One row per resolved identity (an ecom customer, a saas user, or both).
-- Grain: identity, not source row -- an ecom-only shopper and a saas-only
-- account each get exactly one row here, with the other source's columns null.
create table dw.dim_unified_customer (
    unified_customer_id bigint generated always as identity primary key,

    -- source keys, nullable because a row may exist in only one source
    ecom_customer_id    bigint,
    saas_user_id         integer,
    saas_account_id      bigint,

    -- lower(trim(email)) used to join the two sources; null if the source
    -- row had no usable email at all
    match_key            text,
    match_method         text not null
        check (match_method in ('exact_email', 'normalized_email', 'ecom_only', 'saas_only')),

    -- denormalized for analyst convenience; sourced from whichever side matched,
    -- preferring ecom on conflict since it's the more complete profile
    first_name           text,
    last_name             text,
    primary_email         text,
    country               text,

    is_ecom_customer      boolean not null default false,
    is_saas_customer      boolean not null default false,

    first_seen_ecom_at    timestamptz,
    first_seen_saas_at    timestamptz,

    loaded_at             timestamptz not null default now(),

    -- a row must belong to at least one source
    check (ecom_customer_id is not null or saas_user_id is not null),
    -- natural key for idempotent upsert across nightly runs
    unique (ecom_customer_id, saas_user_id)
);

-- One row per ecom.orders row. Fact grain stays at source grain; cross-business
-- rollups happen by joining through unified_customer_id, not by pre-aggregating here.
create table dw.fct_ecom_orders (
    order_id             bigint primary key,
    unified_customer_id  bigint references dw.dim_unified_customer (unified_customer_id),
    ecom_customer_id     bigint not null,

    order_number         text not null,
    order_status         text not null,   -- normalized to lowercase on load
    payment_status       text not null,

    subtotal             numeric not null,
    discount             numeric not null default 0,
    tax                  numeric not null default 0,
    shipping_fee         numeric not null default 0,
    total                numeric not null,

    order_created_at     timestamptz not null,
    loaded_at            timestamptz not null default now()
);

create index on dw.fct_ecom_orders (unified_customer_id);
create index on dw.fct_ecom_orders (order_created_at);

-- One row per saas.subscriptions row.
create table dw.fct_saas_subscriptions (
    subscription_id       integer primary key,
    unified_customer_id   bigint references dw.dim_unified_customer (unified_customer_id),
    saas_user_id           integer,
    saas_account_id        bigint,

    plan_name              text,
    mrr                    numeric,
    status                 text not null,

    start_date             timestamptz,
    end_date               timestamptz,
    cancelled_at           timestamptz,
    cancellation_reason    text,

    loaded_at              timestamptz not null default now()
);

create index on dw.fct_saas_subscriptions (unified_customer_id);
create index on dw.fct_saas_subscriptions (start_date);

-- One row per nightly run; how the pipeline reports its own health so a
-- partial or failed run is visible without reading logs.
create table dw.pipeline_run_log (
    run_id             bigint generated always as identity primary key,
    started_at         timestamptz not null,
    finished_at         timestamptz,
    status              text not null
        check (status in ('running', 'success', 'partial_success', 'failed')),
    ecom_rows_loaded    integer,
    saas_rows_loaded     integer,
    match_collisions     integer,   -- duplicate match_keys seen this run, for drift tracking
    error_message        text
);
