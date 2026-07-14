"""SQLite DDL for the target tables.

This mirrors docs/target_schema.sql (written for a real Postgres warehouse)
but adapted for SQLite: no schemas, no GENERATED ALWAYS AS IDENTITY (loaders
assign unified_customer_id themselves in src/transform), CHECK/UNIQUE/FK
syntax kept where SQLite supports it.

Foreign keys here are declarative documentation only -- PRAGMA foreign_keys
is deliberately left off (see src/warehouse.py) because each table is
truncated and reloaded independently.
"""

DIM_CUSTOMER_DDL = """
create table if not exists dim_customer (
    unified_customer_id integer primary key,
    ecom_customer_id integer,
    saas_user_id integer,
    saas_account_id integer,
    match_key text,
    match_method text not null
        check (match_method in ('exact_email', 'normalized_email', 'ecom_only', 'saas_only')),
    first_name text,
    last_name text,
    primary_email text,
    country text,
    is_ecom_customer integer not null,
    is_saas_customer integer not null,
    first_seen_ecom_at text,
    first_seen_saas_at text,
    loaded_at text not null,
    check (ecom_customer_id is not null or saas_user_id is not null)
)
"""

FACT_ORDERS_DDL = """
create table if not exists fact_orders (
    order_id integer primary key,
    unified_customer_id integer references dim_customer (unified_customer_id),
    ecom_customer_id integer not null,
    order_number text not null,
    order_status text not null,
    payment_status text not null,
    subtotal real not null,
    discount real not null default 0,
    tax real not null default 0,
    shipping_fee real not null default 0,
    total real not null,
    order_created_at text not null,
    loaded_at text not null
)
"""

FACT_SUBSCRIPTION_EVENTS_DDL = """
create table if not exists fact_subscription_events (
    subscription_id integer primary key,
    unified_customer_id integer references dim_customer (unified_customer_id),
    saas_user_id integer,
    saas_account_id integer,
    plan_name text,
    mrr real,
    status text not null,
    start_date text,
    end_date text,
    cancelled_at text,
    cancellation_reason text,
    seat_count integer,
    loaded_at text not null
)
"""

TARGET_TABLES = {
    "dim_customer": DIM_CUSTOMER_DDL,
    "fact_orders": FACT_ORDERS_DDL,
    "fact_subscription_events": FACT_SUBSCRIPTION_EVENTS_DDL,
}
