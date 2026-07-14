"""Extracts saas source tables into the local staging warehouse.

Full reload, not incremental: saas.users (~2.5K), saas.accounts (~1.25K), and
saas.subscriptions (~2K) are all small enough that a nightly full re-select
is cheap (see docs/architecture.md).

The saas.legacy_* tables (legacy_subscriptions, legacy_companies, ...) are a
prior, differently-shaped schema and are intentionally excluded from v1 --
documented as a known gap in docs/architecture.md, not an oversight here.
"""

import logging

from src.extract.db import TableExtractResult, connect_source, connect_warehouse, extract_table

logger = logging.getLogger(__name__)

SOURCE_SCHEMA = "saas"

TABLES = [
    {
        "source_table": "users",
        "staging_table": "stg_saas_users",
        "columns": [
            "user_id",
            "email",
            "account_id",
            "signup_date",
            "plan_type",
            "is_active",
            "last_login_date",
        ],
    },
    {
        "source_table": "accounts",
        "staging_table": "stg_saas_accounts",
        "columns": [
            "account_id",
            "name",
            "account_type",
            "industry",
            "employee_count",
            "country",
            "signup_date",
            "acquisition_channel",
        ],
    },
    {
        "source_table": "subscriptions",
        "staging_table": "stg_saas_subscriptions",
        "columns": [
            "subscription_id",
            "user_id",
            "account_id",
            "plan",
            "start_date",
            "end_date",
            "mrr",
            "status",
            "cancelled_at",
            "cancellation_reason",
            "seat_count",
        ],
    },
]


def run(pg_conn=None, sqlite_conn=None):
    """Extract all saas tables. Returns a list of TableExtractResult.

    Opens its own connections if none are supplied (the orchestrator passes
    shared connections in; standalone use -- `python -m src.extract.saas_extract`
    -- opens and closes its own).
    """
    owns_pg_conn = pg_conn is None
    owns_sqlite_conn = sqlite_conn is None
    if owns_pg_conn:
        pg_conn = connect_source("saas")
    if owns_sqlite_conn:
        sqlite_conn = connect_warehouse()

    results: list[TableExtractResult] = []
    try:
        for table in TABLES:
            result = extract_table(
                pg_conn,
                sqlite_conn,
                source_schema=SOURCE_SCHEMA,
                source_table=table["source_table"],
                staging_table=table["staging_table"],
                columns=table["columns"],
            )
            results.append(result)
    finally:
        if owns_pg_conn:
            pg_conn.close()
        if owns_sqlite_conn:
            sqlite_conn.close()

    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run()
