"""Extracts ecom source tables into the local staging warehouse.

Full reload, not incremental: ecom.customers (~10K rows) and ecom.orders
(~40K rows) are both small enough that a nightly full re-select is cheap,
and full reload keeps idempotency trivial (see docs/architecture.md).

Column lists are explicit and scoped to what the unified-customer view
needs -- not a mirror of every column in the source table. This also means
a renamed/dropped column raises SchemaDriftError immediately instead of
silently narrowing the result set.
"""

import logging

from src.extract.db import TableExtractResult, connect_source, connect_warehouse, extract_table

logger = logging.getLogger(__name__)

SOURCE_SCHEMA = "ecom"

TABLES = [
    {
        "source_table": "customers",
        "staging_table": "stg_ecom_customers",
        "columns": [
            "customer_id",
            "created_at",
            "first_name",
            "last_name",
            "primary_email",
            "country",
            "state",
            "city",
            "lifecycle_stage",
            "acquisition_channel",
        ],
    },
    {
        "source_table": "orders",
        "staging_table": "stg_ecom_orders",
        "columns": [
            "order_id",
            "order_number",
            "customer_id",
            "created_at",
            "status",
            "payment_status",
            "subtotal",
            "discount",
            "tax",
            "shipping_fee",
            "total",
        ],
    },
]


def run(pg_conn=None, sqlite_conn=None):
    """Extract all ecom tables. Returns a list of TableExtractResult.

    Opens its own connections if none are supplied (the orchestrator passes
    shared connections in; standalone use -- `python -m src.extract.ecom_extract`
    -- opens and closes its own).
    """
    owns_pg_conn = pg_conn is None
    owns_sqlite_conn = sqlite_conn is None
    if owns_pg_conn:
        pg_conn = connect_source("ecom")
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
