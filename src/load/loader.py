"""Generic atomic loader, reused for every target table.

Each call is one SQLite transaction: DELETE the table's existing rows,
INSERT the fresh DataFrame, COMMIT. If anything fails partway (a bad value,
a dropped connection), the transaction rolls back and the table is left
exactly as it was before the call -- a consumer querying mid-load sees
either the complete previous run's data or the complete new run's data,
never a partial mix. This is the same delete-then-insert-in-one-transaction
pattern already used and verified in the extract layer's staging loads
(src/extract/db.py).

Atomicity here is per-table, not across all three target tables at once:
dim_customer, fact_orders, and fact_subscription_events are each their own
transaction. The orchestrator (src/main.py) loads dim_customer first so the
fact tables' unified_customer_id values always refer to an already-loaded
identity by the time they're written.
"""

import logging
import time

import pandas as pd

logger = logging.getLogger(__name__)


def _to_sqlite_value(value):
    """Coerce pandas/numpy scalar values into something sqlite3 can bind:
    NaN/NaT/None all become NULL, numpy scalars become native Python types.
    """
    if pd.isna(value):
        return None
    if hasattr(value, "item"):  # numpy scalar (int64, float64, bool_, ...)
        return value.item()
    return value


def atomic_load(conn, table_name, df, ddl):
    """Replace the full contents of `table_name` with `df`, atomically.

    `ddl` is a CREATE TABLE IF NOT EXISTS statement -- executed every call,
    a no-op after the first run. Stamps a `loaded_at` column (UTC, ISO 8601)
    onto the data at load time, same as the extract layer's `_extracted_at`.
    """
    started = time.monotonic()
    df = df.copy()
    df["loaded_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    columns = list(df.columns)
    col_list = ", ".join(f'"{c}"' for c in columns)
    placeholders = ", ".join("?" for _ in columns)
    rows = [
        tuple(_to_sqlite_value(v) for v in row)
        for row in df.itertuples(index=False, name=None)
    ]

    with conn:  # commits on success, rolls back on exception
        conn.execute(ddl)
        conn.execute(f'delete from "{table_name}"')
        if rows:
            conn.executemany(
                f'insert into "{table_name}" ({col_list}) values ({placeholders})',
                rows,
            )

    duration = time.monotonic() - started
    logger.info("loaded %s: %d rows in %.2fs", table_name, len(rows), duration)
    return {"table": table_name, "rows": len(rows), "duration_seconds": duration}
