"""Load-layer orchestration: atomically writes every target DataFrame.

Tables are loaded in the order given by `target_frames` (dim_customer,
fact_orders, fact_subscription_events -- see src/transform/__init__.py),
so the fact tables' unified_customer_id always points at an already-loaded
dim_customer row.
"""

import logging

from src.load.ddl import TARGET_TABLES
from src.load.loader import atomic_load

logger = logging.getLogger(__name__)


def run_all(conn, target_frames):
    """Load every {table_name: DataFrame} pair. Returns a list of per-table
    load results ({"table", "rows", "duration_seconds"})."""
    results = []
    for table_name, df in target_frames.items():
        results.append(atomic_load(conn, table_name, df, TARGET_TABLES[table_name]))
    logger.info("load complete: %s", {r["table"]: r["rows"] for r in results})
    return results
