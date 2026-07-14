"""Shared local warehouse connection, used by extract, transform, and load.

The warehouse is a single SQLite file: staging tables (written by src/extract)
and target tables (written by src/load) live side by side in it. WAL mode is
enabled so a reader on another connection always sees either the pre-write or
post-commit state of a table, never a partial write.

Foreign keys declared in src/load/ddl.py are for documentation only and are
NOT enforced (PRAGMA foreign_keys stays off): each target table is truncated
and reloaded independently (see src/load/loader.py), and enforcing FKs across
that sequence would reject the reload of a parent table (dim_customer) while
the previous run's child rows (fact_orders) still point at it.
"""

import sqlite3
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE_PATH = REPO_ROOT / "warehouse" / "warehouse.db"


def connect_warehouse():
    """Connect to the local SQLite warehouse, creating the file/dir if needed."""
    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(WAREHOUSE_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn
