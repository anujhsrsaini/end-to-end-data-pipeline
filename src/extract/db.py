"""Shared connection helpers, exceptions, and the generic table-extract routine
used by both source extractors.

The source credential (.env) is read-only Postgres, so the warehouse/staging
store is a local SQLite file rather than a schema in the source database.
"""

import datetime
import decimal
import logging
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path

import pg8000.dbapi as pg8000

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = REPO_ROOT / ".env"
WAREHOUSE_PATH = REPO_ROOT / "warehouse" / "warehouse.db"

CONNECT_RETRIES = 3
CONNECT_BACKOFF_SECONDS = 2

# Postgres error codes that mean "the thing we asked for doesn't exist" --
# i.e. the source schema has drifted since this extractor was written.
_SCHEMA_DRIFT_PGCODES = {"42703", "42P01"}  # undefined_column, undefined_table


class ExtractError(Exception):
    """Base class for expected, handled extract-layer failures."""


class SourceUnavailableError(ExtractError):
    """The source Postgres database could not be reached after retries."""


class SchemaDriftError(ExtractError):
    """A source table/column no longer matches what the extractor expects."""


@dataclass
class TableExtractResult:
    source_schema: str
    source_table: str
    staging_table: str
    rows: int
    duration_seconds: float
    warnings: list = field(default_factory=list)


def _read_env_file(path=ENV_PATH):
    if not path.exists():
        raise SourceUnavailableError(f"Missing credentials file: {path}")
    env = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip()
    required = {"Host", "Port", "Database", "Username", "Password"}
    missing = required - env.keys()
    if missing:
        raise SourceUnavailableError(f"{path} is missing required keys: {sorted(missing)}")
    return env


def connect_source():
    """Connect to the source Postgres database, retrying transient failures.

    Raises SourceUnavailableError (not the raw driver exception) once retries
    are exhausted, so callers get one clear, expected exception type.
    """
    env = _read_env_file()
    last_error = None
    for attempt in range(1, CONNECT_RETRIES + 1):
        try:
            return pg8000.connect(
                host=env["Host"],
                port=int(env["Port"]),
                database=env["Database"],
                user=env["Username"],
                password=env["Password"],
                ssl_context=True,
                timeout=10,
            )
        except Exception as exc:  # noqa: broad exception is normalized below
            last_error = exc
            logger.warning(
                "source connection attempt %d/%d failed: %s", attempt, CONNECT_RETRIES, exc
            )
            if attempt < CONNECT_RETRIES:
                time.sleep(CONNECT_BACKOFF_SECONDS * attempt)
    raise SourceUnavailableError(
        f"Could not connect to source database after {CONNECT_RETRIES} attempts: {last_error}"
    ) from last_error


def connect_warehouse():
    """Connect to the local SQLite staging warehouse, creating it if needed."""
    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(WAREHOUSE_PATH)


def _to_sqlite_value(value):
    """Coerce Postgres driver types that sqlite3 can't bind directly.

    pg8000 returns Decimal for numeric columns and datetime.date/datetime for
    date/timestamp columns; sqlite3 has no default adapter for Decimal and we
    don't want to depend on Python's (deprecated) implicit date adapters.
    """
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    return value


def _pg_error_code(exc):
    # pg8000 DatabaseError args[0] is a dict of Postgres error fields; 'C' is the SQLSTATE code.
    if exc.args and isinstance(exc.args[0], dict):
        return exc.args[0].get("C")
    return None


def extract_table(pg_conn, sqlite_conn, *, source_schema, source_table, staging_table, columns):
    """Extract one source table into one staging table.

    Idempotent: staging is rebuilt inside a single SQLite transaction (DELETE
    then INSERT, or CREATE if the table doesn't exist yet). If the INSERT
    fails partway, the transaction rolls back and the table is left exactly
    as it was before this call -- either fully refreshed or untouched, never
    half-written.

    Raises SchemaDriftError if the source table/columns don't exist as
    expected. Any other database error is left to propagate unchanged.
    """
    started = time.monotonic()
    column_list = ", ".join(columns)
    cur = pg_conn.cursor()
    try:
        cur.execute(f"select {column_list} from {source_schema}.{source_table};")
        rows = cur.fetchall()
    except pg8000.DatabaseError as exc:
        if _pg_error_code(exc) in _SCHEMA_DRIFT_PGCODES:
            raise SchemaDriftError(
                f"{source_schema}.{source_table}: expected columns {columns} were not found "
                f"in the source -- table or column may have been renamed/dropped. ({exc})"
            ) from exc
        raise

    warnings = []
    if not rows:
        warnings.append(f"{source_schema}.{source_table} returned 0 rows")

    col_defs = ", ".join(f'"{c}"' for c in columns)
    placeholders = ", ".join("?" for _ in columns)

    with sqlite_conn:  # commits on success, rolls back on exception
        sqlite_conn.execute(
            f'create table if not exists "{staging_table}" ({col_defs}, "_extracted_at" text not null)'
        )
        sqlite_conn.execute(f'delete from "{staging_table}"')
        if rows:
            extracted_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            sqlite_conn.executemany(
                f'insert into "{staging_table}" ({col_defs}, "_extracted_at") '
                f'values ({placeholders}, ?)',
                [
                    tuple(_to_sqlite_value(v) for v in row) + (extracted_at,)
                    for row in rows
                ],
            )

    duration = time.monotonic() - started
    logger.info(
        "extracted %s.%s -> %s: %d rows in %.2fs%s",
        source_schema,
        source_table,
        staging_table,
        len(rows),
        duration,
        f" (warnings: {warnings})" if warnings else "",
    )
    return TableExtractResult(
        source_schema=source_schema,
        source_table=source_table,
        staging_table=staging_table,
        rows=len(rows),
        duration_seconds=duration,
        warnings=warnings,
    )
