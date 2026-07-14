"""Shared connection helpers, exceptions, and the generic table-extract routine
used by both source extractors.

Source credentials (.env) are read-only Postgres and independently scoped
per source: the `ecom`-scoped role can only see the `ecom` schema, the
`saas`-scoped role only `saas`. Since neither can write anywhere, the
warehouse/staging store is a local SQLite file rather than a schema in the
source database.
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

# Each source is authenticated independently -- the ecom-scoped role can only
# see the ecom schema, the saas-scoped role only saas. `database` is shared
# (both roles live in the same Postgres instance) so it isn't duplicated
# under the SaaS_* prefix in .env.
_SOURCE_ENV_KEYS = {
    "ecom": {"host": "Host", "port": "Port", "database": "Database",
              "user": "Username", "password": "Password"},
    "saas": {"host": "SaaS_Host", "port": "SaaS_DB_Port", "database": "Database",
              "user": "SaaS_DB_Username", "password": "SaaS_DB_Password"},
}

# Postgres error codes that mean "the thing we asked for doesn't exist" --
# i.e. the source schema has drifted since this extractor was written.
_SCHEMA_DRIFT_PGCODES = {"42703", "42P01"}  # undefined_column, undefined_table

# "the credential we're using isn't allowed to see this" -- distinct from
# schema drift (the object exists, this role just can't read it).
_PERMISSION_DENIED_PGCODES = {"42501"}  # insufficient_privilege


class ExtractError(Exception):
    """Base class for expected, handled extract-layer failures."""


class SourceUnavailableError(ExtractError):
    """The source Postgres database could not be reached after retries."""


class SchemaDriftError(ExtractError):
    """A source table/column no longer matches what the extractor expects."""


class PermissionDeniedError(ExtractError):
    """The credential in use doesn't have grants on the schema/table requested.

    Distinct from SchemaDriftError: the object exists, this role just isn't
    allowed to read it -- e.g. a saas-scoped credential used against the
    ecom schema (SQLSTATE 42501, insufficient_privilege).
    """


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
    return env


def _source_credentials(source_name, env):
    try:
        key_map = _SOURCE_ENV_KEYS[source_name]
    except KeyError:
        raise SourceUnavailableError(
            f"Unknown source {source_name!r}; expected one of {sorted(_SOURCE_ENV_KEYS)}"
        ) from None

    missing = [env_key for env_key in key_map.values() if env_key not in env]
    if missing:
        raise SourceUnavailableError(
            f"{ENV_PATH} is missing required keys for source {source_name!r}: {sorted(missing)}"
        )
    return {field: env[env_key] for field, env_key in key_map.items()}


def connect_source(source_name):
    """Connect to a source Postgres schema using that source's own scoped
    credential, retrying transient failures.

    `source_name` is "ecom" or "saas" -- each authenticates with its own
    least-privilege role, so a saas-scoped credential can't be used to read
    ecom tables (and vice versa). Raises SourceUnavailableError (not the raw
    driver exception) once retries are exhausted, so callers get one clear,
    expected exception type.
    """
    creds = _source_credentials(source_name, _read_env_file())
    last_error = None
    for attempt in range(1, CONNECT_RETRIES + 1):
        try:
            return pg8000.connect(
                host=creds["host"],
                port=int(creds["port"]),
                database=creds["database"],
                user=creds["user"],
                password=creds["password"],
                ssl_context=True,
                timeout=10,
            )
        except Exception as exc:  # noqa: broad exception is normalized below
            last_error = exc
            logger.warning(
                "%s source connection attempt %d/%d failed: %s",
                source_name, attempt, CONNECT_RETRIES, exc,
            )
            if attempt < CONNECT_RETRIES:
                time.sleep(CONNECT_BACKOFF_SECONDS * attempt)
    raise SourceUnavailableError(
        f"Could not connect to {source_name} source database after "
        f"{CONNECT_RETRIES} attempts: {last_error}"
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
    expected, or PermissionDeniedError if the credential in use isn't
    granted access to the schema/table. Any other database error is left to
    propagate unchanged.
    """
    started = time.monotonic()
    column_list = ", ".join(columns)
    cur = pg_conn.cursor()
    try:
        cur.execute(f"select {column_list} from {source_schema}.{source_table};")
        rows = cur.fetchall()
    except pg8000.DatabaseError as exc:
        pgcode = _pg_error_code(exc)
        if pgcode in _SCHEMA_DRIFT_PGCODES:
            raise SchemaDriftError(
                f"{source_schema}.{source_table}: expected columns {columns} were not found "
                f"in the source -- table or column may have been renamed/dropped. ({exc})"
            ) from exc
        if pgcode in _PERMISSION_DENIED_PGCODES:
            raise PermissionDeniedError(
                f"{source_schema}.{source_table}: the credential in use is not granted "
                f"access to this schema/table. ({exc})"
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
