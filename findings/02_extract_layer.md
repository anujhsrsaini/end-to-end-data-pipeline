# Extract Layer

## What it does

`src/extract/ecom_extract.py` and `src/extract/saas_extract.py` each pull an
explicit, named set of columns from their source schema (`ecom` / `saas`) and
write them to a staging table in a local SQLite file (`warehouse/warehouse.db`).
`src/extract/__init__.py` (`run_all()`) runs both and returns a summary dict.

**A deviation from the milestone-2 design worth flagging explicitly:** the
provided source credential turned out to be strictly `SELECT`-only across the
entire source database (verified: `CREATE` fails in every schema, including
`public`). There is nowhere in the source Postgres instance to write a staging
table. So staging lives in a local SQLite file instead of a `staging` schema
in Postgres. This is a stand-in for a real warehouse, chosen for zero extra
infra and full portability — anyone can run this with just Python, no server
to stand up.

## Idempotency

Full reload, not incremental — per the milestone-2 design doc, table sizes
(10K-40K rows) make this cheap and it keeps re-runs trivially safe. Each
table's load is one SQLite transaction: `DELETE FROM staging_table` followed
by the fresh `INSERT`s. If the insert fails partway, the transaction rolls
back — the delete is undone too, so the table is left exactly as it was
before the run, never half-written. Verified by running the extract twice in
a row: row counts in every staging table stayed identical (10000 / 40000 /
2556 / 1250 / 2113), matching `SELECT COUNT(*)` on the corresponding source
tables exactly.

## Logging

Every table extract logs the source table, staging table, row count, and
duration (`extracted ecom.orders -> stg_ecom_orders: 40000 rows in 1.18s`).
Zero-row extracts are flagged as a warning rather than passed through
silently. The orchestrator logs one final summary line per run: overall
status, total duration, and per-source status.

## What triggers failure

Two custom exceptions, both raised with a specific message naming the table/
column involved: `SourceUnavailableError` (connection retried 3x with
backoff, then raised) and `SchemaDriftError` (source column/table not found —
tested by requesting a nonexistent column, confirmed it raises immediately
rather than silently dropping the column). The orchestrator catches only
these two expected types per source, logs the failure, and continues to the
other source rather than aborting the whole run. Anything else (a bug in the
extractor itself) is left to propagate uncaught — verified the credential-
failure path directly: a wrong password produces three logged retry
warnings, then a clear `SourceUnavailableError`, with both sources correctly
marked `failed` in the summary and no unhandled traceback.
