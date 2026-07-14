# Extract Layer

## What it does

`src/extract/ecom_extract.py` and `src/extract/saas_extract.py` each pull an
explicit, named set of columns from their source schema (`ecom` / `saas`) and
write them to a staging table in a local SQLite file (`warehouse/warehouse.db`).
`src/extract/__init__.py` (`run_all()`) runs both and returns a summary dict.

**A deviation from the milestone-2 design worth flagging explicitly:** source
credentials turned out to be strictly `SELECT`-only (verified: `CREATE` fails
in every schema, including `public`). There is nowhere in the source Postgres
instance to write a staging table. So staging lives in a local SQLite file
instead of a `staging` schema in Postgres — a stand-in for a real warehouse,
chosen for zero extra infra and full portability.

**Credentials are also independently scoped per source**, not shared: the
`ecom`-scoped role can only see the `ecom` schema, the `saas`-scoped role
only `saas` (confirmed directly — the saas credential gets `permission denied
for schema ecom`, SQLSTATE `42501`, when pointed at ecom tables).
`connect_source(source_name)` reads the matching credential set for
`"ecom"`/`"saas"` from `.env` rather than a single shared one, so each
extractor authenticates with its own least-privilege role.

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

Three custom exceptions, each raised with a specific message naming the
table/column/schema involved: `SourceUnavailableError` (connection retried 3x
with backoff, then raised — verified with a deliberately wrong password: three
logged retry warnings, then a clear exception, both sources marked `failed`
in the summary, no unhandled traceback), `SchemaDriftError` (source
column/table not found — verified by requesting a nonexistent column), and
`PermissionDeniedError` (SQLSTATE `42501`, credential lacks grants on the
schema/table requested).

The `PermissionDeniedError` case is the one an earlier version of this layer
got wrong: it used one shared credential for both extractors, so a scoped
saas-only credential run against ecom tables raised a raw, uncaught
`pg8000.DatabaseError` and crashed the whole run instead of degrading
gracefully. Fixed by (a) giving each source its own credential lookup so this
shouldn't happen in normal operation, and (b) mapping `42501` to
`PermissionDeniedError` regardless, so a credential/grant problem on one
source is still just another `ExtractError` the orchestrator catches. Verified
end-to-end by forcing `ecom_extract` to authenticate with the saas-scoped
credential (reproducing the original bug directly through `run_all()`, not
just at the connection level): the run now returns `partial_success` — `ecom`
marked `failed` with the `PermissionDeniedError` message, `saas` completes
normally — with no uncaught exception.

The orchestrator catches only these three expected types per source, logs
the failure, and continues to the other source rather than aborting the
whole run. Anything else (a bug in the extractor itself) is left to
propagate uncaught.
