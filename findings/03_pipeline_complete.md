# Pipeline Complete

## What it does, end to end

`python -m src.main` runs the full pipeline: `src/extract` pulls `ecom` and
`saas` into SQLite staging tables (each source using its own scoped
credential); `src/transform` reads staging and builds three target
DataFrames — `dim_customer` (one row per resolved identity, matched across
sources by normalized email), `fact_orders`, and `fact_subscription_events`;
`src/load` writes each target table atomically. Everything lands in one
local SQLite warehouse file (`warehouse/warehouse.db`) — the stand-in for a
real analytics warehouse, since the source credentials are read-only
everywhere (established in milestone 3).

## Run time

Measured cold-start (`rm -rf warehouse && python -m src.main`), several
runs: **4.4–6.1 seconds** total. Extract dominates (~3s, network-bound
against the Supabase-hosted source); transform and load together add well
under a second at these volumes (10K customers, 40K orders, ~2.5K SaaS
users/subscriptions). This is comfortably inside a nightly batch window —
faster than the 30-90s the brief sketches as typical, which tracks with how
small this dataset actually is.

## Atomicity

Verified directly, not just asserted: forced an `IntegrityError` mid-load
(duplicate primary key) against `fact_orders`, which already held 40,000
rows from a prior successful run. The transaction rolled back — the table
still held exactly its previous 40,000 rows afterward, with zero rows from
the failed attempt. Each target table is one `DELETE` + `INSERT` transaction
(`src/load/loader.py`); a reader on another connection sees either the
complete previous run or the complete new one, never a mix (SQLite WAL mode,
enabled in `src/warehouse.py`).

## Idempotency

Ran the full pipeline twice back-to-back against unchanged source data and
diffed every target table row-for-row (excluding the `loaded_at` stamp):
identical. `dim_customer`'s `unified_customer_id` is reassigned each run by
sorting resolved identities deterministically before numbering them, rather
than persisted — an accepted tradeoff of the full-reload design (per
milestone 2), not a stability guarantee across runs.

## What's monitored

Every extract table logs rows/duration; every load logs rows/duration; a
final summary line logs overall status (`success` / `partial_success` /
`failed`) and total duration. `docs/cron.md` covers the failure-notification
strategy: stdout/stderr go to a dated log file on success, and `main.py`
exits non-zero on anything but a clean success, which trips a stderr echo
that cron mails via `MAILTO` — no alerting infra beyond cron itself.

## Known gap

A bug caught during this milestone (not by the reviewer): an early version
of the matching tiebreaker in `dim_customer` *dropped* the losing row on a
duplicate email instead of demoting it to unmatched, silently deleting 189
legitimate customer/user identities and causing 693 orphaned fact rows.
Caught by cross-checking `fact_orders`/`fact_subscription_events` row counts
against their staging tables before considering this done.
