# Architecture: Unified Customer Pipeline

## Problem

Ecommerce data lives in the `ecom` Postgres schema; SaaS subscription data lives in
`saas`. Analytics currently joins them by hand for every question that spans both
businesses ("which SaaS accounts also buy on the storefront?", "total revenue per
customer across both lines"). This pipeline runs nightly and materializes a unified
view so that join no longer has to happen ad hoc.

## Sources

**`ecom`** — 10,000 rows in `customers` (name, `primary_email`, country, signup
metadata), 40,000 in `orders` (status, subtotal/discount/tax/shipping/total,
`payment_status`, `created_at`), 82,000 in `order_items`, plus `refunds` and
`return_requests`. Orders reference `customers.customer_id`; there is no
foreign-key constraint enforced at the database level, and `order_items` has no
`order_created_at` of its own, so item-level facts must be joined through `orders`.

**`saas`** — 1,250 `accounts`, 2,556 `users` (each with `email` and an
`account_id`), 2,113 `subscriptions` (plan, `mrr`, status, start/end/cancelled
dates), 4,200 `invoices`, and 53,500 `events`. There is also a `legacy_*` family
(`legacy_subscriptions`, `legacy_companies`, `legacy_events`, `legacy_invoices`)
left over from a prior schema — different column names (`company_id` vs.
`account_id`), different types (`character varying`/`date` vs. `text`/`timestamptz`).
v1 excludes the legacy tables entirely; they're a backfill problem, not a nightly-load
problem.

Neither schema has `updated_at` columns on the tables we care about (an
exception, `ecom.consents`, is irrelevant here), so change detection has to rely on
`created_at`/`occurred_at` watermarks, not "modified since."

## Target schema (see `docs/target_schema.sql`)

Three tables, one hub and two facts:

- **`dw.dim_unified_customer`** — one row per resolved identity. Carries both
  source keys (`ecom_customer_id`, `saas_user_id`, `saas_account_id`, nullable),
  the match method, and denormalized name/email/country for convenience.
- **`dw.fct_ecom_orders`** — one row per `ecom.orders` row, linked to
  `unified_customer_id`.
- **`dw.fct_saas_subscriptions`** — one row per `saas.subscriptions` row, linked
  to `unified_customer_id`.

Grain is customer-per-identity, not customer-per-source: an ecom-only shopper gets
one row with `saas_*` fields null, and vice versa. This keeps the two fact tables
simple (they stay at their natural source grain) while the hub table is where
cross-business questions get answered, via a single join instead of two.

## Transformations

1. **Match key.** `match_key = lower(trim(email))` computed on both
   `ecom.customers.primary_email` and `saas.users.email`.
2. **Identity resolution.** Full outer join `ecom.customers` to `saas.users` on
   `match_key`. Checked against real data: exact string match finds 100 pairs;
   normalizing case/whitespace finds 30 more (130 of 10,000 ecom customers, 5%,
   have any SaaS presence). This is a *heuristic*, not entity resolution — no name
   fuzzy-matching, no phone fallback. It will produce false negatives (same person,
   different email) and, since `primary_email` is not unique in `ecom.customers`
   (9 collisions) nor `email` in `saas.users` (22 collisions), occasional fan-out
   on the match. Documented and accepted for v1.
3. **Row assembly.** Matched pairs get `match_method='exact_email'` or
   `'normalized_email'`; unmatched ecom rows get `'ecom_only'`; unmatched saas
   rows get `'saas_only'`.
4. **Fact normalization.** `ecom.orders.status` has inconsistent casing in the
   source (`delivered`/`DELIVERED`/`Shipped`/`SHIPPED` all appear) — normalized to
   lowercase on load.
5. **Load strategy.** `customers`, `users`, and `accounts` are small (≤10K rows)
   and reloaded in full each run. `orders` and `subscriptions` are extracted
   incrementally by `created_at`/`start_date` watermark, then upserted by natural
   key (`order_id`, `subscription_id`) so reruns are idempotent. All three target
   tables are written through a staging table and swapped in with one transaction
   per table, so a failed load never leaves partial data visible to analysts.

## Scheduling

A single Python script, run nightly via **cron** (e.g. 02:00 IST, after both
source databases' own nightly jobs finish). At current volumes (order of 100K
source rows, ~50K target rows) this runs in 2-3 minutes — cron plus structured
JSON logging to stdout is the honest architecture here; Airflow/dbt/Spark would be
solving a scale problem this pipeline doesn't have. A lockfile prevents overlapping
runs if one run is still going when the next is scheduled.

## Failure modes

- **Source unavailable.** Each source connection retries 3x with backoff. If
  `saas` is unreachable but `ecom` succeeds, the run loads `ecom`-derived tables,
  leaves `fct_saas_subscriptions` untouched (not blanked), and marks the run
  `partial_success` with an alert — better than a fully-failed pipeline or silently
  empty SaaS data.
- **Schema drift.** Extraction uses explicit column lists, never `SELECT *` — the
  `legacy_*` tables are a live example of a prior schema change. A dropped/renamed
  column raises a clear "undefined column" error naming the table, instead of
  silently shifting values across columns; that table's load aborts, others
  continue.
- **Partial/interrupted load.** Writes go to a staging table first; the swap into
  the target table is one transaction. A crash mid-load leaves yesterday's good
  data in place and the run marked `failed`, rather than a half-written table.
- **Duplicate match keys.** 9 ecom and 22 SaaS emails are non-unique. The join can
  fan out; a deterministic tiebreaker (lowest source id) picks one row per match
  key, and the collision count is logged every run so a jump in duplicates is
  visible rather than silently changing match rates.
- **Bad/future timestamps.** `saas.events.occurred_at` contains values into 2027.
  Watermarks are clamped to `now()` at extraction time so a bad row can't advance
  the high-water mark past real data and cause the next run to skip it.
