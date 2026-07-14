"""Builds dim_customer: one row per resolved identity across ecom and saas.

Match key: lower(trim(email)). This is a heuristic, not entity resolution --
documented in docs/architecture.md. It will miss the same person under two
different emails, and it can fan out where an email isn't unique within a
source: 9 ecom.customers rows and 22 saas.users rows share an email with
another row in the same table. Those collisions are resolved with a fixed,
deterministic tiebreaker (lowest source id) so re-running against unchanged
staging data always reassigns the same identity to the same email.

Matching happens here, in pandas, rather than in SQL: staging is small
(10K/2.5K rows) and the tiebreaker + classification logic (exact vs.
normalized vs. single-source match) is easier to read and unit-test as a few
DataFrame operations than as a single SQL statement.

unified_customer_id is NOT a stable identity key across runs -- it's assigned
by sorting the resolved identities deterministically and numbering them, so
two consecutive runs against the same staging data produce byte-identical
output (see findings/03_pipeline_complete.md for the idempotency check this
enables), but the actual integer for a given person can change run to run.
That's an accepted tradeoff of the full-reload design (docs/architecture.md).
"""

import logging
import warnings

import pandas as pd

logger = logging.getLogger(__name__)


def _normalize_email(series):
    normalized = series.fillna("").str.strip().str.lower()
    return normalized.replace("", pd.NA)


def _resolve_join_key(df, id_column):
    """When a match_key is shared by more than one row in the same table,
    only the lowest-id_column row keeps it as a usable join key; the other
    rows get their match_key blanked out.

    This never drops a row -- every source record must still appear in
    dim_customer. Blanking the key just means that record becomes an
    unmatched (single-source) identity instead of being matched via an
    ambiguous, non-unique email. Note: pandas' merge treats NaN keys as
    *equal* to each other (unlike SQL NULL), so blanked/keyless rows are
    routed around the merge entirely in build_dim_customer rather than left
    in it -- otherwise every keyless row would cross-join every other one.

    Returns (df_with_resolved_key, collisions) where collisions counts the
    rows whose key was blanked this way.
    """
    df = df.copy()
    is_shared = df["match_key"].notna() & df["match_key"].duplicated(keep=False)
    if not is_shared.any():
        return df, 0

    winner_index = (
        df[is_shared].sort_values(id_column).drop_duplicates(subset="match_key", keep="first").index
    )
    loser_mask = is_shared & ~df.index.isin(winner_index)
    df.loc[loser_mask, "match_key"] = pd.NA
    return df, int(loser_mask.sum())


def _match_method(row):
    if row["_merge"] == "left_only":
        return "ecom_only"
    if row["_merge"] == "right_only":
        return "saas_only"
    if row["primary_email"] == row["email"]:
        return "exact_email"
    return "normalized_email"


_SIDE_COLUMNS = {
    "ecom": ["customer_id", "created_at", "first_name", "last_name", "primary_email", "country"],
    "saas": ["user_id", "account_id", "email", "signup_date"],
}


def _fill_missing_side_columns(df):
    """Rows that never entered the merge (single-source, no usable match_key)
    only carry their own side's columns. Add the other side's columns as NaN
    so every row -- merged or not -- has the same shape before dim assembly.
    """
    df = df.copy()
    for column in _SIDE_COLUMNS["ecom"] + _SIDE_COLUMNS["saas"]:
        if column not in df.columns:
            df[column] = pd.NA
    return df


def build_dim_customer(conn):
    ecom = pd.read_sql_query("select * from stg_ecom_customers", conn).drop(columns="_extracted_at")
    saas = pd.read_sql_query("select * from stg_saas_users", conn).drop(columns="_extracted_at")

    ecom["match_key"] = _normalize_email(ecom["primary_email"])
    saas["match_key"] = _normalize_email(saas["email"])

    ecom, ecom_collisions = _resolve_join_key(ecom, "customer_id")
    saas, saas_collisions = _resolve_join_key(saas, "user_id")
    if ecom_collisions or saas_collisions:
        logger.warning(
            "dim_customer: %d ecom rows and %d saas rows share an email with another row "
            "in the same table -- only the lowest-id row per email is eligible to match "
            "across sources; the rest still appear in dim_customer as single-source identities",
            ecom_collisions, saas_collisions,
        )

    # Split off rows with no usable key *before* merging. pandas treats NaN
    # keys as equal to each other in a merge, so joining the full tables
    # directly would cross-product every keyless row against every other
    # keyless row. Each *_keyed frame has at most one row per match_key
    # (guaranteed by _resolve_join_key), so joining just those is safe.
    ecom_keyed = ecom[ecom["match_key"].notna()]
    ecom_unkeyed = _fill_missing_side_columns(ecom[ecom["match_key"].isna()])
    saas_keyed = saas[saas["match_key"].notna()]
    saas_unkeyed = _fill_missing_side_columns(saas[saas["match_key"].isna()])

    merged = ecom_keyed.merge(
        saas_keyed, on="match_key", how="outer", suffixes=("", "_saas"), indicator=True
    )
    merged["match_method"] = merged.apply(_match_method, axis=1)

    ecom_unkeyed["match_method"] = "ecom_only"
    saas_unkeyed["match_method"] = "saas_only"

    # ecom_unkeyed/saas_unkeyed each have an entirely-NaN "other side" (e.g.
    # ecom rows have no account_id at all) -- pandas warns that a future
    # version may infer dtypes for those all-NA columns differently. The
    # concat result is correct today; this just silences that forward-looking
    # notice rather than a live bug.
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=FutureWarning)
        merged = pd.concat([merged, ecom_unkeyed, saas_unkeyed], ignore_index=True)

    dim = pd.DataFrame({
        "ecom_customer_id": merged["customer_id"],
        "saas_user_id": merged["user_id"],
        "saas_account_id": merged["account_id"],
        "match_key": merged["match_key"],
        "match_method": merged["match_method"],
        "first_name": merged["first_name"],
        "last_name": merged["last_name"],
        "primary_email": merged["primary_email"].combine_first(merged["email"]),
        "country": merged["country"],
        "is_ecom_customer": merged["customer_id"].notna(),
        "is_saas_customer": merged["user_id"].notna(),
        "first_seen_ecom_at": merged["created_at"],
        "first_seen_saas_at": merged["signup_date"],
    })

    # Deterministic ordering -> deterministic unified_customer_id: ecom-anchored
    # identities first (sorted by ecom_customer_id), then saas-only identities
    # (sorted by saas_user_id). Same staging data always yields the same ids.
    dim["_sort_group"] = dim["ecom_customer_id"].isna().astype(int)
    dim["_sort_key"] = dim["ecom_customer_id"].fillna(dim["saas_user_id"])
    dim = dim.sort_values(["_sort_group", "_sort_key"]).reset_index(drop=True)
    dim.insert(0, "unified_customer_id", dim.index + 1)
    dim = dim.drop(columns=["_sort_group", "_sort_key"])

    logger.info(
        "dim_customer: %d identities (%d matched, %d ecom_only, %d saas_only)",
        len(dim),
        (dim["match_method"].isin(["exact_email", "normalized_email"])).sum(),
        (dim["match_method"] == "ecom_only").sum(),
        (dim["match_method"] == "saas_only").sum(),
    )
    return dim
