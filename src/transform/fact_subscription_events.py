"""Builds fact_subscription_events: one row per saas.subscriptions row,
linked to dim_customer via the saas user id.

Naming note: the extract scope (src/extract/saas_extract.py) pulls
subscription *records* -- each with its own lifecycle fields (start/end/
cancelled/status) -- not a separate raw subscription-event log
(saas.subscription_events isn't extracted). So the grain here is "one row
per subscription," and this table is what carries subscription activity into
the unified view.

plan_name is normalized to lowercase for the same reason order_status is in
fact_orders -- the source mixes casing ("pro" / "Pro").

113 of 2,113 subscriptions have a null user_id (they're account-level, not
tied to a specific saas.users row -- each still has an account_id). Those
rows load with unified_customer_id = NULL rather than being dropped; this is
expected, not a join bug.
"""

import logging

import pandas as pd

logger = logging.getLogger(__name__)


def build_fact_subscription_events(conn, dim_customer):
    subs = pd.read_sql_query("select * from stg_saas_subscriptions", conn).drop(columns="_extracted_at")
    subs["plan_name"] = subs["plan"].str.lower()

    lookup = dim_customer.loc[
        dim_customer["saas_user_id"].notna(), ["saas_user_id", "unified_customer_id"]
    ]
    merged = subs.merge(lookup, left_on="user_id", right_on="saas_user_id", how="left")

    unmatched = merged["unified_customer_id"].isna().sum()
    if unmatched:
        logger.warning(
            "fact_subscription_events: %d subscriptions have no matching dim_customer row",
            unmatched,
        )

    fact = pd.DataFrame({
        "subscription_id": merged["subscription_id"],
        "unified_customer_id": merged["unified_customer_id"],
        "saas_user_id": merged["user_id"],
        "saas_account_id": merged["account_id"],
        "plan_name": merged["plan_name"],
        "mrr": merged["mrr"],
        "status": merged["status"],
        "start_date": merged["start_date"],
        "end_date": merged["end_date"],
        "cancelled_at": merged["cancelled_at"],
        "cancellation_reason": merged["cancellation_reason"],
        "seat_count": merged["seat_count"],
    })
    logger.info("fact_subscription_events: %d rows", len(fact))
    return fact
