"""Builds fact_orders: one row per ecom.orders row, linked to dim_customer.

order_status is normalized to lowercase here -- the source has inconsistent
casing in the wild (delivered/DELIVERED/Shipped/SHIPPED all appear in
ecom.orders.status).
"""

import logging

import pandas as pd

logger = logging.getLogger(__name__)


def build_fact_orders(conn, dim_customer):
    orders = pd.read_sql_query("select * from stg_ecom_orders", conn).drop(columns="_extracted_at")
    orders["order_status"] = orders["status"].str.lower()

    lookup = dim_customer.loc[
        dim_customer["ecom_customer_id"].notna(), ["ecom_customer_id", "unified_customer_id"]
    ]
    merged = orders.merge(lookup, left_on="customer_id", right_on="ecom_customer_id", how="left")

    unmatched = merged["unified_customer_id"].isna().sum()
    if unmatched:
        logger.warning("fact_orders: %d orders have no matching dim_customer row", unmatched)

    fact = pd.DataFrame({
        "order_id": merged["order_id"],
        "unified_customer_id": merged["unified_customer_id"],
        "ecom_customer_id": merged["customer_id"],
        "order_number": merged["order_number"],
        "order_status": merged["order_status"],
        "payment_status": merged["payment_status"],
        "subtotal": merged["subtotal"],
        "discount": merged["discount"],
        "tax": merged["tax"],
        "shipping_fee": merged["shipping_fee"],
        "total": merged["total"],
        "order_created_at": merged["created_at"],
    })
    logger.info("fact_orders: %d rows", len(fact))
    return fact
