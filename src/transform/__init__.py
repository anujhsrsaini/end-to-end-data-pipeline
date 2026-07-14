"""Transform layer: reads staging tables, returns pandas DataFrames for each
target table. No writes happen here -- src/load owns writing to the
warehouse; these functions are pure reads-in, DataFrame-out.
"""

import logging

from src.transform.dim_customer import build_dim_customer
from src.transform.fact_orders import build_fact_orders
from src.transform.fact_subscription_events import build_fact_subscription_events

logger = logging.getLogger(__name__)


def run_all(conn):
    """Build every target DataFrame from the current staging tables.

    Returns an ordered dict-like mapping {table_name: DataFrame} -- dict
    insertion order is dim_customer, fact_orders, fact_subscription_events,
    which is also the order src/load must write them in (facts reference
    dim_customer's freshly-assigned unified_customer_id).
    """
    dim_customer = build_dim_customer(conn)
    fact_orders = build_fact_orders(conn, dim_customer)
    fact_subscription_events = build_fact_subscription_events(conn, dim_customer)
    return {
        "dim_customer": dim_customer,
        "fact_orders": fact_orders,
        "fact_subscription_events": fact_subscription_events,
    }
