"""Observability layer for the DE pipeline: health checks and drift detection.

Can be run standalone with `python -m src.monitoring`.
Exits 0 if all health checks pass, and 1 if any critical checks fail.
"""

import sqlite3
import sys
import time
from datetime import datetime, timezone
import logging
from src.warehouse import connect_warehouse

logger = logging.getLogger(__name__)


def get_current_row_count(conn, table_name):
    """Query the current row count of a table in the database."""
    try:
        cursor = conn.cursor()
        cursor.execute(f'select count(*) from "{table_name}"')
        return cursor.fetchone()[0]
    except sqlite3.OperationalError:
        return None


def get_orphan_info(conn, table_name, join_col="unified_customer_id"):
    """Query total rows and rows with a null/orphaned join key in a fact table."""
    try:
        cursor = conn.cursor()
        cursor.execute(f'select count(*), sum(case when "{join_col}" is null then 1 else 0 end) from "{table_name}"')
        total, null_count = cursor.fetchone()
        # handle case where table is empty
        null_count = null_count or 0
        return total, null_count
    except sqlite3.OperationalError:
        return 0, 0


def run_health_checks(conn):
    """Run all pipeline health checks. Returns a tuple (success, report_text, metrics).

    Critical thresholds:
      - Freshness: Alert if last successful run > 25 hours ago.
      - Drift: Alert if any key table drops in row count by > 20% compared to the prior run.
      - Zero Rows: Alert if any key table contains 0 rows.
      - Recent Failures: Alert if the last pipeline run failed.
      - Data Quality: Alert if fact_orders orphan rate > 10% or fact_subscription_events orphan rate > 15%.
    """
    report = []
    has_critical_failure = False

    report.append("=" * 70)
    report.append(f"PIPELINE OBSERVABILITY REPORT - UTC {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}")
    report.append("=" * 70)
    report.append("")

    # 1. Fetch metadata and check liveness / freshness
    cursor = conn.cursor()
    metadata_exists = True
    try:
        cursor.execute(
            """
            select run_timestamp, status, duration_seconds, 
                   dim_customer_rows, fact_orders_rows, fact_subscription_events_rows, 
                   error_message 
            from _pipeline_run_metadata 
            order by run_id desc limit 5
            """
        )
        recent_runs = cursor.fetchall()
    except sqlite3.OperationalError:
        metadata_exists = False
        recent_runs = []

    # Get last successful run details
    last_success_run = None
    if metadata_exists:
        cursor.execute(
            """
            select run_timestamp, status, duration_seconds, 
                   dim_customer_rows, fact_orders_rows, fact_subscription_events_rows
            from _pipeline_run_metadata 
            where status in ('success', 'partial_success')
            order by run_id desc limit 1
            """
        )
        last_success_run = cursor.fetchone()

    # Freshness Check
    report.append("--- [1/4] Liveness & Freshness ---")
    if not metadata_exists or not last_success_run:
        report.append("[FAIL] No successful runs recorded in pipeline metadata.")
        has_critical_failure = True
    else:
        ts_str, status, duration, _, _, _ = last_success_run
        try:
            # Parse ISO 8601 UTC timestamp
            last_run_dt = datetime.strptime(ts_str, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            now_dt = datetime.now(timezone.utc)
            hours_since = (now_dt - last_run_dt).total_seconds() / 3600.0
            
            if hours_since > 25.0:
                report.append(f"[FAIL] Pipeline is stale! Last successful run was {hours_since:.1f} hours ago (threshold: 25h).")
                report.append(f"       Last Run Completed: {ts_str} (Status: {status})")
                has_critical_failure = True
            else:
                report.append(f"[PASS] Pipeline is fresh. Last successful run was {hours_since:.1f} hours ago.")
                report.append(f"       Last Run Details: Completed: {ts_str} | Status: {status} | Duration: {duration:.2f}s")
        except Exception as e:
            report.append(f"[WARN] Error calculating freshness: {e}")

    report.append("")

    # 2. Row Count & Relative Drift Check
    report.append("--- [2/4] Row Counts & Drift Detection ---")
    key_tables = ["dim_customer", "fact_orders", "fact_subscription_events"]
    
    # We retrieve the prior successful run's row counts to compare
    prior_counts = {}
    if last_success_run:
        # last_success_run is: run_timestamp, status, duration_seconds, dim_customer_rows, fact_orders_rows, fact_subscription_events_rows
        prior_counts = {
            "dim_customer": last_success_run[3],
            "fact_orders": last_success_run[4],
            "fact_subscription_events": last_success_run[5]
        }

    for table in key_tables:
        current_count = get_current_row_count(conn, table)
        if current_count is None:
            report.append(f"[FAIL] Table '{table}' does not exist in the warehouse!")
            has_critical_failure = True
            continue

        prior_count = prior_counts.get(table)

        if current_count == 0:
            report.append(f"[FAIL] {table}: holds exactly 0 rows (Critical: Table is empty).")
            has_critical_failure = True
        elif prior_count is not None and prior_count > 0:
            pct_change = ((current_count - prior_count) / prior_count) * 100.0
            if pct_change <= -20.0:
                report.append(f"[FAIL] {table}: Row count dropped by {abs(pct_change):.1f}% from prior run ({prior_count} -> {current_count}) (threshold: -20%).")
                has_critical_failure = True
            elif abs(pct_change) > 0.0:
                report.append(f"[PASS] {table}: {current_count:,} rows (Prior: {prior_count:,} | Change: {pct_change:+.1f}%)")
            else:
                report.append(f"[PASS] {table}: {current_count:,} rows (Prior: {prior_count:,} | No change)")
        else:
            report.append(f"[PASS] {table}: {current_count:,} rows (First successful run reference)")

    report.append("")

    # 3. Data Quality & Orphan Rates
    report.append("--- [3/4] Data Quality & Orphan Rates ---")
    # check fact_orders orphans
    fo_total, fo_orphans = get_orphan_info(conn, "fact_orders")
    fo_orphan_rate = (fo_orphans / fo_total) if fo_total > 0 else 0.0
    
    if fo_orphan_rate > 0.10:
        report.append(f"[FAIL] fact_orders: {fo_orphans}/{fo_total} rows (or {fo_orphan_rate*100:.2f}%) lack a matching dim_customer identity (threshold: 10%).")
        has_critical_failure = True
    elif fo_orphan_rate > 0.01:
        report.append(f"[WARN] fact_orders: {fo_orphans}/{fo_total} rows (or {fo_orphan_rate*100:.2f}%) lack a matching dim_customer identity.")
    else:
        report.append(f"[PASS] fact_orders: {fo_orphans}/{fo_total} rows ({fo_orphan_rate*100:.2f}%) lack a matching dim_customer identity.")

    # check fact_subscription_events orphans
    fse_total, fse_orphans = get_orphan_info(conn, "fact_subscription_events")
    fse_orphan_rate = (fse_orphans / fse_total) if fse_total > 0 else 0.0
    
    if fse_orphan_rate > 0.15:
        report.append(f"[FAIL] fact_subscription_events: {fse_orphans}/{fse_total} rows (or {fse_orphan_rate*100:.2f}%) lack a matching dim_customer identity (threshold: 15%).")
        has_critical_failure = True
    elif fse_orphan_rate > 0.08:
        # Standard warning is > 8% (historical average is ~5.35%)
        report.append(f"[WARN] fact_subscription_events: {fse_orphans}/{fse_total} rows (or {fse_orphan_rate*100:.2f}%) lack a matching dim_customer identity.")
    else:
        report.append(f"[PASS] fact_subscription_events: {fse_orphans}/{fse_total} rows ({fse_orphan_rate*100:.2f}%) lack a matching dim_customer identity.")

    report.append("")

    # 4. Recent Run History Check
    report.append("--- [4/4] Recent Run History (Last 5 runs) ---")
    if not metadata_exists:
        report.append("[WARN] No pipeline run history table exists yet.")
    elif not recent_runs:
        report.append("[PASS] Pipeline metadata table exists but holds no run history.")
    else:
        # Check if the most recent run failed
        latest_status = recent_runs[0][1]
        latest_err = recent_runs[0][6]
        latest_ts = recent_runs[0][0]
        
        failures_count = sum(1 for r in recent_runs if r[1] == 'failed')
        
        if latest_status == 'failed':
            report.append(f"[FAIL] The most recent pipeline run ({latest_ts}) failed!")
            if latest_err:
                report.append(f"       Error Details: {latest_err}")
            has_critical_failure = True
        else:
            report.append(f"[PASS] The most recent pipeline run completed with status '{latest_status}'.")
            
        report.append(f"       Total failures in the last {len(recent_runs)} runs: {failures_count}/{len(recent_runs)}")

    report.append("")
    report.append("=" * 70)
    if has_critical_failure:
        report.append("STATUS: FAILURE - One or more critical health checks failed!")
    else:
        report.append("STATUS: SUCCESS - All health checks passed.")
    report.append("=" * 70)

    # Return results
    metrics = {
        "has_critical_failure": has_critical_failure,
        "dim_customer_rows": get_current_row_count(conn, "dim_customer"),
        "fact_orders_rows": get_current_row_count(conn, "fact_orders"),
        "fact_subscription_events_rows": get_current_row_count(conn, "fact_subscription_events"),
        "fact_orders_orphan_rate": fo_orphan_rate,
        "fact_subscription_events_orphan_rate": fse_orphan_rate,
        "recent_runs": len(recent_runs),
        "failures_in_recent_runs": sum(1 for r in recent_runs if r[1] == 'failed') if metadata_exists else 0
    }

    return (not has_critical_failure), "\n".join(report), metrics


def main():
    """CLI execution entrypoint for health checks."""
    try:
        conn = connect_warehouse()
    except Exception as e:
        print(f"CRITICAL: Failed to connect to the warehouse database: {e}", file=sys.stderr)
        sys.exit(1)

    try:
        success, report, _ = run_health_checks(conn)
        print(report)
        sys.exit(0 if success else 1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
