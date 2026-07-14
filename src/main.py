"""Top-level pipeline orchestrator: extract -> transform -> load, logged.

Run with `python -m src.main`. Exits 0 only on a clean full success; exits 1
on `partial_success` (one source degraded, see src/extract) or `failed`, so
a cron wrapper can alert on any non-zero exit without parsing log content
(see docs/cron.md).
"""

import logging
import sys
import time

from src.extract import run_all as run_extract
from src.load import run_all as run_load
from src.transform import run_all as run_transform
from src.warehouse import connect_warehouse

logger = logging.getLogger(__name__)


def log_run_metadata(conn, summary, error_message=None):
    """Create the metadata table if it doesn't exist and log the current run details."""
    ddl = """
    create table if not exists _pipeline_run_metadata (
        run_id integer primary key autoincrement,
        run_timestamp text not null,
        status text not null,
        duration_seconds real not null,
        ecom_extract_status text,
        saas_extract_status text,
        dim_customer_rows integer,
        fact_orders_rows integer,
        fact_subscription_events_rows integer,
        error_message text
    );
    """
    conn.execute(ddl)

    run_timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    status = summary.get("status", "failed")
    duration_seconds = summary.get("duration_seconds", 0.0)

    ecom_extract_status = None
    saas_extract_status = None
    extract_info = summary.get("extract")
    if extract_info and "sources" in extract_info:
        sources = extract_info["sources"]
        if "ecom" in sources:
            ecom_extract_status = sources["ecom"].get("status")
        if "saas" in sources:
            saas_extract_status = sources["saas"].get("status")

    dim_customer_rows = None
    fact_orders_rows = None
    fact_subscription_events_rows = None

    load_results = summary.get("transform_load")
    if load_results:
        for r in load_results:
            if r["table"] == "dim_customer":
                dim_customer_rows = r["rows"]
            elif r["table"] == "fact_orders":
                fact_orders_rows = r["rows"]
            elif r["table"] == "fact_subscription_events":
                fact_subscription_events_rows = r["rows"]

    conn.execute(
        """
        insert into _pipeline_run_metadata (
            run_timestamp, status, duration_seconds,
            ecom_extract_status, saas_extract_status,
            dim_customer_rows, fact_orders_rows, fact_subscription_events_rows,
            error_message
        ) values (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            run_timestamp,
            status,
            duration_seconds,
            ecom_extract_status,
            saas_extract_status,
            dim_customer_rows,
            fact_orders_rows,
            fact_subscription_events_rows,
            error_message,
        ),
    )
    conn.commit()


def run_pipeline():
    """Run the full pipeline once. Returns a summary dict:
        {
          "status": "success" | "partial_success" | "failed",
          "duration_seconds": float,
          "extract": {...},          # from src.extract.run_all()
          "transform_load": {...} | None,
        }
    """
    started = time.monotonic()
    logger.info("pipeline run starting")

    extract_summary = None
    try:
        extract_summary = run_extract()
    except Exception as exc:
        logger.exception("pipeline failed during extract")
        duration = time.monotonic() - started
        summary = {
            "status": "failed",
            "duration_seconds": duration,
            "extract": None,
            "transform_load": None,
        }
        try:
            conn = connect_warehouse()
            try:
                log_run_metadata(conn, summary, error_message=str(exc))
            finally:
                conn.close()
        except Exception as db_exc:
            logger.error("Failed to log failure metadata to database: %s", db_exc)
        raise exc

    if extract_summary["status"] == "failed":
        logger.error("pipeline aborted after extract: every source failed")
        summary = {
            "status": "failed",
            "duration_seconds": time.monotonic() - started,
            "extract": extract_summary,
            "transform_load": None,
        }
        logger.info(
            "pipeline run complete: status=%s duration=%.2fs",
            summary["status"],
            summary["duration_seconds"],
        )
        try:
            conn = connect_warehouse()
            try:
                log_run_metadata(conn, summary, error_message="Every source failed during extract")
            finally:
                conn.close()
        except Exception as db_exc:
            logger.error("Failed to log failure metadata to database: %s", db_exc)
        return summary

    conn = connect_warehouse()
    try:
        target_frames = run_transform(conn)
        load_results = run_load(conn, target_frames)

        summary = {
            "status": extract_summary["status"],  # "success" or "partial_success"
            "duration_seconds": time.monotonic() - started,
            "extract": extract_summary,
            "transform_load": load_results,
        }

        log_run_metadata(conn, summary)

        logger.info(
            "pipeline run complete: status=%s duration=%.2fs",
            summary["status"],
            summary["duration_seconds"],
        )
        return summary
    except Exception as exc:
        logger.exception("pipeline failed during transform or load")
        duration = time.monotonic() - started
        summary = {
            "status": "failed",
            "duration_seconds": duration,
            "extract": extract_summary,
            "transform_load": None,
        }
        try:
            log_run_metadata(conn, summary, error_message=str(exc))
        except Exception as db_exc:
            logger.error("Failed to log failure metadata to database: %s", db_exc)
        raise exc
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    result = run_pipeline()
    sys.exit(0 if result["status"] == "success" else 1)

