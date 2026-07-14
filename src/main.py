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

    extract_summary = run_extract()

    if extract_summary["status"] == "failed":
        # Every source failed: there is no fresh data, and re-processing
        # stale staging tables would just reload yesterday's numbers under
        # this run's timestamp. Stop here rather than pretend that's a load.
        logger.error("pipeline aborted after extract: every source failed")
        summary = {
            "status": "failed",
            "duration_seconds": time.monotonic() - started,
            "extract": extract_summary,
            "transform_load": None,
        }
        logger.info("pipeline run complete: status=%s duration=%.2fs",
                    summary["status"], summary["duration_seconds"])
        return summary

    conn = connect_warehouse()
    try:
        target_frames = run_transform(conn)
        load_results = run_load(conn, target_frames)
    finally:
        conn.close()

    summary = {
        "status": extract_summary["status"],  # "success" or "partial_success"
        "duration_seconds": time.monotonic() - started,
        "extract": extract_summary,
        "transform_load": load_results,
    }
    logger.info(
        "pipeline run complete: status=%s duration=%.2fs",
        summary["status"], summary["duration_seconds"],
    )
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    result = run_pipeline()
    sys.exit(0 if result["status"] == "success" else 1)
