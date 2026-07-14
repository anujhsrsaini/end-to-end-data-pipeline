"""Extract-layer orchestration: run all source extractors and return a summary.

Each source is isolated: if one fails with an expected ExtractError
(SourceUnavailableError, SchemaDriftError, PermissionDeniedError), the
failure is logged and the run continues to the next source rather than
aborting the whole pipeline -- this is the "load ecom-only if saas is down
at midnight" failure mode documented in docs/architecture.md. Anything that
is *not* an ExtractError is left to propagate: that's a bug, not an expected
failure, and should not be silently swallowed.
"""

import logging
import time
from dataclasses import asdict

from src.extract import ecom_extract, saas_extract
from src.extract.db import ExtractError, connect_source, connect_warehouse

logger = logging.getLogger(__name__)

EXTRACTORS = {
    "ecom": ecom_extract.run,
    "saas": saas_extract.run,
}


def run_all():
    """Run every source extractor against a shared warehouse connection.

    Returns a summary dict:
        {
          "status": "success" | "partial_success" | "failed",
          "duration_seconds": float,
          "sources": {
            "ecom": {"status": "success"|"failed", "tables": [...], "error": str|None},
            "saas": {...},
          },
        }
    """
    started = time.monotonic()
    sqlite_conn = connect_warehouse()
    sources = {}

    try:
        for name, extractor in EXTRACTORS.items():
            try:
                pg_conn = connect_source(name)
            except ExtractError as exc:
                logger.error("source %s: connection failed: %s", name, exc)
                sources[name] = {"status": "failed", "tables": [], "error": str(exc)}
                continue

            try:
                results = extractor(pg_conn=pg_conn, sqlite_conn=sqlite_conn)
                sources[name] = {
                    "status": "success",
                    "tables": [asdict(r) for r in results],
                    "error": None,
                }
            except ExtractError as exc:
                logger.error("source %s: extract failed: %s", name, exc)
                sources[name] = {"status": "failed", "tables": [], "error": str(exc)}
            finally:
                pg_conn.close()
    finally:
        sqlite_conn.close()

    statuses = {s["status"] for s in sources.values()}
    if statuses == {"success"}:
        overall = "success"
    elif "success" in statuses:
        overall = "partial_success"
    else:
        overall = "failed"

    summary = {
        "status": overall,
        "duration_seconds": time.monotonic() - started,
        "sources": sources,
    }
    logger.info(
        "extract run complete: status=%s duration=%.2fs sources=%s",
        summary["status"],
        summary["duration_seconds"],
        {k: v["status"] for k, v in sources.items()},
    )
    return summary
