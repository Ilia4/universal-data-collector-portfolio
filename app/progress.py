from __future__ import annotations

import json
import sqlite3
from contextlib import closing

from app import storage
from app.fact_verification import build_verification_report


def get_research_progress(research_id: str) -> dict:
    """Return persisted counters only; never infer work from prose or snippets."""

    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH)) as connection:
        connection.row_factory = sqlite3.Row
        research = connection.execute(
            "SELECT id, task, status, created_at FROM researches WHERE id = ?",
            (research_id,),
        ).fetchone()
        if research is None:
            raise ValueError("Исследование не найдено")

        record_counts = connection.execute(
            """
            SELECT COUNT(*) AS total,
                   SUM(review_status = 'needs_review') AS needs_review,
                   SUM(review_status = 'partially_verified') AS partially_verified,
                   SUM(review_status = 'verified') AS verified
            FROM extracted_records WHERE research_id = ?
            """,
            (research_id,),
        ).fetchone()
        batch_rows = connection.execute(
            """
            SELECT status, COUNT(*) AS count FROM research_batches
            WHERE research_id = ? GROUP BY status
            """,
            (research_id,),
        ).fetchall()
        event_rows = connection.execute(
            """
            SELECT event_type, COUNT(*) AS count FROM events
            WHERE research_id = ? GROUP BY event_type
            """,
            (research_id,),
        ).fetchall()
        page_read_counts = connection.execute(
            """
            SELECT COUNT(*) AS attempts,
                   COUNT(DISTINCT normalized_url) AS unique_pages,
                   COALESCE(SUM(cache_hit), 0) AS cache_hits
            FROM research_page_reads WHERE research_id = ?
            """,
            (research_id,),
        ).fetchone()
        page_event_rows = connection.execute(
            """
            SELECT event_type, payload FROM events
            WHERE research_id = ? AND event_type IN ('page_error', 'page_skipped')
            ORDER BY id
            """,
            (research_id,),
        ).fetchall()
        cycle = connection.execute(
            """
            SELECT status, current_round, max_rounds, max_search_queries,
                   max_page_reads, max_seconds, stop_reason
            FROM autonomous_research_cycles WHERE research_id = ?
            """,
            (research_id,),
        ).fetchone()

    verification = build_verification_report(research_id, read_only=True)
    events = {row["event_type"]: row["count"] for row in event_rows}
    batches = {row["status"]: row["count"] for row in batch_rows}
    unique_page_events: dict[str, set[str]] = {
        "page_error": set(),
        "page_skipped": set(),
    }
    for row in page_event_rows:
        try:
            payload = json.loads(row["payload"])
        except (json.JSONDecodeError, TypeError):
            payload = {}
        identity = str(payload.get("url") or payload.get("normalized_url") or row["payload"])
        unique_page_events[row["event_type"]].add(identity)
    return {
        "research": dict(research),
        "records": {
            "total": record_counts["total"] or 0,
            "needs_review": record_counts["needs_review"] or 0,
            "partially_verified": record_counts["partially_verified"] or 0,
            "verified": record_counts["verified"] or 0,
        },
        "pages": {
            "read": page_read_counts["unique_pages"] or 0,
            "read_attempts": page_read_counts["attempts"] or 0,
            "cache_hits": page_read_counts["cache_hits"] or 0,
            "errors": len(unique_page_events["page_error"]),
            "error_events": events.get("page_error", 0),
            "skipped": len(unique_page_events["page_skipped"]),
            "skipped_events": events.get("page_skipped", 0),
        },
        "batches": batches,
        "cycle": dict(cycle) if cycle is not None else None,
        "verification": {
            "records_checked": verification["records_checked"],
            "records_without_evidence": verification["records_without_evidence"],
            "facts_total": verification["facts_total"],
            "facts_source_supported": verification["facts_source_supported"],
            "facts_conflicting": verification["facts_conflicting"],
            "facts_unverified": verification["facts_unverified"],
            "legacy_unbound_evidence_count": verification[
                "legacy_unbound_evidence_count"
            ],
        },
    }
