from __future__ import annotations

import json
import sqlite3
import time
import unicodedata
from collections import Counter
from contextlib import closing
from typing import Any

from app import storage
from app.autonomous_research import read_cycle_state
from app.fact_verification import build_verification_report


class ResearchContextNotFoundError(ValueError):
    """No saved research unambiguously matches the requested context."""


class AmbiguousResearchContextError(ValueError):
    """More than one saved research matches the supplied task."""

    def __init__(self, candidates: list[dict[str, Any]]):
        super().__init__(
            "Найдено несколько исследований с такой задачей; "
            "укажите точный research_id"
        )
        self.candidates = candidates


def _normalized_task(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Не указана задача исследования")
    return " ".join(unicodedata.normalize("NFKC", value).split()).casefold()


def _read_only_connection() -> sqlite3.Connection:
    database_uri = f"{storage.DB_PATH.as_uri()}?mode=ro"
    connection = sqlite3.connect(database_uri, uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _research_id_for_task(task: str) -> str:
    normalized = _normalized_task(task)
    with closing(_read_only_connection()) as connection:
        rows = connection.execute(
            """
            SELECT id, task, status, created_at
            FROM researches
            ORDER BY created_at DESC, rowid DESC
            """
        ).fetchall()

    matches = [row for row in rows if _normalized_task(row["task"]) == normalized]
    if not matches:
        raise ResearchContextNotFoundError(
            "Исследование с точно совпадающей задачей не найдено"
        )
    if len(matches) > 1:
        raise AmbiguousResearchContextError(
            [
                {
                    "research_id": row["id"],
                    "task": row["task"],
                    "status": row["status"],
                    "created_at": row["created_at"],
                }
                for row in matches
            ]
        )
    return matches[0]["id"]


def _research_snapshot(research_id: str) -> dict[str, Any] | None:
    with closing(_read_only_connection()) as connection:
        research = connection.execute(
            "SELECT * FROM researches WHERE id = ?",
            (research_id,),
        ).fetchone()
        if research is None:
            return None
        events = connection.execute(
            "SELECT * FROM events WHERE research_id = ? ORDER BY id",
            (research_id,),
        ).fetchall()
    return {
        "research": dict(research),
        "events": [
            {**dict(event), "payload": json.loads(event["payload"])}
            for event in events
        ],
    }


def _record_count(research_id: str) -> int:
    with closing(_read_only_connection()) as connection:
        row = connection.execute(
            "SELECT COUNT(*) FROM extracted_records WHERE research_id = ?",
            (research_id,),
        ).fetchone()
    return int(row[0])


def _runner_snapshot(research_id: str) -> dict[str, Any] | None:
    with closing(_read_only_connection()) as connection:
        if not connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_runners'").fetchone():
            return None
        row = connection.execute("SELECT status,target,reason,lease_until,notified,artifact_id FROM research_runners WHERE research_id=?",(research_id,)).fetchone()
    return dict(row) if row else None


def _research_batches(research_id: str) -> list[dict[str, Any]]:
    with closing(_read_only_connection()) as connection:
        rows = connection.execute(
            """
            SELECT id, research_id, query, status, attempts, last_error,
                   claimed_by_job_id, autonomous_round, query_reason,
                   created_at, updated_at
            FROM research_batches
            WHERE research_id = ?
            ORDER BY rowid
            """,
            (research_id,),
        ).fetchall()
    return [dict(row) for row in rows]


def _processed_pages(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    pages = []
    for event in events:
        if event["event_type"] not in {"page_read", "page_error", "page_skipped"}:
            continue
        payload = event.get("payload")
        if not isinstance(payload, dict):
            continue
        pages.append(
            {
                "event_id": event["id"],
                "status": event["event_type"],
                "url": payload.get("url"),
                "title": payload.get("title"),
                "batch_id": payload.get("batch_id"),
                "batch_query": payload.get("batch_query"),
                "error": payload.get("error"),
            }
        )
    return pages


def _execution_status(
    research_status: str,
    event_counts: Counter,
) -> str:
    if (
        research_status == "new"
        and event_counts["job_enqueued"]
        and not event_counts["collection_started"]
        and not event_counts["enqueue_failed"]
    ):
        return "queued"
    return research_status


def _next_actions(
    research_status: str,
    cycle: dict[str, Any] | None,
    batches: list[dict[str, Any]],
) -> tuple[list[str], bool]:
    cycle_status = cycle["status"] if cycle is not None else None
    batch_counts = Counter(batch["status"] for batch in batches)
    if cycle_status == "limit_reached" or research_status == "limit_reached":
        return ["request_user_budget_decision"], True
    if cycle_status in {"stopped", "blocked"} or research_status in {
        "stopped",
        "blocked",
    }:
        return ["inspect_recovery_state", "request_user_resume_decision"], True
    if cycle_status == "failed" or research_status == "failed":
        return ["inspect_errors", "run_recovery_check"], True
    if cycle_status == "completed" or research_status == "completed":
        actions = []
        if batch_counts["failed"]:
            actions.append("review_terminal_batch_failures")
        actions.extend(
            ["review_records_audit_and_verification", "export_if_requested"]
        )
        return actions, False
    if batch_counts["running"]:
        return ["wait_for_active_work", "refresh_resume_context"], False
    if cycle_status == "awaiting_analysis":
        return ["analyze_completed_pages", "plan_next_round_or_complete"], False

    current_round = cycle["current_round"] if cycle is not None else None
    max_attempts = (
        cycle["limits"]["max_attempts"] if cycle is not None else None
    )
    relevant_batches = [
        batch
        for batch in batches
        if current_round is None
        or batch.get("autonomous_round") is None
        or batch.get("autonomous_round") == current_round
    ]
    has_pending = any(batch["status"] == "pending" for batch in relevant_batches)
    has_retryable_failed = max_attempts is not None and any(
        batch["status"] == "failed" and batch["attempts"] < max_attempts
        for batch in relevant_batches
    )
    if has_pending or has_retryable_failed:
        return ["inspect_batches", "run_safe_pending_batch"], False
    if batch_counts["failed"]:
        return ["inspect_terminal_batch_failures"], True
    if research_status in {"queued", "running"}:
        return ["wait_for_active_work", "refresh_resume_context"], False
    return ["inspect_saved_progress", "plan_or_start_existing_research"], False


def get_research_context(
    *,
    research_id: str | None = None,
    task: str | None = None,
) -> dict[str, Any]:
    if bool(research_id) == bool(task):
        raise ValueError("Укажите ровно один параметр: research_id или task")
    matched_by = "research_id"
    if task is not None:
        research_id = _research_id_for_task(task)
        matched_by = "exact_task"
    assert research_id is not None

    result = _research_snapshot(research_id)
    if result is None:
        raise ResearchContextNotFoundError("Исследование не найдено")
    research = result["research"]
    events = result["events"]
    batches = _research_batches(research_id)
    batch_counts = Counter(batch["status"] for batch in batches)

    try:
        cycle = read_cycle_state(research_id)
    except ValueError as error:
        if "не найден" not in str(error):
            raise
        cycle = None

    verification = build_verification_report(research_id, read_only=True)
    event_counts = Counter(event["event_type"] for event in events)
    execution_status = _execution_status(research["status"], event_counts)
    next_actions, requires_user_action = _next_actions(
        execution_status,
        cycle,
        batches,
    )
    pages = _processed_pages(events)
    active_work = bool(batch_counts["running"])
    pending_work = bool(batch_counts["pending"] or batch_counts["running"])
    cycle_status = cycle["status"] if cycle is not None else None
    technical_terminal = (
        not active_work
        and not pending_work
        and execution_status in {"completed", "failed", "limit_reached", "stopped"}
        and cycle_status not in {"running", "awaiting_analysis"}
    )
    runner = _runner_snapshot(research_id)
    if runner is not None:
        execution_status = runner["status"]
        active_work = runner["lease_until"] > time.time()
        pending_work = execution_status == "running"
        technical_terminal = not active_work and execution_status in {"completed","exhausted","cancelled","limit_reached","blocked"}
        if execution_status == "running":
            next_actions, requires_user_action = ["wait_for_durable_runner","inspect_runner_progress"], False
        elif execution_status == "paused":
            next_actions, requires_user_action = ["resume_runner_if_requested"], True
        elif execution_status == "limit_reached":
            next_actions, requires_user_action = ["request_user_budget_decision"], True
        elif execution_status == "blocked":
            next_actions, requires_user_action = ["inspect_runner_errors","request_user_resume_decision"], True
        else:
            next_actions, requires_user_action = ["review_records_audit_and_verification","inspect_export_delivery"], False

    return {
        "match": {
            "status": "unique",
            "matched_by": matched_by,
            "research_id": research_id,
        },
        "research": research,
        "execution_status": execution_status,
        "cycle": cycle,
        "runner": runner,
        "batches": {
            "total": len(batches),
            "counts": {
                status: batch_counts[status]
                for status in ("pending", "running", "completed", "failed")
            },
            "items": batches,
        },
        "processed_pages": {
            "operations": len(pages),
            "unique_urls": len({page["url"] for page in pages if page["url"]}),
            "items": pages,
        },
        "records": {
            "count": _record_count(research_id),
            "command": f"udc records {research_id}",
        },
        "verification": {
            key: verification[key]
            for key in (
                "records_total",
                "records_checked",
                "records_without_evidence",
                "facts_total",
                "facts_source_supported",
                "facts_conflicting",
                "facts_unverified",
                "current_evidence_count",
                "historical_evidence_count",
                "legacy_unbound_evidence_count",
            )
        },
        "event_counts": dict(event_counts),
        "recovery": {
            "active_work": active_work,
            "pending_work": pending_work,
            "technical_terminal": technical_terminal,
            "user_goal_confirmed_complete": False,
            "requires_user_action": requires_user_action,
            "next_actions": next_actions,
            "commands": {
                "status": f"udc status {research_id} --include-text",
                "batches": f"udc batches {research_id}",
                "cycle_state": f"udc cycle-state {research_id}",
                "records": f"udc records {research_id}",
                "audit": f"udc audit {research_id}",
                "verification": f"udc verification {research_id}",
                **({"runner_status": f"udc research-status {research_id}"} if runner else {}),
            },
        },
    }
