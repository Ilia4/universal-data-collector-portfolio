from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from typing import Any

from rq.exceptions import NoSuchJobError
from rq.job import Job
from rq.worker import Worker

from app import storage
from app.queue import redis_conn

ACTIVE_JOB_STATUSES = {"queued", "deferred", "scheduled"}
RECOVERY_ERROR = "Recovered after inactive RQ job"


class RecoveryConflictError(RuntimeError):
    pass


class RecoveryUnsafeError(RuntimeError):
    pass


def _status_text(value: Any) -> str:
    return str(getattr(value, "value", value)).lower()


def inspect_queue_state(research_id: str, known_job_ids: set[str]) -> dict:
    lock_key = f"udc:batch-job:{research_id}"
    try:
        lock_value = redis_conn.get(lock_key)
        lock_job_id = lock_value.decode("utf-8") if lock_value else None
        job_ids = set(known_job_ids)
        if lock_job_id:
            job_ids.add(lock_job_id)

        active_worker_jobs: set[str] = set()
        workers = []
        for worker in Worker.all(connection=redis_conn):
            current_job_id = worker.get_current_job_id()
            state = _status_text(worker.get_state())
            workers.append(
                {
                    "name": worker.name,
                    "state": state,
                    "current_job_id": current_job_id,
                }
            )
            if current_job_id and state in {"busy", "working"}:
                active_worker_jobs.add(current_job_id)

        jobs = []
        active_job_ids: set[str] = set()
        for job_id in sorted(job_ids):
            try:
                job = Job.fetch(job_id, connection=redis_conn)
                status = _status_text(job.get_status(refresh=True))
            except NoSuchJobError:
                status = "missing"
            is_active = status in ACTIVE_JOB_STATUSES or (
                status == "started" and job_id in active_worker_jobs
            )
            if is_active:
                active_job_ids.add(job_id)
            jobs.append({"job_id": job_id, "status": status, "active": is_active})
    except Exception as error:  # noqa: BLE001 - Redis/RQ failures make recovery unsafe
        return {
            "reachable": False,
            "error": type(error).__name__,
            "lock_key": lock_key,
            "lock_job_id": None,
            "jobs": [],
            "workers": [],
            "active_job_ids": [],
            "active_work": False,
        }

    return {
        "reachable": True,
        "error": None,
        "lock_key": lock_key,
        "lock_job_id": lock_job_id,
        "jobs": jobs,
        "workers": workers,
        "active_job_ids": sorted(active_job_ids),
        "active_work": bool(active_job_ids),
    }


def release_observed_lock(research_id: str, expected_job_id: str) -> bool:
    result = redis_conn.eval(
        """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        end
        return 0
        """,
        1,
        f"udc:batch-job:{research_id}",
        expected_job_id,
    )
    return bool(result)


def _latest_enqueued_job_id(conn: sqlite3.Connection, research_id: str) -> str | None:
    row = conn.execute(
        """
        SELECT payload FROM events
        WHERE research_id = ? AND event_type = 'batch_job_enqueued'
        ORDER BY id DESC LIMIT 1
        """,
        (research_id,),
    ).fetchone()
    if row is None:
        return None
    try:
        payload = json.loads(row[0])
    except (TypeError, json.JSONDecodeError):
        return None
    job_id = payload.get("job_id") if isinstance(payload, dict) else None
    return job_id if isinstance(job_id, str) and job_id else None


def _database_snapshot(conn: sqlite3.Connection, research_id: str) -> dict:
    conn.row_factory = sqlite3.Row
    research = conn.execute(
        "SELECT id, status, created_at FROM researches WHERE id = ?",
        (research_id,),
    ).fetchone()
    if research is None:
        raise ValueError("Исследование не найдено")
    cycle = conn.execute(
        "SELECT * FROM autonomous_research_cycles WHERE research_id = ?",
        (research_id,),
    ).fetchone()
    rounds = conn.execute(
        """
        SELECT id, round_number, status, created_at, completed_at
        FROM autonomous_research_rounds
        WHERE research_id = ? ORDER BY round_number
        """,
        (research_id,),
    ).fetchall()
    batches = conn.execute(
        """
        SELECT id, status, attempts, claimed_by_job_id, autonomous_round,
               updated_at, last_error
        FROM research_batches WHERE research_id = ? ORDER BY rowid
        """,
        (research_id,),
    ).fetchall()
    urls = conn.execute(
        """
        SELECT normalized_url, status, round_number, batch_id, updated_at
        FROM autonomous_research_urls
        WHERE research_id = ? ORDER BY rowid
        """,
        (research_id,),
    ).fetchall()
    event_activity = conn.execute(
        "SELECT MAX(created_at) FROM events WHERE research_id = ?",
        (research_id,),
    ).fetchone()[0]
    activity_values = [research["created_at"], event_activity]
    if cycle is not None:
        activity_values.extend([cycle["created_at"], cycle["updated_at"]])
    for row in rounds:
        activity_values.extend([row["created_at"], row["completed_at"]])
    for row in batches:
        activity_values.append(row["updated_at"])
    for row in urls:
        activity_values.append(row["updated_at"])
    last_activity = max(value for value in activity_values if value is not None)
    snapshot = {
        "research": dict(research),
        "cycle": dict(cycle) if cycle is not None else None,
        "rounds": [dict(row) for row in rounds],
        "batches": [dict(row) for row in batches],
        "urls": [dict(row) for row in urls],
        "last_activity": last_activity,
        "latest_enqueued_job_id": _latest_enqueued_job_id(conn, research_id),
    }
    encoded = json.dumps(
        snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    snapshot["fingerprint"] = hashlib.sha256(encoded).hexdigest()
    return snapshot


def _age_minutes(timestamp: str) -> float:
    parsed = datetime.fromisoformat(timestamp.replace(" ", "T"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return max(0.0, (datetime.now(UTC) - parsed).total_seconds() / 60)


def _build_diagnostic(research_id: str, older_than_minutes: int) -> dict:
    if type(older_than_minutes) is not int or not 1 <= older_than_minutes <= 10080:
        raise ValueError("older_than_minutes должен быть от 1 до 10080")
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH)) as conn:
        snapshot = _database_snapshot(conn, research_id)

    cycle = snapshot["cycle"]
    known_job_ids = {
        row["claimed_by_job_id"]
        for row in snapshot["batches"]
        if row["claimed_by_job_id"]
    }
    if snapshot["latest_enqueued_job_id"]:
        known_job_ids.add(snapshot["latest_enqueued_job_id"])
    queue = inspect_queue_state(research_id, known_job_ids)

    running_batches = [row for row in snapshot["batches"] if row["status"] == "running"]
    reading_urls = [row for row in snapshot["urls"] if row["status"] == "reading"]
    running_rounds = [row for row in snapshot["rounds"] if row["status"] == "running"]
    inconsistent_rounds = []
    if cycle is not None:
        for round_row in running_rounds:
            round_batches = [
                row
                for row in snapshot["batches"]
                if row["autonomous_round"] == round_row["round_number"]
            ]
            actionable = any(
                row["status"] in {"pending", "running"}
                or (
                    row["status"] == "failed"
                    and row["attempts"] < cycle["max_attempts"]
                )
                for row in round_batches
            )
            if round_batches and not actionable:
                inconsistent_rounds.append(round_row)

    lock_job_id = queue.get("lock_job_id")
    stale_lock = bool(
        lock_job_id and lock_job_id not in queue.get("active_job_ids", [])
    )
    age_minutes = _age_minutes(snapshot["last_activity"])
    anomalies = bool(
        running_batches or reading_urls or inconsistent_rounds or stale_lock
    )
    blockers: list[str] = []
    if cycle is None:
        blockers.append("not_autonomous")
    if not queue["reachable"]:
        blockers.append("queue_unreachable")
    elif queue["active_work"]:
        blockers.append("active_rq_job")
    if age_minutes < older_than_minutes:
        blockers.append("recent_activity")

    proposed_changes: list[dict[str, Any]] = []
    if anomalies:
        for row in running_batches:
            proposed_changes.append(
                {"action": "mark_batch_failed", "batch_id": row["id"]}
            )
        for row in reading_urls:
            proposed_changes.append(
                {"action": "mark_url_error", "url": row["normalized_url"]}
            )
        for row in inconsistent_rounds:
            proposed_changes.append(
                {
                    "action": "complete_round",
                    "round": row["round_number"],
                }
            )
    if stale_lock:
        proposed_changes.append({"action": "release_stale_lock", "job_id": lock_job_id})

    safe_to_recover = bool(proposed_changes) and not blockers
    token_material = {
        "research_id": research_id,
        "older_than_minutes": older_than_minutes,
        "database": snapshot["fingerprint"],
        "queue": queue,
        "proposed_changes": proposed_changes,
    }
    token = hashlib.sha256(
        json.dumps(
            token_material,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return {
        "research_id": research_id,
        "dry_run": True,
        "stuck": anomalies and age_minutes >= older_than_minutes,
        "safe_to_recover": safe_to_recover,
        "last_activity": snapshot["last_activity"],
        "age_minutes": round(age_minutes, 1),
        "older_than_minutes": older_than_minutes,
        "research_status": snapshot["research"]["status"],
        "cycle_status": cycle["status"] if cycle else None,
        "running_batches": running_batches,
        "running_rounds": running_rounds,
        "reading_urls": reading_urls,
        "queue": queue,
        "blockers": blockers,
        "proposed_changes": proposed_changes,
        "diagnostic_token": token,
        "_database_fingerprint": snapshot["fingerprint"],
    }


def diagnose_research(research_id: str, older_than_minutes: int = 30) -> dict:
    diagnostic = _build_diagnostic(research_id, older_than_minutes)
    diagnostic.pop("_database_fingerprint", None)
    return diagnostic


def _set_cycle_after_recovery(
    conn: sqlite3.Connection,
    research_id: str,
) -> None:
    cycle = conn.execute(
        "SELECT * FROM autonomous_research_cycles WHERE research_id = ?",
        (research_id,),
    ).fetchone()
    if cycle is None:
        return
    round_row = conn.execute(
        """
        SELECT status FROM autonomous_research_rounds
        WHERE research_id = ? AND round_number = ?
        """,
        (research_id, cycle["current_round"]),
    ).fetchone()
    actionable = conn.execute(
        """
        SELECT COUNT(*) FROM research_batches
        WHERE research_id = ? AND autonomous_round = ?
          AND (status = 'pending' OR status = 'running'
               OR (status = 'failed' AND attempts < ?))
        """,
        (research_id, cycle["current_round"], cycle["max_attempts"]),
    ).fetchone()[0]
    if cycle["status"] in {"completed", "limit_reached"} and not (
        cycle["status"] == "completed" and actionable
    ):
        round_status = (
            "completed"
            if cycle["status"] == "completed"
            or (round_row is not None and round_row["status"] == "completed")
            else "limit_reached"
        )
        conn.execute(
            "UPDATE researches SET status = ? WHERE id = ?",
            (cycle["status"], research_id),
        )
        conn.execute(
            """
            UPDATE autonomous_research_rounds
            SET status = ?,
                completed_at = CASE
                    WHEN ? = 'completed' THEN COALESCE(completed_at, CURRENT_TIMESTAMP)
                    ELSE NULL
                END
            WHERE research_id = ? AND round_number = ?
            """,
            (
                round_status,
                round_status,
                research_id,
                cycle["current_round"],
            ),
        )
        return
    if actionable:
        conn.execute(
            """
            UPDATE autonomous_research_cycles
            SET status = 'stopped', stop_reason = 'recovered_stale_state',
                updated_at = CURRENT_TIMESTAMP
            WHERE research_id = ?
            """,
            (research_id,),
        )
        conn.execute(
            "UPDATE researches SET status = 'stopped' WHERE id = ?",
            (research_id,),
        )
        conn.execute(
            """
            UPDATE autonomous_research_rounds
            SET status = 'stopped', completed_at = NULL
            WHERE research_id = ? AND round_number = ?
              AND status != 'completed'
            """,
            (research_id, cycle["current_round"]),
        )
        return

    if round_row is None:
        return
    if round_row["status"] != "completed":
        conn.execute(
            """
            UPDATE autonomous_research_rounds
            SET status = 'completed', completed_at = CURRENT_TIMESTAMP
            WHERE research_id = ? AND round_number = ?
            """,
            (research_id, cycle["current_round"]),
        )
    if cycle["current_round"] >= cycle["max_rounds"]:
        new_status, reason, research_status = (
            "limit_reached",
            "max_rounds",
            "limit_reached",
        )
    else:
        new_status, reason, research_status = (
            "awaiting_analysis",
            "round_completed",
            "running",
        )
    conn.execute(
        """
        UPDATE autonomous_research_cycles
        SET status = ?, stop_reason = ?, updated_at = CURRENT_TIMESTAMP
        WHERE research_id = ?
        """,
        (new_status, reason, research_id),
    )
    conn.execute(
        "UPDATE researches SET status = ? WHERE id = ?",
        (research_status, research_id),
    )


def recover_research(
    research_id: str,
    *,
    diagnostic_token: str,
    confirm: bool,
    older_than_minutes: int = 30,
) -> dict:
    if confirm is not True:
        raise RecoveryUnsafeError("Для восстановления требуется confirm=true")
    diagnostic = _build_diagnostic(research_id, older_than_minutes)
    if not hmac_compare(diagnostic["diagnostic_token"], diagnostic_token):
        raise RecoveryConflictError(
            "Состояние изменилось после dry-run; выполните диагностику повторно"
        )
    if not diagnostic["proposed_changes"]:
        diagnostic.pop("_database_fingerprint", None)
        return {**diagnostic, "dry_run": False, "applied": False}
    if not diagnostic["safe_to_recover"]:
        raise RecoveryUnsafeError(
            "Восстановление небезопасно: " + ", ".join(diagnostic["blockers"])
        )

    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        snapshot = _database_snapshot(conn, research_id)
        if snapshot["fingerprint"] != diagnostic["_database_fingerprint"]:
            raise RecoveryConflictError("Состояние SQLite изменилось после dry-run")

        batch_ids = [row["id"] for row in diagnostic["running_batches"]]
        for batch_id in batch_ids:
            conn.execute(
                """
                UPDATE research_batches
                SET status = 'failed', last_error = ?, claimed_by_job_id = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND status = 'running'
                """,
                (RECOVERY_ERROR, batch_id),
            )
        for url_row in diagnostic["reading_urls"]:
            conn.execute(
                """
                UPDATE autonomous_research_urls
                SET status = 'error', last_error = ?, updated_at = CURRENT_TIMESTAMP
                WHERE research_id = ? AND normalized_url = ? AND status = 'reading'
                """,
                (RECOVERY_ERROR, research_id, url_row["normalized_url"]),
            )

        cycle = conn.execute(
            "SELECT * FROM autonomous_research_cycles WHERE research_id = ?",
            (research_id,),
        ).fetchone()
        if cycle is not None:
            for round_row in diagnostic["running_rounds"]:
                unfinished = conn.execute(
                    """
                    SELECT COUNT(*) FROM research_batches
                    WHERE research_id = ? AND autonomous_round = ?
                      AND (
                        status IN ('pending', 'running')
                        OR (status = 'failed' AND attempts < ?)
                      )
                    """,
                    (
                        research_id,
                        round_row["round_number"],
                        cycle["max_attempts"],
                    ),
                ).fetchone()[0]
                if unfinished == 0:
                    conn.execute(
                        """
                        UPDATE autonomous_research_rounds
                        SET status = 'completed', completed_at = CURRENT_TIMESTAMP
                        WHERE research_id = ? AND round_number = ?
                          AND status = 'running'
                        """,
                        (research_id, round_row["round_number"]),
                    )
            _set_cycle_after_recovery(conn, research_id)

        event_payload = {
            "older_than_minutes": older_than_minutes,
            "changes": diagnostic["proposed_changes"],
            "previous_cycle_status": diagnostic["cycle_status"],
        }
        conn.execute(
            """
            INSERT INTO events (research_id, event_type, payload)
            VALUES (?, 'autonomous_recovery_applied', ?)
            """,
            (research_id, json.dumps(event_payload, ensure_ascii=False)),
        )

    lock_job_id = diagnostic["queue"].get("lock_job_id")
    lock_released = False
    lock_error = None
    if lock_job_id:
        try:
            lock_released = release_observed_lock(research_id, lock_job_id)
        except Exception as error:  # noqa: BLE001 - report lock cleanup failure
            lock_error = type(error).__name__

    result = diagnose_research(research_id, older_than_minutes)
    return {
        **result,
        "dry_run": False,
        "applied": True,
        "lock_released": lock_released,
        "lock_error": lock_error,
    }


def hmac_compare(left: str, right: str) -> bool:
    import hmac

    return hmac.compare_digest(left, right)
