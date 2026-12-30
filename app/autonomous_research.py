from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from app import storage

ACTIVE_STATUSES = {"running", "awaiting_analysis"}
TERMINAL_STATUSES = {"completed", "limit_reached"}

LIMIT_FIELDS = {
    "max_rounds": (1, 10),
    "max_search_queries": (1, 100),
    "max_page_reads": (1, 100),
    "max_seconds": (30, 86400),
}


def _event(
    conn: sqlite3.Connection,
    research_id: str,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    conn.execute(
        """
        INSERT INTO events (research_id, event_type, payload)
        VALUES (?, ?, ?)
        """,
        (research_id, event_type, json.dumps(payload, ensure_ascii=False)),
    )


def _cycle_row(
    conn: sqlite3.Connection, research_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM autonomous_research_cycles WHERE research_id = ?",
        (research_id,),
    ).fetchone()


def _usage(conn: sqlite3.Connection, research_id: str) -> dict[str, int]:
    query_row = conn.execute(
        """
        SELECT COUNT(*) AS created, COALESCE(SUM(attempts), 0) AS operations
        FROM research_batches
        WHERE research_id = ? AND autonomous_round IS NOT NULL
        """,
        (research_id,),
    ).fetchone()
    url_row = conn.execute(
        """
        SELECT
            COUNT(*) AS attempted,
            COALESCE(SUM(status = 'ok'), 0) AS succeeded,
            COALESCE(SUM(status = 'error'), 0) AS failed,
            COALESCE(SUM(status = 'reading'), 0) AS in_progress
        FROM autonomous_research_urls
        WHERE research_id = ?
        """,
        (research_id,),
    ).fetchone()
    elapsed = conn.execute(
        """
        SELECT MAX(
            0,
            CAST(strftime('%s', 'now') AS INTEGER)
            - CAST(strftime('%s', created_at) AS INTEGER)
        )
        FROM autonomous_research_cycles
        WHERE research_id = ?
        """,
        (research_id,),
    ).fetchone()[0]
    return {
        "queries_created": int(query_row["created"] or 0),
        "search_operations": int(query_row["operations"] or 0),
        "page_reads": int(url_row["attempted"] or 0),
        "read_ok": int(url_row["succeeded"] or 0),
        "read_error": int(url_row["failed"] or 0),
        "read_in_progress": int(url_row["in_progress"] or 0),
        "elapsed_seconds": int(elapsed or 0),
    }


def _set_limit_reached(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    reason: str,
) -> sqlite3.Row:
    conn.execute(
        """
        UPDATE autonomous_research_cycles
        SET status = 'limit_reached', stop_reason = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE research_id = ?
        """,
        (reason, row["research_id"]),
    )
    conn.execute(
        "UPDATE researches SET status = 'limit_reached' WHERE id = ?",
        (row["research_id"],),
    )
    conn.execute(
        """
        UPDATE autonomous_research_rounds
        SET status = 'limit_reached'
        WHERE research_id = ? AND round_number = ? AND status = 'running'
        """,
        (row["research_id"], row["current_round"]),
    )
    if row["status"] == "limit_reached":
        return _cycle_row(conn, row["research_id"])
    _event(
        conn,
        row["research_id"],
        "autonomous_limit_reached",
        {"reason": reason, "round": row["current_round"]},
    )
    return _cycle_row(conn, row["research_id"])


def _reconcile_cycle_state(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
) -> sqlite3.Row:
    """Keep the aggregate research and current round aligned with the cycle."""
    research_status = {
        "running": "running",
        "awaiting_analysis": "running",
        "stopped": "stopped",
        "completed": "completed",
        "limit_reached": "limit_reached",
    }.get(row["status"])
    if research_status is not None:
        conn.execute(
            "UPDATE researches SET status = ? WHERE id = ?",
            (research_status, row["research_id"]),
        )

    if row["status"] in {"stopped", "limit_reached"}:
        conn.execute(
            """
            UPDATE autonomous_research_rounds
            SET status = ?
            WHERE research_id = ? AND round_number = ? AND status = 'running'
            """,
            (row["status"], row["research_id"], row["current_round"]),
        )
    return _cycle_row(conn, row["research_id"])


def refresh_cycle_limits_in_connection(
    conn: sqlite3.Connection, research_id: str
) -> sqlite3.Row | None:
    row = _cycle_row(conn, research_id)
    if row is None:
        return row
    row = _reconcile_cycle_state(conn, row)
    if row["status"] not in ACTIVE_STATUSES:
        return row

    usage = _usage(conn, research_id)
    if usage["elapsed_seconds"] >= row["max_seconds"]:
        return _set_limit_reached(conn, row, "max_seconds")
    if usage["page_reads"] >= row["max_page_reads"]:
        return _set_limit_reached(conn, row, "max_page_reads")
    if usage["search_operations"] >= row["max_search_queries"]:
        running_batches = conn.execute(
            """
            SELECT COUNT(*) FROM research_batches
            WHERE research_id = ? AND autonomous_round IS NOT NULL
              AND status = 'running'
            """,
            (research_id,),
        ).fetchone()[0]
        if running_batches == 0:
            return _set_limit_reached(conn, row, "max_search_queries")
    return row


def _clean_query_specs(
    queries: list[dict[str, str]], max_items: int
) -> list[dict[str, str]]:
    if not isinstance(queries, list) or not queries:
        raise ValueError("Нужен непустой список поисковых запросов")
    if len(queries) > max_items:
        raise ValueError("Превышен лимит новых запросов за раунд")

    clean: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in queries:
        if not isinstance(item, dict):
            raise ValueError("Каждый запрос должен быть JSON-объектом")
        query = item.get("query")
        reason = item.get("reason")
        if not isinstance(query, str) or not 2 <= len(query.strip()) <= 250:
            raise ValueError("Некорректный поисковый запрос")
        if not isinstance(reason, str) or not 2 <= len(reason.strip()) <= 1000:
            raise ValueError("Для запроса требуется основание")
        query = query.strip()
        if query in seen:
            continue
        seen.add(query)
        clean.append({"query": query, "reason": reason.strip()})
    if not clean:
        raise ValueError("Нет новых поисковых запросов")
    return clean


def _insert_round(
    conn: sqlite3.Connection,
    research_id: str,
    round_number: int,
    rationale: str,
    queries: list[dict[str, str]],
) -> list[str]:
    round_id = str(uuid4())
    conn.execute(
        """
        INSERT INTO autonomous_research_rounds (
            id, research_id, round_number, rationale, status
        ) VALUES (?, ?, ?, ?, 'running')
        """,
        (round_id, research_id, round_number, rationale),
    )
    batch_ids: list[str] = []
    for item in queries:
        batch_id = str(uuid4())
        cursor = conn.execute(
            """
            INSERT INTO research_batches (
                id, research_id, query, autonomous_round, query_reason
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(research_id, query) DO NOTHING
            """,
            (
                batch_id,
                research_id,
                item["query"],
                round_number,
                item["reason"],
            ),
        )
        if cursor.rowcount == 1:
            batch_ids.append(batch_id)
    if not batch_ids:
        raise ValueError("Все запросы уже существуют в исследовании")
    return batch_ids


def create_cycle(
    research_id: str,
    queries: list[dict[str, str]],
    rationale: str,
    *,
    max_rounds: int = 3,
    max_search_queries: int = 12,
    max_page_reads: int = 15,
    max_new_queries_per_round: int = 4,
    max_seconds: int = 1800,
    max_attempts: int = 2,
) -> dict[str, Any]:
    limits = {
        "max_rounds": (max_rounds, 1, 10),
        "max_search_queries": (max_search_queries, 1, 100),
        "max_page_reads": (max_page_reads, 1, 100),
        "max_new_queries_per_round": (max_new_queries_per_round, 1, 20),
        "max_seconds": (max_seconds, 30, 86400),
        "max_attempts": (max_attempts, 1, 10),
    }
    for name, (value, minimum, maximum) in limits.items():
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"Некорректное ограничение {name}")
    if not isinstance(rationale, str) or not rationale.strip():
        raise ValueError("Нужно основание стартового раунда")
    clean_queries = _clean_query_specs(queries, max_new_queries_per_round)
    if len(clean_queries) > max_search_queries:
        raise ValueError("Стартовые запросы превышают общий бюджет поиска")

    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute(
            "SELECT 1 FROM researches WHERE id = ?", (research_id,)
        ).fetchone() is None:
            raise ValueError("Исследование не найдено")
        if _cycle_row(conn, research_id) is not None:
            raise ValueError("Автономный цикл уже существует")

        conn.execute(
            """
            INSERT INTO autonomous_research_cycles (
                research_id, status, current_round, max_rounds,
                max_search_queries, max_page_reads,
                max_new_queries_per_round, max_seconds, max_attempts
            ) VALUES (?, 'running', 1, ?, ?, ?, ?, ?, ?)
            """,
            (
                research_id,
                max_rounds,
                max_search_queries,
                max_page_reads,
                max_new_queries_per_round,
                max_seconds,
                max_attempts,
            ),
        )
        batch_ids = _insert_round(
            conn, research_id, 1, rationale.strip(), clean_queries
        )
        conn.execute(
            "UPDATE researches SET status = 'running' WHERE id = ?",
            (research_id,),
        )
        _event(
            conn,
            research_id,
            "autonomous_cycle_started",
            {
                "round": 1,
                "queries": clean_queries,
                "batch_ids": batch_ids,
                "limits": {name: value[0] for name, value in limits.items()},
            },
        )
    return get_cycle_state(research_id)


def add_cycle_round(
    research_id: str,
    queries: list[dict[str, str]],
    rationale: str,
) -> dict[str, Any]:
    if not isinstance(rationale, str) or not rationale.strip():
        raise ValueError("Нужно основание нового раунда")
    storage.init_db()
    get_cycle_state(research_id)
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        row = refresh_cycle_limits_in_connection(conn, research_id)
        if row is None:
            raise ValueError("Автономный цикл не найден")
        if row["status"] != "awaiting_analysis":
            raise ValueError("Текущий раунд ещё не готов к расширению")
        if row["current_round"] >= row["max_rounds"]:
            _set_limit_reached(conn, row, "max_rounds")
            raise ValueError("Достигнут максимальный номер раунда")

        clean_queries = _clean_query_specs(
            queries, row["max_new_queries_per_round"]
        )
        existing = {
            item[0]
            for item in conn.execute(
                "SELECT query FROM research_batches WHERE research_id = ?",
                (research_id,),
            )
        }
        clean_queries = [
            item for item in clean_queries if item["query"] not in existing
        ]
        if not clean_queries:
            raise ValueError("Все запросы уже существуют в исследовании")

        usage = _usage(conn, research_id)
        remaining_queries = row["max_search_queries"] - usage["queries_created"]
        if remaining_queries <= 0:
            _set_limit_reached(conn, row, "max_search_queries")
            raise ValueError("Исчерпан бюджет поисковых запросов")
        if len(clean_queries) > remaining_queries:
            raise ValueError(
                "Новый раунд превышает оставшийся бюджет поисковых запросов"
            )

        round_number = row["current_round"] + 1
        batch_ids = _insert_round(
            conn,
            research_id,
            round_number,
            rationale.strip(),
            clean_queries,
        )
        conn.execute(
            """
            UPDATE autonomous_research_cycles
            SET status = 'running', current_round = ?, stop_reason = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE research_id = ?
            """,
            (round_number, research_id),
        )
        conn.execute(
            "UPDATE researches SET status = 'running' WHERE id = ?",
            (research_id,),
        )
        _event(
            conn,
            research_id,
            "autonomous_round_added",
            {
                "round": round_number,
                "rationale": rationale.strip(),
                "queries": clean_queries,
                "batch_ids": batch_ids,
            },
        )
    return get_cycle_state(research_id)


def normalize_tracked_url(url: str) -> str:
    parsed = urlsplit(url.strip())
    scheme = parsed.scheme.lower()
    network_location = parsed.netloc.lower()
    path = parsed.path.rstrip("/") or "/"
    return urlunsplit((scheme, network_location, path, parsed.query, ""))


def claim_cycle_url(
    research_id: str,
    url: str,
    round_number: int,
    batch_id: str,
    title: str = "",
) -> tuple[bool, str]:
    normalized_url = normalize_tracked_url(url)
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        row = refresh_cycle_limits_in_connection(conn, research_id)
        if row is None:
            return True, "not_autonomous"
        if row["status"] != "running":
            return False, row["stop_reason"] or row["status"]
        existing = conn.execute(
            """
            SELECT status FROM autonomous_research_urls
            WHERE research_id = ? AND normalized_url = ?
            """,
            (research_id, normalized_url),
        ).fetchone()
        if existing is not None:
            return False, "already_processed"
        usage = _usage(conn, research_id)
        if usage["page_reads"] >= row["max_page_reads"]:
            _set_limit_reached(conn, row, "max_page_reads")
            return False, "max_page_reads"
        conn.execute(
            """
            INSERT INTO autonomous_research_urls (
                research_id, normalized_url, url, status, round_number,
                batch_id, title
            ) VALUES (?, ?, ?, 'reading', ?, ?, ?)
            """,
            (research_id, normalized_url, url, round_number, batch_id, title),
        )
    return True, "claimed"


def finish_cycle_url(
    research_id: str,
    url: str,
    *,
    succeeded: bool,
    error: str | None = None,
) -> None:
    normalized_url = normalize_tracked_url(url)
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.execute(
            """
            UPDATE autonomous_research_urls
            SET status = ?, last_error = ?, updated_at = CURRENT_TIMESTAMP
            WHERE research_id = ? AND normalized_url = ? AND status = 'reading'
            """,
            (
                "ok" if succeeded else "error",
                None if succeeded else str(error or "UnknownError")[:500],
                research_id,
                normalized_url,
            ),
        )
        if cursor.rowcount != 1:
            raise RuntimeError("Состояние URL изменилось во время чтения")


def finish_cycle_round_if_done(
    research_id: str,
    round_number: int,
    max_attempts: int,
) -> None:
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        row = _cycle_row(conn, research_id)
        if row is None:
            return
        unfinished = conn.execute(
            """
            SELECT COUNT(*)
            FROM research_batches
            WHERE research_id = ? AND autonomous_round = ?
              AND (
                status IN ('pending', 'running')
                OR (status = 'failed' AND attempts < ?)
              )
            """,
            (research_id, round_number, max_attempts),
        ).fetchone()[0]
        if unfinished:
            return

        conn.execute(
            """
            UPDATE autonomous_research_rounds
            SET status = 'completed', completed_at = CURRENT_TIMESTAMP
            WHERE research_id = ? AND round_number = ?
              AND status IN ('running', 'stopped', 'limit_reached')
            """,
            (research_id, round_number),
        )

        row = refresh_cycle_limits_in_connection(conn, research_id)
        if row["status"] == "limit_reached":
            new_status = "limit_reached"
            reason = row["stop_reason"]
        elif row["status"] != "running":
            new_status = row["status"]
            reason = row["stop_reason"]
        elif round_number >= row["max_rounds"]:
            new_status = "limit_reached"
            reason = "max_rounds"
        else:
            new_status = "awaiting_analysis"
            reason = "round_completed"
        conn.execute(
            """
            UPDATE autonomous_research_cycles
            SET status = ?, stop_reason = ?, updated_at = CURRENT_TIMESTAMP
            WHERE research_id = ?
            """,
            (new_status, reason, research_id),
        )
        research_status = {
            "awaiting_analysis": "running",
            "completed": "completed",
            "limit_reached": "limit_reached",
        }.get(new_status)
        if research_status is not None:
            conn.execute(
                "UPDATE researches SET status = ? WHERE id = ?",
                (research_status, research_id),
            )
        _event(
            conn,
            research_id,
            "autonomous_round_completed",
            {"round": round_number, "next_status": new_status},
        )


def stop_cycle(research_id: str, reason: str) -> dict[str, Any]:
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("Нужно указать причину остановки")
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        row = _cycle_row(conn, research_id)
        if row is None:
            raise ValueError("Автономный цикл не найден")
        if row["status"] in TERMINAL_STATUSES:
            raise ValueError("Завершённый цикл нельзя остановить")
        if row["status"] != "stopped":
            conn.execute(
                """
                UPDATE autonomous_research_cycles
                SET status = 'stopped', stop_reason = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE research_id = ?
                """,
                (reason.strip(), research_id),
            )
            conn.execute(
                "UPDATE researches SET status = 'stopped' WHERE id = ?",
                (research_id,),
            )
            conn.execute(
                """
                UPDATE autonomous_research_rounds
                SET status = 'stopped'
                WHERE research_id = ? AND round_number = ? AND status = 'running'
                """,
                (research_id, row["current_round"]),
            )
            _event(
                conn,
                research_id,
                "autonomous_cycle_stopped",
                {"reason": reason.strip()},
            )
    return get_cycle_state(research_id)


def resume_cycle(
    research_id: str,
    *,
    max_rounds: int | None = None,
    max_search_queries: int | None = None,
    max_page_reads: int | None = None,
    max_seconds: int | None = None,
) -> dict[str, Any]:
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        row = _cycle_row(conn, research_id)
        if row is None:
            raise ValueError("Автономный цикл не найден")
        if row["status"] not in {"stopped", "limit_reached"}:
            raise ValueError("Возобновить можно только остановленный цикл")

        requested_limits = {
            "max_rounds": max_rounds,
            "max_search_queries": max_search_queries,
            "max_page_reads": max_page_reads,
            "max_seconds": max_seconds,
        }
        changed_limits = {}
        for name, value in requested_limits.items():
            if value is None:
                continue
            minimum, maximum = LIMIT_FIELDS[name]
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"Некорректное ограничение {name}")
            if value < row[name]:
                raise ValueError(f"Нельзя уменьшать ограничение {name}")
            if value > row[name]:
                changed_limits[name] = value

        if row["status"] == "limit_reached" and not changed_limits:
            raise ValueError(
                "Для продолжения после лимита явно увеличьте исчерпанный бюджет"
            )
        if changed_limits:
            assignments = ", ".join(f"{name} = ?" for name in changed_limits)
            conn.execute(
                f"""
                UPDATE autonomous_research_cycles
                SET {assignments}, updated_at = CURRENT_TIMESTAMP
                WHERE research_id = ?
                """,
                (*changed_limits.values(), research_id),
            )
            row = _cycle_row(conn, research_id)

        usage = _usage(conn, research_id)
        exhausted = None
        if usage["elapsed_seconds"] >= row["max_seconds"]:
            exhausted = "max_seconds"
        elif usage["page_reads"] >= row["max_page_reads"]:
            exhausted = "max_page_reads"
        elif usage["search_operations"] >= row["max_search_queries"]:
            exhausted = "max_search_queries"
        if exhausted is not None:
            raise ValueError(
                f"Нельзя возобновить цикл: исчерпан лимит {exhausted}"
            )

        unfinished = conn.execute(
            """
            SELECT COUNT(*) FROM research_batches
            WHERE research_id = ? AND autonomous_round = ?
              AND (
                status IN ('pending', 'running')
                OR (status = 'failed' AND attempts < ?)
              )
            """,
            (research_id, row["current_round"], row["max_attempts"]),
        ).fetchone()[0]
        if not unfinished and row["current_round"] >= row["max_rounds"]:
            raise ValueError("Нельзя возобновить цикл: исчерпан лимит max_rounds")
        new_status = "running" if unfinished else "awaiting_analysis"
        conn.execute(
            """
            UPDATE autonomous_research_cycles
            SET status = ?, stop_reason = NULL, updated_at = CURRENT_TIMESTAMP
            WHERE research_id = ?
            """,
            (new_status, research_id),
        )
        conn.execute(
            "UPDATE researches SET status = 'running' WHERE id = ?",
            (research_id,),
        )
        if unfinished:
            conn.execute(
                """
                UPDATE autonomous_research_rounds
                SET status = 'running', completed_at = NULL
                WHERE research_id = ? AND round_number = ?
                  AND status IN ('stopped', 'limit_reached')
                """,
                (research_id, row["current_round"]),
            )
        _event(
            conn,
            research_id,
            "autonomous_cycle_resumed",
            {"status": new_status, "limits_extended": changed_limits},
        )
    return get_cycle_state(research_id)


def complete_cycle(research_id: str, reason: str) -> dict[str, Any]:
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("Нужно указать причину завершения")
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        row = _cycle_row(conn, research_id)
        if row is None:
            raise ValueError("Автономный цикл не найден")
        if row["status"] == "completed":
            already_completed = True
        else:
            already_completed = False
        if (
            not already_completed
            and row["status"] not in {"awaiting_analysis", "stopped"}
        ):
            raise ValueError("Сначала дождитесь завершения раунда или остановите цикл")
        if not already_completed:
            unfinished = conn.execute(
                """
                SELECT COUNT(*) FROM research_batches
                WHERE research_id = ? AND autonomous_round IS NOT NULL
                  AND (
                    status IN ('pending', 'running')
                    OR (status = 'failed' AND attempts < ?)
                  )
                """,
                (research_id, row["max_attempts"]),
            ).fetchone()[0]
            if unfinished:
                raise ValueError("Нельзя завершить цикл с незавершёнными подзадачами")
            conn.execute(
                """
                UPDATE autonomous_research_cycles
                SET status = 'completed', stop_reason = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE research_id = ?
                """,
                (reason.strip(), research_id),
            )
            conn.execute(
                "UPDATE researches SET status = 'completed' WHERE id = ?",
                (research_id,),
            )
            _event(
                conn,
                research_id,
                "autonomous_cycle_completed",
                {"reason": reason.strip()},
            )
    return get_cycle_state(research_id)


def get_run_policy(research_id: str) -> dict[str, Any] | None:
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        row = refresh_cycle_limits_in_connection(conn, research_id)
        if row is None:
            return None
        return {
            "status": row["status"],
            "current_round": row["current_round"],
            "max_attempts": row["max_attempts"],
        }


def _state_from_connection(
    conn: sqlite3.Connection, research_id: str
) -> dict[str, Any]:
    row = _cycle_row(conn, research_id)
    if row is None:
        raise ValueError("Автономный цикл не найден")
    usage = _usage(conn, research_id)
    rounds = [
        dict(item)
        for item in conn.execute(
            """
            SELECT round_number, rationale, status, created_at, completed_at
            FROM autonomous_research_rounds
            WHERE research_id = ? ORDER BY round_number
            """,
            (research_id,),
        )
    ]
    queries = [
        dict(item)
        for item in conn.execute(
            """
            SELECT id, query, query_reason AS reason, autonomous_round AS round,
                   status, attempts, last_error, created_at, updated_at
            FROM research_batches
            WHERE research_id = ? AND autonomous_round IS NOT NULL
            ORDER BY rowid
            """,
            (research_id,),
        )
    ]
    urls = [
        dict(item)
        for item in conn.execute(
            """
            SELECT url, normalized_url, status, round_number AS round,
                   batch_id, title, last_error, created_at, updated_at
            FROM autonomous_research_urls
            WHERE research_id = ? ORDER BY rowid
            """,
            (research_id,),
        )
    ]
    limits = {
        name: row[name]
        for name in (
            "max_rounds",
            "max_search_queries",
            "max_page_reads",
            "max_new_queries_per_round",
            "max_seconds",
            "max_attempts",
        )
    }
    remaining = {
        "rounds": max(0, row["max_rounds"] - row["current_round"]),
        "search_queries": max(
            0, row["max_search_queries"] - usage["search_operations"]
        ),
        "page_reads": max(0, row["max_page_reads"] - usage["page_reads"]),
        "seconds": max(0, row["max_seconds"] - usage["elapsed_seconds"]),
    }
    return {
        "research_id": research_id,
        "status": row["status"],
        "current_round": row["current_round"],
        "stop_reason": row["stop_reason"],
        "limits": limits,
        "usage": {
            **usage,
            "new_records": row["new_records"],
            "existing_records": row["existing_records"],
        },
        "remaining": remaining,
        "rounds": rounds,
        "queries": queries,
        "processed_urls": urls,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def get_cycle_state(research_id: str) -> dict[str, Any]:
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        refresh_cycle_limits_in_connection(conn, research_id)
        return _state_from_connection(conn, research_id)


def read_cycle_state(research_id: str) -> dict[str, Any]:
    """Return the persisted cycle state without reconciling or applying limits."""
    database_uri = f"{storage.DB_PATH.as_uri()}?mode=ro"
    with closing(
        sqlite3.connect(database_uri, uri=True, timeout=10)
    ) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        return _state_from_connection(conn, research_id)
