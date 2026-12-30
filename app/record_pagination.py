from __future__ import annotations

import base64
import hashlib
import hmac
import json
import sqlite3
from contextlib import closing
from typing import Any

from app import storage

CURSOR_VERSION = 1


class InvalidCursorError(ValueError):
    pass


def _encode_cursor(research_id: str, after_rowid: int, snapshot_rowid: int) -> str:
    payload = json.dumps(
        {
            "v": CURSOR_VERSION,
            "research_id": research_id,
            "after": after_rowid,
            "snapshot": snapshot_rowid,
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    checksum = hashlib.sha256(payload).digest()[:12]
    return base64.urlsafe_b64encode(payload + checksum).rstrip(b"=").decode("ascii")


def _decode_cursor(cursor: str, research_id: str) -> tuple[int, int]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        decoded = base64.b64decode(padded, altchars=b"-_", validate=True)
        if len(decoded) <= 12:
            raise ValueError
        payload, checksum = decoded[:-12], decoded[-12:]
        if not hmac.compare_digest(hashlib.sha256(payload).digest()[:12], checksum):
            raise ValueError
        data = json.loads(payload.decode("utf-8"))
    except (ValueError, UnicodeError, json.JSONDecodeError) as error:
        raise InvalidCursorError("Некорректный курсор записей") from error

    if (
        not isinstance(data, dict)
        or data.get("v") != CURSOR_VERSION
        or data.get("research_id") != research_id
        or type(data.get("after")) is not int
        or type(data.get("snapshot")) is not int
        or data["after"] < 0
        or data["snapshot"] < data["after"]
    ):
        raise InvalidCursorError("Курсор не соответствует исследованию")
    return data["after"], data["snapshot"]


def _record_from_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "research_id": row["research_id"],
        "record_type": row["record_type"],
        "data": json.loads(row["data_json"]),
        "source_url": row["source_url"],
        "review_status": row["review_status"],
        "created_at": row["created_at"],
    }


def get_extracted_records_page(
    research_id: str,
    *,
    limit: int = 100,
    cursor: str | None = None,
) -> dict[str, Any]:
    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("limit должен быть от 1 до 500")

    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row
        if cursor:
            after_rowid, snapshot_rowid = _decode_cursor(cursor, research_id)
        else:
            after_rowid = 0
            snapshot_rowid = int(
                conn.execute(
                    """
                    SELECT COALESCE(MAX(rowid), 0)
                    FROM extracted_records
                    WHERE research_id = ?
                    """,
                    (research_id,),
                ).fetchone()[0]
            )

        rows = conn.execute(
            """
            SELECT rowid AS cursor_rowid, *
            FROM extracted_records
            WHERE research_id = ? AND rowid > ? AND rowid <= ?
            ORDER BY rowid ASC
            LIMIT ?
            """,
            (research_id, after_rowid, snapshot_rowid, limit + 1),
        ).fetchall()
        total_count = int(
            conn.execute(
                """
                SELECT COUNT(*)
                FROM extracted_records
                WHERE research_id = ? AND rowid <= ?
                """,
                (research_id, snapshot_rowid),
            ).fetchone()[0]
        )
        from app.object_quality import evaluate_object
        qualities = {row['id']:evaluate_object(conn,row['id']) for row in rows[:limit]}

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    next_cursor = None
    if has_more and page_rows:
        next_cursor = _encode_cursor(
            research_id,
            int(page_rows[-1]["cursor_rowid"]),
            snapshot_rowid,
        )
    return {
        "research_id": research_id,
        "count": len(page_rows),
        "total_count": total_count,
        "records": [{**_record_from_row(row), 'stored_review_status':row['review_status'],
                     'review_status':qualities[row['id']]['review_status'],
                     'quality':qualities[row['id']]} for row in page_rows],
        "has_more": has_more,
        "next_cursor": next_cursor,
    }
