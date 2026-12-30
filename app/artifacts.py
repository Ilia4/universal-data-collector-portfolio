from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from app import storage
from app.exporter import export_research_records

DEFAULT_PENDING_TTL_SECONDS = 7 * 24 * 60 * 60
DELIVERED_RETENTION_SECONDS = 24 * 60 * 60


def artifact_root() -> Path:
    root = Path(
        os.getenv(
            "UDC_ARTIFACT_ROOT",
            str(storage.DB_PATH.parent / "artifacts"),
        )
    ).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    return root


def _safe_path(path: str | Path) -> Path:
    resolved = Path(path).expanduser().resolve()
    if not resolved.is_relative_to(artifact_root()):
        raise ValueError("Путь артефакта выходит за управляемый каталог")
    return resolved


def create_export_artifact(
    research_id: str,
    export_format: str,
    *,
    ttl_seconds: int = DEFAULT_PENDING_TTL_SECONDS,
    owner: str = "hermes",
) -> dict:
    if not 300 <= ttl_seconds <= 7 * 24 * 60 * 60:
        raise ValueError("ttl_seconds должен быть от 300 до 604800")
    artifact_id = str(uuid4())
    directory = artifact_root() / research_id
    directory.mkdir(parents=True, exist_ok=True)
    path = _safe_path(directory / f"{artifact_id}.{export_format}")
    result = export_research_records(research_id, export_format, path)
    expires_at = (datetime.now(UTC) + timedelta(seconds=ttl_seconds)).isoformat()
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as connection, connection:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute(
            """
            INSERT INTO research_artifacts (
                id, research_id, path, artifact_format, owner, purpose,
                status, size_bytes, expires_at
            ) VALUES (?, ?, ?, ?, ?, 'export', 'ready', ?, ?)
            """,
            (
                artifact_id,
                research_id,
                str(path),
                export_format,
                owner,
                path.stat().st_size,
                expires_at,
            ),
        )
    return {
        "artifact_id": artifact_id,
        "research_id": research_id,
        "format": export_format,
        "status": "ready",
        "rows": result.record_count,
        "columns": result.column_count,
        "size_bytes": path.stat().st_size,
        "expires_at": expires_at,
    }


def get_artifact(research_id: str, artifact_id: str) -> dict:
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH)) as connection:
        connection.row_factory = sqlite3.Row
        row = connection.execute(
            """
            SELECT * FROM research_artifacts
            WHERE id = ? AND research_id = ?
            """,
            (artifact_id, research_id),
        ).fetchone()
    if row is None:
        raise ValueError("Артефакт не найден")
    result = dict(row)
    result["path"] = str(_safe_path(result["path"]))
    return result


def confirm_artifact_delivered(research_id: str, artifact_id: str) -> dict:
    artifact = get_artifact(research_id, artifact_id)
    _safe_path(artifact["path"])
    if artifact["status"] == "ready":
        delivered_at = datetime.now(UTC)
        expires_at = (
            delivered_at + timedelta(seconds=DELIVERED_RETENTION_SECONDS)
        ).isoformat()
        with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as connection, connection:
            connection.execute(
                """
                UPDATE research_artifacts
                SET status = 'delivered', delivered_at = ?, expires_at = ?
                WHERE id = ? AND research_id = ? AND status = 'ready'
                """,
                (delivered_at.isoformat(), expires_at, artifact_id, research_id),
            )
        artifact = get_artifact(research_id, artifact_id)
    return {
        "artifact_id": artifact_id,
        "research_id": research_id,
        "status": artifact["status"],
        "expires_at": artifact["expires_at"],
    }


def cleanup_expired_artifacts(*, limit: int = 100) -> dict:
    if not 1 <= limit <= 1000:
        raise ValueError("limit должен быть от 1 до 1000")
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH, timeout=10)) as connection, connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT * FROM research_artifacts
            WHERE status IN ('ready', 'delivered') AND expires_at <= ?
            ORDER BY expires_at LIMIT ?
            """,
            (datetime.now(UTC).isoformat(), limit),
        ).fetchall()
        deleted = []
        for row in rows:
            _safe_path(row["path"]).unlink(missing_ok=True)
            connection.execute(
                """
                UPDATE research_artifacts
                SET status = CASE
                    WHEN status = 'delivered' THEN 'delivered_expired_deleted'
                    ELSE 'pending_expired_deleted'
                END
                WHERE id = ?
                """,
                (row["id"],),
            )
            deleted.append(row["id"])
    return {"deleted": len(deleted), "artifact_ids": deleted}
