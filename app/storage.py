import sqlite3
import os
from pathlib import Path
import json
import hashlib
from dataclasses import dataclass
from uuid import uuid4
from contextlib import closing, nullcontext

from app.contact_scope import validate_contact_scopes
from app.record_fingerprint import normalized_record_values, record_fingerprint

DB_PATH = Path(
    os.getenv(
        "UDC_DB_PATH",
        str(
            Path(__file__).resolve().parent.parent
            / "data"
            / "collector.db"
        )
    )
).expanduser().resolve()

RECORD_FINGERPRINT_MIGRATION = "record_fingerprints_v1"


class RecordFingerprintCollisionError(RuntimeError):
    """A SHA-256 key points to a record with different normalized data."""


@dataclass(frozen=True)
class SaveExtractedRecordResult:
    record_id: str
    created: bool


def _increment_cycle_record_counter(
    conn: sqlite3.Connection,
    research_id: str,
    *,
    created: bool,
) -> None:
    column = "new_records" if created else "existing_records"
    conn.execute(
        f"""
        UPDATE autonomous_research_cycles
        SET {column} = {column} + 1, updated_at = CURRENT_TIMESTAMP
        WHERE research_id = ?
        """,
        (research_id,),
    )


def _stored_record_values(row: sqlite3.Row) -> tuple[str, str, str, str]:
    data = json.loads(row["data_json"])
    if not isinstance(data, dict):
        raise ValueError("data_json должен содержать JSON-объект")
    return normalized_record_values(
        row["research_id"],
        row["record_type"],
        row["source_url"],
        data,
    )


def _fingerprint_record_id(
    conn: sqlite3.Connection,
    fingerprint: str,
    expected_values: tuple[str, str, str, str],
) -> str | None:
    row = conn.execute(
        """
        SELECT er.*
        FROM extracted_record_fingerprints AS fingerprint
        LEFT JOIN extracted_records AS er
          ON er.id = fingerprint.record_id
        WHERE fingerprint.fingerprint = ?
        """,
        (fingerprint,),
    ).fetchone()

    if row is None:
        return None
    if row["id"] is None:
        raise RecordFingerprintCollisionError(
            "Ключ дедупликации ссылается на отсутствующую запись"
        )

    try:
        stored_values = _stored_record_values(row)
    except (json.JSONDecodeError, TypeError, ValueError) as error:
        raise RecordFingerprintCollisionError(
            "Ключ дедупликации ссылается на некорректную запись"
        ) from error

    if stored_values != expected_values:
        raise RecordFingerprintCollisionError(
            "Обнаружена коллизия ключа дедупликации"
        )

    return row["id"]


def _migrate_record_fingerprints(conn: sqlite3.Connection) -> None:
    migration_exists = conn.execute(
        "SELECT 1 FROM schema_migrations WHERE name = ?",
        (RECORD_FINGERPRINT_MIGRATION,),
    ).fetchone()
    if migration_exists is not None:
        return

    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        SELECT id, research_id, record_type, data_json, source_url
        FROM extracted_records
        ORDER BY rowid
        """
    ).fetchall()

    for row in rows:
        try:
            data = json.loads(row["data_json"])
            if not isinstance(data, dict) or not data:
                continue
            expected_values = normalized_record_values(
                row["research_id"],
                row["record_type"],
                row["source_url"],
                data,
            )
            fingerprint = record_fingerprint(
                row["research_id"],
                row["record_type"],
                row["source_url"],
                data,
            )
        except (json.JSONDecodeError, TypeError, ValueError):
            continue

        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO extracted_record_fingerprints (
                fingerprint, record_id, research_id
            )
            VALUES (?, ?, ?)
            """,
            (fingerprint, row["id"], row["research_id"]),
        )
        if cursor.rowcount == 0:
            existing_record_id = _fingerprint_record_id(
                conn,
                fingerprint,
                expected_values,
            )
            if existing_record_id is None:
                raise RecordFingerprintCollisionError(
                    "Запись уже связана с другим ключом дедупликации"
                )

    conn.execute(
        "INSERT OR IGNORE INTO schema_migrations (name) VALUES (?)",
        (RECORD_FINGERPRINT_MIGRATION,),
    )


def _migrate_fact_evidence_history(conn: sqlite3.Connection) -> None:
    columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(record_fact_evidence)").fetchall()
    }
    additions = {
        "record_value_json": "TEXT",
        "matches_record_value": "INTEGER NOT NULL DEFAULT 1",
        "is_current": "INTEGER NOT NULL DEFAULT 1",
        "supersedes_id": "TEXT",
        "source_snapshot_url": "TEXT",
        "source_content_hash": "TEXT",
    }
    for column, definition in additions.items():
        if column not in columns:
            conn.execute(
                f"ALTER TABLE record_fact_evidence ADD COLUMN {column} {definition}"
            )


def _ensure_column(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    definition: str,
) -> None:
    columns = {
        row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
    }
    if column not in columns:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def init_db():
    DB_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS researches (
                id TEXT PRIMARY KEY,
                task TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'new',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                research_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id)
                    REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS extracted_records (
                id TEXT PRIMARY KEY,
                research_id TEXT NOT NULL,
                record_type TEXT NOT NULL,
                data_json TEXT NOT NULL,
                source_url TEXT NOT NULL,
                review_status TEXT NOT NULL DEFAULT 'needs_review',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id)
                    REFERENCES researches(id)
            )
        """)

        _ensure_column(
            conn,
            "extracted_records",
            "review_status",
            "TEXT NOT NULL DEFAULT 'needs_review'",
        )

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_extracted_records_research
            ON extracted_records(research_id)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS page_snapshots (
                normalized_url TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                final_url TEXT NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                text TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                http_status INTEGER NOT NULL,
                content_type TEXT NOT NULL,
                source_method TEXT NOT NULL DEFAULT 'http',
                fetched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                last_accessed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS research_page_reads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                research_id TEXT,
                normalized_url TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                source_method TEXT NOT NULL,
                cache_hit INTEGER NOT NULL DEFAULT 0,
                read_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id) REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_research_page_reads_research
            ON research_page_reads(research_id, normalized_url)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS research_telemetry (
                id TEXT PRIMARY KEY,
                research_id TEXT NOT NULL,
                category TEXT NOT NULL,
                input_tokens INTEGER NOT NULL DEFAULT 0,
                output_tokens INTEGER NOT NULL DEFAULT 0,
                cache_read_tokens INTEGER NOT NULL DEFAULT 0,
                measured INTEGER NOT NULL,
                source TEXT NOT NULL,
                operation_id TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id) REFERENCES researches(id),
                UNIQUE (research_id, operation_id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_research_telemetry_research
            ON research_telemetry(research_id, category)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS research_token_budgets (
                research_id TEXT PRIMARY KEY,
                max_total_tokens INTEGER NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id) REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS research_artifacts (
                id TEXT PRIMARY KEY,
                research_id TEXT NOT NULL,
                path TEXT NOT NULL,
                artifact_format TEXT NOT NULL,
                owner TEXT NOT NULL,
                purpose TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'ready',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                expires_at TEXT NOT NULL,
                delivered_at TEXT,
                FOREIGN KEY (research_id) REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_research_artifacts_expiry
            ON research_artifacts(status, expires_at)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS search_cache (
                cache_key TEXT PRIMARY KEY,
                query TEXT NOT NULL,
                result_json TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                last_accessed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                name TEXT PRIMARY KEY,
                applied_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS extracted_record_fingerprints (
                fingerprint TEXT PRIMARY KEY,
                record_id TEXT NOT NULL UNIQUE,
                research_id TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (record_id)
                    REFERENCES extracted_records(id)
                    ON DELETE CASCADE,
                FOREIGN KEY (research_id)
                    REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_extracted_record_fingerprints_research
            ON extracted_record_fingerprints(research_id)
        """)

        _migrate_record_fingerprints(conn)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS record_fact_evidence (
                id TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL UNIQUE,
                research_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                field_path TEXT NOT NULL,
                value_json TEXT NOT NULL,
                record_value_json TEXT,
                matches_record_value INTEGER NOT NULL DEFAULT 1,
                source_url TEXT NOT NULL,
                excerpt TEXT NOT NULL DEFAULT '',
                checked_at TEXT NOT NULL,
                verification_result TEXT NOT NULL,
                doubt_reason TEXT,
                source_accessible INTEGER NOT NULL,
                source_readable INTEGER NOT NULL,
                subject_match INTEGER,
                field_match INTEGER,
                source_type TEXT NOT NULL DEFAULT 'unknown',
                publication_date TEXT,
                source_updated_at TEXT,
                potentially_outdated INTEGER NOT NULL DEFAULT 0,
                source_snapshot_url TEXT,
                source_content_hash TEXT,
                is_current INTEGER NOT NULL DEFAULT 1,
                supersedes_id TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id)
                    REFERENCES researches(id),
                FOREIGN KEY (record_id)
                    REFERENCES extracted_records(id)
                    ON DELETE CASCADE
            )
        """)

        _migrate_fact_evidence_history(conn)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_record_fact_evidence_research_record
            ON record_fact_evidence(research_id, record_id)
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_record_fact_evidence_field
            ON record_fact_evidence(record_id, field_path)
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_record_fact_evidence_current_source
            ON record_fact_evidence(
                research_id, record_id, field_path, source_url, is_current
            )
        """)

        # Conservative metadata backfill: original JSON/source rows remain
        # untouched. Legacy evidence without a bound snapshot remains visible
        # in verification reports but cannot keep a record verified.
        conn.execute("""
            UPDATE extracted_records
            SET review_status = 'needs_review'
            WHERE review_status != 'needs_review'
              AND NOT EXISTS (
                  SELECT 1 FROM record_fact_evidence AS evidence
                  JOIN page_snapshots AS snapshot
                    ON snapshot.normalized_url = evidence.source_snapshot_url
                   AND snapshot.content_hash = evidence.source_content_hash
                  WHERE evidence.record_id = extracted_records.id
                    AND evidence.is_current = 1
                    AND evidence.verification_result = 'source_supported'
                    AND evidence.matches_record_value = 1
                    AND evidence.source_accessible = 1
                    AND evidence.source_readable = 1
                    AND evidence.subject_match = 1
                    AND evidence.field_match = 1
              )
        """)
        conn.execute("""
            UPDATE extracted_records
            SET review_status = 'partially_verified'
            WHERE review_status = 'verified'
              AND EXISTS (
                  SELECT 1 FROM record_fact_evidence AS evidence
                  WHERE evidence.record_id = extracted_records.id
                    AND evidence.is_current = 1
                    AND (
                        evidence.source_content_hash IS NULL
                        OR evidence.verification_result = 'conflicting'
                        OR evidence.matches_record_value = 0
                    )
              )
        """)
        conn.execute("""
            UPDATE extracted_records
            SET review_status = 'partially_verified'
            WHERE review_status = 'needs_review'
              AND EXISTS (
                  SELECT 1 FROM record_fact_evidence AS evidence
                  WHERE evidence.record_id = extracted_records.id
                    AND evidence.is_current = 1
                    AND evidence.verification_result = 'source_supported'
                    AND evidence.matches_record_value = 1
                    AND evidence.source_accessible = 1
                    AND evidence.source_readable = 1
                    AND evidence.subject_match = 1
                    AND evidence.field_match = 1
                    AND evidence.source_content_hash IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM page_snapshots AS snapshot
                        WHERE snapshot.normalized_url = evidence.source_snapshot_url
                          AND snapshot.content_hash = evidence.source_content_hash
                    )
              )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS research_batches (
                id TEXT PRIMARY KEY,
                research_id TEXT NOT NULL,
                query TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id)
                    REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_research_batches_research_status
            ON research_batches(research_id, status)
        """)

        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS
            idx_research_batches_unique_query
            ON research_batches(research_id, query)
        """)

        # Миграция: запоминаем владельца подзадачи
        columns = {
            row[1]
            for row in conn.execute(
                "PRAGMA table_info(research_batches)"
            )
        }

        if "claimed_by_job_id" not in columns:
            conn.execute("""
                ALTER TABLE research_batches
                ADD COLUMN claimed_by_job_id TEXT
            """)

        if "autonomous_round" not in columns:
            conn.execute("""
                ALTER TABLE research_batches
                ADD COLUMN autonomous_round INTEGER
            """)

        if "query_reason" not in columns:
            conn.execute("""
                ALTER TABLE research_batches
                ADD COLUMN query_reason TEXT
            """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_research_batches_autonomous_round
            ON research_batches(research_id, autonomous_round)
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS autonomous_research_cycles (
                research_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                current_round INTEGER NOT NULL DEFAULT 0,
                max_rounds INTEGER NOT NULL,
                max_search_queries INTEGER NOT NULL,
                max_page_reads INTEGER NOT NULL,
                max_new_queries_per_round INTEGER NOT NULL,
                max_seconds INTEGER NOT NULL,
                max_attempts INTEGER NOT NULL,
                new_records INTEGER NOT NULL DEFAULT 0,
                existing_records INTEGER NOT NULL DEFAULT 0,
                stop_reason TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id) REFERENCES researches(id)
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS autonomous_research_rounds (
                id TEXT PRIMARY KEY,
                research_id TEXT NOT NULL,
                round_number INTEGER NOT NULL,
                rationale TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'running',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                completed_at TEXT,
                FOREIGN KEY (research_id) REFERENCES researches(id),
                UNIQUE (research_id, round_number)
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS autonomous_research_urls (
                research_id TEXT NOT NULL,
                normalized_url TEXT NOT NULL,
                url TEXT NOT NULL,
                status TEXT NOT NULL,
                round_number INTEGER NOT NULL,
                batch_id TEXT NOT NULL,
                title TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (research_id) REFERENCES researches(id),
                FOREIGN KEY (batch_id) REFERENCES research_batches(id),
                PRIMARY KEY (research_id, normalized_url)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_autonomous_research_urls_status
            ON autonomous_research_urls(research_id, status)
        """)


    return DB_PATH

def create_research(task: str) -> str:
    research_id= str(uuid4())

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute(
            """
            INSERT INTO researches (id, task, status)
            VALUES (?, ?, ?)
            """,
            (research_id, task, "new")
        )

    return research_id

def add_event(
    research_id: str,
    event_type: str,
    payload: dict
) -> int:

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")

        cursor = conn.execute(
            """
            INSERT INTO events (
                research_id,
                event_type,
                payload
            )
            VALUES (?, ?, ?)
            """,
            (
                research_id,
                event_type,
                json.dumps(payload, ensure_ascii=False)
            )
        )

        return cursor.lastrowid

def update_research_status(
    research_id: str,
    status: str
):
    allowed_status = {
        "new",
        "running",
        "completed",
        "failed",
        "stopped",
        "paused",
        "limit_reached",
    }

    if status not in allowed_status:
        raise ValueError("Неизвестный статус")

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        cursor = conn.execute(
            """
            UPDATE researches
            SET status = ?
            WHERE id = ?
            """,
            (status, research_id)
        )

        if cursor.rowcount == 0:
            raise ValueError("Исследование не найдено")

def get_research(research_id: str):
    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        research = conn.execute(
            """
            SELECT * FROM researches
            WHERE id = ?
            """,
            (research_id,)

        ).fetchone()

        if research is None:
            return None

        events = conn.execute(
            """
            SELECT * FROM events
            WHERE research_id = ?
            ORDER BY id
            """,
            (research_id,)
        ).fetchall()

        return {
            "research": dict(research),
            "events": [
                {
                    **dict(event),
                    "payload": json.loads(
                        event["payload"]
                    )
                }
                for event in events
            ]
        }

def save_extracted_record_with_status(
    research_id: str,
    record_type: str,
    data: dict,
    source_url: str,
    *,
    _connection: sqlite3.Connection | None = None,
) -> SaveExtractedRecordResult:
    if not research_id:
        raise ValueError("Не указан research_id")

    if not record_type.strip():
        raise ValueError("Не указан тип объекта")

    if not isinstance(data, dict) or not data:
        raise ValueError("Данные должны быть непустым словарём")

    validate_contact_scopes(data)

    if not source_url.strip():
        raise ValueError("Не указан источник")

    if _connection is None:
        init_db()

    clean_record_type = record_type.strip()
    clean_source_url = source_url.strip()
    expected_values = normalized_record_values(
        research_id,
        clean_record_type,
        clean_source_url,
        data,
    )
    fingerprint = record_fingerprint(
        research_id,
        clean_record_type,
        clean_source_url,
        data,
    )
    record_id = str(uuid4())

    manager = closing(sqlite3.connect(DB_PATH, timeout=10)) if _connection is None else nullcontext(_connection)
    with manager as conn, (conn if _connection is None else nullcontext()):
        conn.row_factory = sqlite3.Row
        if _connection is None:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("BEGIN IMMEDIATE")

        existing_record_id = _fingerprint_record_id(
            conn,
            fingerprint,
            expected_values,
        )
        if existing_record_id is not None:
            _increment_cycle_record_counter(
                conn, research_id, created=False
            )
            return SaveExtractedRecordResult(
                record_id=existing_record_id,
                created=False,
            )

        conn.execute("""
            INSERT INTO extracted_records (
                id,
                research_id,
                record_type,
                data_json,
                source_url
            )
            VALUES (?, ?, ?, ?, ?)
        """, (
            record_id,
            research_id,
            clean_record_type,
            json.dumps(data, ensure_ascii=False),
            clean_source_url,
        ))

        conn.execute(
            """
            INSERT INTO extracted_record_fingerprints (
                fingerprint, record_id, research_id
            )
            VALUES (?, ?, ?)
            """,
            (fingerprint, record_id, research_id),
        )

        _increment_cycle_record_counter(
            conn, research_id, created=True
        )

    return SaveExtractedRecordResult(record_id=record_id, created=True)


def save_extracted_record(
    research_id: str,
    record_type: str,
    data: dict,
    source_url: str,
) -> str:
    return save_extracted_record_with_status(
        research_id=research_id,
        record_type=record_type,
        data=data,
        source_url=source_url,
    ).record_id


def get_extracted_records(research_id: str) -> list[dict]:
    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        with closing(conn.execute("""
                SELECT *
                FROM extracted_records
                WHERE research_id = ?
                ORDER BY rowid
            """, (research_id,))) as cursor:
            rows = cursor.fetchall()
        from app.object_quality import evaluate_object
        qualities = {row['id']: evaluate_object(conn, row['id']) for row in rows}

    records = []

    for row in rows:
        records.append({
            "id": row["id"],
            "research_id": row["research_id"],
            "record_type": row["record_type"],
            "data": json.loads(row["data_json"]),
            "source_url": row["source_url"],
            "review_status": qualities[row['id']]['review_status'],
            "stored_review_status": row["review_status"],
            "quality": qualities[row['id']],
            "created_at": row["created_at"]
        })

    return records


def save_page_snapshot(
    *,
    normalized_url: str,
    url: str,
    final_url: str,
    title: str,
    text: str,
    http_status: int,
    content_type: str,
    source_method: str = "http",
    research_id: str | None = None,
    cache_hit: bool = False,
) -> dict:
    """Persist a successfully read page and optionally link it to a research."""

    if source_method not in {"http", "browser"}:
        raise ValueError("source_method должен быть http или browser")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Текст прочитанной страницы пуст")
    content_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            """
            INSERT INTO page_snapshots (
                normalized_url, url, final_url, title, text, content_hash,
                http_status, content_type, source_method, fetched_at,
                last_accessed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT(normalized_url) DO UPDATE SET
                url = excluded.url,
                final_url = excluded.final_url,
                title = excluded.title,
                text = excluded.text,
                content_hash = excluded.content_hash,
                http_status = excluded.http_status,
                content_type = excluded.content_type,
                source_method = excluded.source_method,
                fetched_at = CURRENT_TIMESTAMP,
                last_accessed_at = CURRENT_TIMESTAMP
            """,
            (
                normalized_url,
                url,
                final_url,
                title,
                text,
                content_hash,
                http_status,
                content_type,
                source_method,
            ),
        )
        if research_id is not None:
            if conn.execute(
                "SELECT 1 FROM researches WHERE id = ?", (research_id,)
            ).fetchone() is None:
                raise ValueError("Исследование для чтения страницы не найдено")
            conn.execute(
                """
                INSERT INTO research_page_reads (
                    research_id, normalized_url, content_hash,
                    source_method, cache_hit
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    research_id,
                    normalized_url,
                    content_hash,
                    source_method,
                    int(cache_hit),
                ),
            )
        affected_record_ids = [
            row[0]
            for row in conn.execute(
                """
                SELECT DISTINCT record_id FROM record_fact_evidence
                WHERE source_snapshot_url = ?
                  AND source_content_hash IS NOT NULL
                  AND source_content_hash != ?
                """,
                (normalized_url, content_hash),
            ).fetchall()
        ]
        if affected_record_ids:
            from app.fact_verification import recompute_record_review_status

            for record_id in affected_record_ids:
                recompute_record_review_status(conn, record_id)
        _prune_page_snapshot_cache(conn)
    return {"content_hash": content_hash, "source_method": source_method}


def get_page_snapshot(normalized_url: str, *, max_age_seconds: int | None = None):
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn:
        conn.row_factory = sqlite3.Row
        sql = "SELECT * FROM page_snapshots WHERE normalized_url = ?"
        params: list[object] = [normalized_url]
        if max_age_seconds is not None:
            sql += " AND fetched_at >= datetime('now', ?)"
            params.append(f"-{max_age_seconds} seconds")
        row = conn.execute(sql, params).fetchone()
    return dict(row) if row is not None else None


def touch_page_snapshot(
    normalized_url: str,
    *,
    research_id: str | None = None,
) -> None:
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.execute(
            """
            UPDATE page_snapshots SET last_accessed_at = CURRENT_TIMESTAMP
            WHERE normalized_url = ?
            """,
            (normalized_url,),
        )
        if research_id is not None:
            row = conn.execute(
                """
                SELECT content_hash, source_method FROM page_snapshots
                WHERE normalized_url = ?
                """,
                (normalized_url,),
            ).fetchone()
            if row is not None:
                conn.execute(
                    """
                    INSERT INTO research_page_reads (
                        research_id, normalized_url, content_hash,
                        source_method, cache_hit
                    ) VALUES (?, ?, ?, ?, 1)
                    """,
                    (research_id, normalized_url, row[0], row[1]),
                )
        _prune_page_snapshot_cache(conn)


def has_page_snapshot(normalized_url: str) -> bool:
    return get_page_snapshot(normalized_url) is not None


def get_cached_search(cache_key: str, *, max_age_seconds: int) -> dict | None:
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        row = conn.execute(
            """
            SELECT result_json FROM search_cache
            WHERE cache_key = ? AND created_at >= datetime('now', ?)
            """,
            (cache_key, f"-{max_age_seconds} seconds"),
        ).fetchone()
        if row is None:
            return None
        conn.execute(
            "UPDATE search_cache SET last_accessed_at = CURRENT_TIMESTAMP WHERE cache_key = ?",
            (cache_key,),
        )
    try:
        result = json.loads(row[0])
    except (json.JSONDecodeError, TypeError):
        return None
    return result if isinstance(result, dict) else None


def save_cached_search(cache_key: str, query: str, result: dict) -> None:
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.execute(
            """
            INSERT INTO search_cache (
                cache_key, query, result_json, created_at, last_accessed_at
            ) VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT(cache_key) DO UPDATE SET
                query = excluded.query,
                result_json = excluded.result_json,
                created_at = CURRENT_TIMESTAMP,
                last_accessed_at = CURRENT_TIMESTAMP
            """,
            (cache_key, query, json.dumps(result, ensure_ascii=False)),
        )
        _prune_search_cache(conn)


def _positive_cache_limit(name: str, default: int) -> int:
    try:
        return max(1, int(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


def _prune_page_snapshot_cache(conn: sqlite3.Connection) -> int:
    """Bound disposable page cache rows without deleting cited snapshots."""

    maximum = _positive_cache_limit("UDC_PAGE_CACHE_MAX_ROWS", 5000)
    excess = conn.execute(
        "SELECT MAX(COUNT(*) - ?, 0) FROM page_snapshots",
        (maximum,),
    ).fetchone()[0]
    if not excess:
        return 0
    cursor = conn.execute(
        """
        DELETE FROM page_snapshots
        WHERE normalized_url IN (
            SELECT snapshot.normalized_url
            FROM page_snapshots AS snapshot
            WHERE NOT EXISTS (
                SELECT 1 FROM record_fact_evidence AS evidence
                WHERE evidence.source_snapshot_url = snapshot.normalized_url
                  AND evidence.source_content_hash = snapshot.content_hash
            )
            ORDER BY snapshot.last_accessed_at, snapshot.fetched_at
            LIMIT ?
        )
        """,
        (excess,),
    )
    return cursor.rowcount


def _prune_search_cache(conn: sqlite3.Connection) -> int:
    maximum = _positive_cache_limit("UDC_SEARCH_CACHE_MAX_ROWS", 2000)
    excess = conn.execute(
        "SELECT MAX(COUNT(*) - ?, 0) FROM search_cache",
        (maximum,),
    ).fetchone()[0]
    if not excess:
        return 0
    cursor = conn.execute(
        """
        DELETE FROM search_cache WHERE cache_key IN (
            SELECT cache_key FROM search_cache
            ORDER BY last_accessed_at, created_at LIMIT ?
        )
        """,
        (excess,),
    )
    return cursor.rowcount


def update_record_review_status(
    conn: sqlite3.Connection,
    record_id: str,
    status: str,
) -> None:
    if status not in {"needs_review", "partially_verified", "verified"}:
        raise ValueError("Некорректный review_status")
    conn.execute(
        "UPDATE extracted_records SET review_status = ? WHERE id = ?",
        (status, record_id),
    )


def save_research_telemetry(
    research_id: str,
    *,
    category: str,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    measured: bool,
    source: str,
    operation_id: str | None = None,
) -> tuple[str, bool]:
    allowed_categories = {"main_agent", "subagent", "tool", "other"}
    if category not in allowed_categories:
        raise ValueError("Некорректная категория телеметрии")
    if any(type(value) is not int or value < 0 for value in (
        input_tokens, output_tokens, cache_read_tokens
    )):
        raise ValueError("Счётчики токенов должны быть неотрицательными целыми")
    if not source.strip():
        raise ValueError("Не указан источник телеметрии")
    init_db()
    event_id = str(uuid4())
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")
        if operation_id is not None:
            existing = conn.execute(
                """
                SELECT id FROM research_telemetry
                WHERE research_id = ? AND operation_id = ?
                """,
                (research_id, operation_id),
            ).fetchone()
            if existing is not None:
                return existing[0], False
        conn.execute(
            """
            INSERT INTO research_telemetry (
                id, research_id, category, input_tokens, output_tokens,
                cache_read_tokens, measured, source, operation_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id, research_id, category, input_tokens,
                output_tokens, cache_read_tokens, int(measured),
                source.strip(), operation_id,
            ),
        )
    return event_id, True


def set_research_token_budget(research_id: str, max_total_tokens: int) -> dict:
    if type(max_total_tokens) is not int or max_total_tokens < 1:
        raise ValueError("max_total_tokens должен быть положительным целым")
    init_db()
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        if conn.execute(
            "SELECT 1 FROM researches WHERE id = ?", (research_id,)
        ).fetchone() is None:
            raise ValueError("Исследование не найдено")
        conn.execute(
            """
            INSERT INTO research_token_budgets (research_id, max_total_tokens)
            VALUES (?, ?)
            ON CONFLICT(research_id) DO UPDATE SET
                max_total_tokens = excluded.max_total_tokens,
                updated_at = CURRENT_TIMESTAMP
            """,
            (research_id, max_total_tokens),
        )
    return {
        "research_id": research_id,
        "max_total_tokens": max_total_tokens,
        "mode": "monitoring_only",
        "notice": (
            "Лимит предупреждает о расходе, но не останавливает вызовы модели "
            "без интеграции с runtime hooks Hermes"
        ),
    }


def get_research_telemetry(research_id: str) -> dict:
    init_db()
    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row
        if conn.execute(
            "SELECT 1 FROM researches WHERE id = ?", (research_id,)
        ).fetchone() is None:
            raise ValueError("Исследование не найдено")
        rows = conn.execute(
            """
            SELECT category, measured, COUNT(*) AS events,
                   SUM(input_tokens) AS input_tokens,
                   SUM(output_tokens) AS output_tokens,
                   SUM(cache_read_tokens) AS cache_read_tokens
            FROM research_telemetry WHERE research_id = ?
            GROUP BY category, measured ORDER BY category, measured DESC
            """,
            (research_id,),
        ).fetchall()
        budget = conn.execute(
            "SELECT max_total_tokens FROM research_token_budgets WHERE research_id = ?",
            (research_id,),
        ).fetchone()
    items = [dict(row) for row in rows]
    used_tokens = sum(item["input_tokens"] + item["output_tokens"] for item in items)
    max_total_tokens = budget[0] if budget is not None else None
    warning_threshold = (
        max(1, int(max_total_tokens * 0.8))
        if max_total_tokens is not None else None
    )
    exceeded = max_total_tokens is not None and used_tokens > max_total_tokens
    warning = (
        max_total_tokens is not None and used_tokens >= warning_threshold
    )
    return {
        "research_id": research_id,
        "measured": [item for item in items if item["measured"]],
        "estimated": [item for item in items if not item["measured"]],
        "totals": {
            "events": sum(item["events"] for item in items),
            "input_tokens": sum(item["input_tokens"] for item in items),
            "output_tokens": sum(item["output_tokens"] for item in items),
            "cache_read_tokens": sum(item["cache_read_tokens"] for item in items),
        },
        "budget": {
            "mode": "monitoring_only",
            "max_total_tokens": max_total_tokens,
            "used_tokens": used_tokens,
            "remaining_tokens": (
                max(0, max_total_tokens - used_tokens)
                if max_total_tokens is not None else None
            ),
            "warning_threshold_tokens": warning_threshold,
            "warning": warning,
            "exceeded": exceeded,
            "enforced": False,
        },
    }

def add_research_batches(
    research_id: str,
    queries: list[str]
) -> list[str]:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if not isinstance(queries, list) or not queries:
        raise ValueError("Не указан список запросов")

    clean_queries = []

    for query in queries:
        if not isinstance(query, str) or len(query.strip()) < 2:
            raise ValueError("Некорректный поисковый запрос")

        query = query.strip()

        if query not in clean_queries:
            clean_queries.append(query)

    init_db()

    batch_ids = []

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")

        for query in clean_queries:
            batch_id = str(uuid4())

            cursor = conn.execute("""
                INSERT INTO research_batches (
                    id,
                    research_id,
                    query
                )
                VALUES (?, ?, ?)
                ON CONFLICT(research_id, query) DO NOTHING
            """, (
                batch_id,
                research_id,
                query
            ))

            if cursor.rowcount == 1:
                batch_ids.append(batch_id)

    return batch_ids


def get_research_batches(
    research_id: str
) -> list[dict]:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        rows = conn.execute("""
            SELECT
                id,
                research_id,
                query,
                status,
                attempts,
                last_error,
                claimed_by_job_id,
                autonomous_round,
                query_reason,
                created_at,
                updated_at
            FROM research_batches
            WHERE research_id = ?
            ORDER BY rowid
        """, (research_id,)).fetchall()

    return [dict(row) for row in rows]


def update_research_batch_status(
    batch_id: str,
    status: str,
    error: str | None = None
) -> None:

    transitions = {
        "pending": {"running"},
        "running": {"completed", "failed"},
        "failed": {"running"},
        "completed": set()
    }

    if status not in transitions:
        raise ValueError("Неизвестный статус подзадачи")

    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:

        row = conn.execute("""
            SELECT status
            FROM research_batches
            WHERE id = ?
        """, (batch_id,)).fetchone()

        if row is None:
            raise ValueError("Подзадача не найдена")

        old_status = row[0]

        if status not in transitions[old_status]:
            raise ValueError(
                f"Недопустимый переход: {old_status} -> {status}"
            )

        attempts_increment = 1 if status == "running" else 0

        last_error = (
            str(error)[:500]
            if status == "failed" and error is not None
            else None
        )

        cursor = conn.execute("""
            UPDATE research_batches
            SET
                status = ?,
                attempts = attempts + ?,
                last_error = ?,
                claimed_by_job_id = CASE
                    WHEN ? IN ('completed', 'failed') THEN NULL
                    ELSE claimed_by_job_id
                END,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ? AND status = ?
        """, (
            status,
            attempts_increment,
            last_error,
            status,
            batch_id,
            old_status
        ))

        if cursor.rowcount != 1:
            raise RuntimeError(
                "Статус подзадачи изменился во время обновления"
            )


def get_next_research_batch(
    research_id: str,
    max_attempts: int = 3
) -> dict | None:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if not isinstance(max_attempts, int) or max_attempts < 1:
        raise ValueError("Некорректное число попыток")

    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        row = conn.execute("""
            SELECT *
            FROM research_batches
            WHERE research_id = ?
              AND (
                  status = 'pending'
                  OR (
                      status = 'failed'
                      AND attempts < ?
                  )
              )
            ORDER BY
                CASE
                    WHEN status = 'pending' THEN 0
                    ELSE 1
                END,
                attempts ASC,
                rowid ASC
            LIMIT 1
        """, (research_id, max_attempts)).fetchone()

    if row is None:
        return None

    return dict(row)


def claim_next_research_batch(
    research_id: str,
    max_attempts: int = 3,
    job_id: str | None = None,
) -> dict | None:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if (
        isinstance(max_attempts, bool)
        or not isinstance(max_attempts, int)
        or max_attempts < 1
    ):
        raise ValueError("Некорректное число попыток")

    init_db()

    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn, conn:
        conn.row_factory = sqlite3.Row

        # Блокируем конкурирующие операции записи
        conn.execute("BEGIN IMMEDIATE")

        from app.autonomous_research import refresh_cycle_limits_in_connection

        cycle = refresh_cycle_limits_in_connection(conn, research_id)
        if cycle is not None and cycle["status"] != "running":
            return None

        round_filter = ""
        parameters: list[object] = [research_id, max_attempts]
        if cycle is not None:
            round_filter = "AND autonomous_round = ?"
            parameters.append(cycle["current_round"])

        row = conn.execute(f"""
            SELECT id
            FROM research_batches
            WHERE research_id = ?
              AND (
                  status = 'pending'
                  OR (
                      status = 'failed'
                      AND attempts < ?
                  )
              )
              {round_filter}
            ORDER BY
                CASE
                    WHEN status = 'pending' THEN 0
                    ELSE 1
                END,
                attempts ASC,
                rowid ASC
            LIMIT 1
        """, parameters).fetchone()

        if row is None:
            return None

        batch_id = row["id"]

        conn.execute("""
            UPDATE research_batches
            SET
                status = 'running',
                attempts = attempts + 1,
                last_error = NULL,
                claimed_by_job_id = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
        """, (job_id, batch_id))

        claimed = conn.execute("""
            SELECT *
            FROM research_batches
            WHERE id = ?
        """, (batch_id,)).fetchone()

        return dict(claimed)


def sync_research_batch_status(
    research_id: str,
    max_attempts: int = 3
) -> dict:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if type(max_attempts) is not int or max_attempts < 1:
        raise ValueError("Некорректный max_attempts")

    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.row_factory = sqlite3.Row

        conn.execute("BEGIN IMMEDIATE")

        research = conn.execute("""
            SELECT status
            FROM researches
            WHERE id = ?
        """, (research_id,)).fetchone()

        if research is None:
            raise ValueError("Исследование не найдено")

        rows = conn.execute("""
            SELECT
                status,
                COUNT(*) AS amount,
                SUM(
                    CASE WHEN attempts < ? THEN 1 ELSE 0 END
                ) AS retryable
            FROM research_batches
            WHERE research_id = ?
            GROUP BY status
        """, (max_attempts, research_id)).fetchall()

        counts = {
            "pending": 0,
            "running": 0,
            "completed": 0,
            "failed": 0
        }

        retryable_failed = 0

        for row in rows:
            status = row["status"]

            if status not in counts:
                raise ValueError(
                    f"Неизвестный статус подзадачи: {status}"
                )

            counts[status] = row["amount"]

            if status == "failed":
                retryable_failed = row["retryable"] or 0

        total = sum(counts.values())

        cycle = conn.execute(
            "SELECT status FROM autonomous_research_cycles WHERE research_id = ?",
            (research_id,),
        ).fetchone()

        if cycle is not None and cycle["status"] in {
            "running",
            "awaiting_analysis",
            "stopped",
            "completed",
            "limit_reached",
        }:
            new_status = {
                "running": "running",
                "awaiting_analysis": "running",
                "stopped": "stopped",
                "completed": "completed",
                "limit_reached": "limit_reached",
            }[cycle["status"]]
        elif total == 0:
            new_status = "new"

        elif counts["completed"] == total:
            new_status = "completed"

        elif (
            counts["pending"] == 0
            and counts["running"] == 0
            and retryable_failed == 0
        ):
            new_status = "failed"

        elif (
            counts["running"] > 0
            or counts["completed"] > 0
            or counts["failed"] > 0
        ):
            new_status = "running"

        else:
            new_status = "new"

        conn.execute("""
            UPDATE researches
            SET status = ?
            WHERE id = ?
        """, (new_status, research_id))

    return {
        "research_id": research_id,
        "status": new_status,
        "total_batches": total,
        "status_counts": counts,
        "retryable_failed": retryable_failed
    }


def get_stale_research_batches(
    research_id: str,
    older_than_minutes: int = 30
) -> list[dict]:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if (
        type(older_than_minutes) is not int
        or older_than_minutes < 1
    ):
        raise ValueError("Некорректное время ожидания")

    init_db()

    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        rows = conn.execute("""
            SELECT *
            FROM research_batches
            WHERE research_id = ?
              AND status = 'running'
              AND updated_at <= datetime('now', ?)
            ORDER BY updated_at ASC
        """, (
            research_id,
            f"-{older_than_minutes} minutes"
        )).fetchall()

    return [dict(row) for row in rows]

def save_extracted_records_bulk(
    research_id: str,
    records: list[dict]
) -> list[SaveExtractedRecordResult]:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if not isinstance(records, list) or not records:
        raise ValueError("Нужен непустой список записей")

    if len(records) > 1000:
        raise ValueError("Максимум 1000 записей за вызов")

    init_db()
    results = []

    with closing(sqlite3.connect(DB_PATH, timeout=30)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")

        for record in records:

            if not isinstance(record, dict):
                raise ValueError("Запись должна быть словарём")

            record_type = record.get("record_type")
            data = record.get("data")
            source_url = record.get("source_url")

            if not isinstance(record_type, str) or not record_type.strip():
                raise ValueError("Не указан тип объекта")

            if not isinstance(data, dict) or not data:
                raise ValueError("Данные должны быть непустым словарём")

            validate_contact_scopes(data)

            if not isinstance(source_url, str) or not source_url.strip():
                raise ValueError("Не указан источник")

            record_type = record_type.strip()
            source_url = source_url.strip()

            expected_values = normalized_record_values(
                research_id, record_type, source_url, data
            )

            fingerprint = record_fingerprint(
                research_id, record_type, source_url, data
            )

            existing_id = _fingerprint_record_id(
                conn, fingerprint, expected_values
            )

            if existing_id is not None:
                _increment_cycle_record_counter(
                    conn, research_id, created=False
                )

                results.append(
                    SaveExtractedRecordResult(existing_id, False)
                )
                continue

            record_id = str(uuid4())

            conn.execute("""
                INSERT INTO extracted_records (
                    id, research_id, record_type, data_json, source_url
                )
                VALUES (?, ?, ?, ?, ?)
            """, (
                record_id,
                research_id,
                record_type,
                json.dumps(data, ensure_ascii=False),
                source_url
            ))

            conn.execute("""
                INSERT INTO extracted_record_fingerprints (
                    fingerprint, record_id, research_id
                )
                VALUES (?, ?, ?)
            """, (
                fingerprint, record_id, research_id
            ))

            _increment_cycle_record_counter(
                conn, research_id, created=True
            )

            results.append(
                SaveExtractedRecordResult(record_id, True)
            )

    return results
