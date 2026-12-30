from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import unicodedata
from contextlib import closing, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from app import storage
from app.crawler import normalize_page_url


VALID_VERIFICATION_RESULTS = frozenset(
    {"source_supported", "conflicting", "unverified"}
)
VALID_SOURCE_TYPES = frozenset({"official", "third_party", "unknown"})
MAX_FUTURE_CLOCK_SKEW = timedelta(minutes=5)


def _comparison_json(path, value):
    """Presentation equivalence for human names/addresses, not arbitrary codes."""
    key = path.rsplit('.',1)[-1].casefold()
    names = {'name','title','legal_name','company_name','object_name','название','наименование'}
    addresses = {'address','full_address','street_address','адрес'}
    if isinstance(value,str) and key in names | addresses:
        value = ' '.join(unicodedata.normalize('NFKC',value).casefold().split())
        # Presentation only: retain every word, number and branch qualifier.
        value = value.translate(str.maketrans({c: '"' for c in '«»„“”‟‹›‘’‚‛\''}))
        value = re.sub(r'"\s*([^\"]*?)\s*"', lambda m: '"'+m[1]+'"', value)
        if key in addresses:
            value = re.sub(r'\s*([.,])\s*',r'\1',value)
    return _canonical_json(value)
# Equal timestamps use the more conservative conclusion. The fingerprint then
# gives otherwise equal observations a stable, arrival-order-independent order.
CURRENT_RESULT_PRIORITY = {
    "source_supported": 0,
    "unverified": 1,
    "conflicting": 2,
}


class FactEvidenceNotFoundError(ValueError):
    """The requested research or saved record does not exist."""


@dataclass(frozen=True)
class SaveFactEvidenceResult:
    evidence_id: str
    created: bool
    matches_record_value: bool
    is_current: bool


def _canonical_json(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as error:
        raise ValueError("Значение факта должно быть корректным JSON") from error


def _normalized_quote(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _field_path_for_key(parent: str, key: str) -> str:
    if key and all(character.isalnum() or character == "_" for character in key):
        return f"{parent}.{key}"
    return f"{parent}[{json.dumps(key, ensure_ascii=False)}]"


def _required_field_paths(value: Any, path: str = "data") -> set[str]:
    """Return populated scalar leaves for a universal schema-less record."""

    if isinstance(value, dict):
        paths: set[str] = set()
        for key, child in value.items():
            paths.update(_required_field_paths(child, _field_path_for_key(path, key)))
        return paths
    if isinstance(value, list):
        paths: set[str] = set()
        for index, child in enumerate(value):
            paths.update(_required_field_paths(child, f"{path}[{index}]"))
        return paths
    if value is None or value == "":
        return set()
    return {path}


def _current_version_key(
    checked_at: str,
    result: str,
    fingerprint: str,
) -> tuple[datetime, int, str]:
    return (
        datetime.fromisoformat(checked_at),
        CURRENT_RESULT_PRIORITY[result],
        fingerprint,
    )


def _clean_url(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Не указан URL источника факта")
    clean = value.strip()
    try:
        parsed = urlsplit(clean)
    except ValueError as error:
        raise ValueError("Некорректный URL источника факта") from error
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise ValueError("Источник факта должен быть HTTP(S)-URL")
    return clean


def _clean_optional_text(value: str | None, *, maximum: int) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("Текстовое поле доказательства имеет неверный тип")
    clean = value.strip()
    if len(clean) > maximum:
        raise ValueError("Текстовое поле доказательства слишком длинное")
    return clean or None


def _field_path_tokens(field_path: str) -> list[str | int]:
    if field_path == "data":
        return []
    if not field_path.startswith("data"):
        raise ValueError("field_path должен начинаться с data")

    tokens: list[str | int] = []
    index = len("data")
    while index < len(field_path):
        marker = field_path[index]
        if marker == ".":
            index += 1
            start = index
            while index < len(field_path) and field_path[index] not in ".[":
                index += 1
            key = field_path[start:index]
            if not key:
                raise ValueError("Некорректный field_path")
            tokens.append(key)
            continue
        if marker == "[":
            selector_start = index + 1
            while (
                selector_start < len(field_path)
                and field_path[selector_start].isspace()
            ):
                selector_start += 1
            if (
                selector_start < len(field_path)
                and field_path[selector_start] == '"'
            ):
                try:
                    key, consumed = json.JSONDecoder().raw_decode(
                        field_path[selector_start:]
                    )
                except (json.JSONDecodeError, ValueError) as error:
                    raise ValueError("Некорректный field_path") from error
                if not isinstance(key, str) or not key:
                    raise ValueError("Некорректный field_path")
                tokens.append(key)
                end = selector_start + consumed
                while end < len(field_path) and field_path[end].isspace():
                    end += 1
                if end >= len(field_path) or field_path[end] != "]":
                    raise ValueError("Некорректный field_path")
            else:
                end = field_path.find("]", selector_start)
                if end == -1:
                    raise ValueError("Некорректный field_path")
                selector = field_path[selector_start:end].strip()
                if not selector.isdigit():
                    raise ValueError(
                        "Индекс массива должен быть числом, "
                        "а ключ объекта — JSON-строкой"
                    )
                tokens.append(int(selector))
            index = end + 1
            continue
        raise ValueError("Некорректный field_path")
    return tokens


def _resolve_field_path(data: Any, field_path: str) -> Any:
    value = data
    for token in _field_path_tokens(field_path):
        if isinstance(token, int):
            if not isinstance(value, list) or token >= len(value):
                raise ValueError(f"Поле {field_path} отсутствует в сохранённой записи")
            value = value[token]
        else:
            if not isinstance(value, dict) or token not in value:
                raise ValueError(f"Поле {field_path} отсутствует в сохранённой записи")
            value = value[token]
    return value


def _evidence_covers_path(evidence_path: str, required_path: str) -> bool:
    evidence_tokens = _field_path_tokens(evidence_path)
    required_tokens = _field_path_tokens(required_path)
    return required_tokens[: len(evidence_tokens)] == evidence_tokens


def _fact_review_status(
    connection: sqlite3.Connection,
    record_id: str,
    record_data: dict[str, Any],
    *,
    evidence_rows=None,
) -> str:
    required_contract = None
    if connection.execute("SELECT 1 FROM sqlite_master WHERE name='research_runners'").fetchone():
        runner = connection.execute('SELECT runner.plan_json FROM research_runners runner JOIN extracted_records record ON record.research_id=runner.research_id WHERE record.id=?', (record_id,)).fetchone()
        plan = json.loads(runner[0] or '{}') if runner else {}
        if plan.get('contract_version') == 2 and plan.get('required_fields'):
            required_contract = plan['required_fields']
    rows = evidence_rows if evidence_rows is not None else connection.execute(
        """
        SELECT field_path, verification_result, matches_record_value, value_json,
               doubt_reason, potentially_outdated
        FROM record_fact_evidence
        WHERE record_id = ? AND is_current = 1
          AND source_accessible = 1 AND source_readable = 1
          AND subject_match = 1 AND field_match = 1
          AND source_content_hash IS NOT NULL
          AND EXISTS (
              SELECT 1 FROM page_snapshots AS snapshot
              WHERE snapshot.normalized_url = record_fact_evidence.source_snapshot_url
                AND snapshot.content_hash = record_fact_evidence.source_content_hash
                AND (? = 0 OR length(trim(snapshot.text)) >= 80)
          )
        """,
        (record_id, int(required_contract is not None)),
    ).fetchall()
    # Enrichment keeps immutable historical observations; compare to live data.
    rows = [dict(row) for row in rows]
    for row in rows:
        try:
            row['matches_record_value'] = _comparison_json(row['field_path'],_resolve_field_path(record_data,row['field_path'])) == _comparison_json(row['field_path'],json.loads(row['value_json']))
        except ValueError:
            row['matches_record_value'] = False
    supported_paths = [
        row["field_path"]
        for row in rows
        if row["verification_result"] == "source_supported"
        and bool(row["matches_record_value"])
        and not row.get('doubt_reason') and not row.get('potentially_outdated')
    ]
    required_paths = set(required_contract) if required_contract else _required_field_paths(record_data)
    has_conflict = any(
        (row["verification_result"] == "conflicting"
        or (row["verification_result"] == "source_supported" and not bool(row["matches_record_value"])))
        and any(_evidence_covers_path(row['field_path'],path) or _evidence_covers_path(path,row['field_path']) for path in required_paths)
        for row in rows
    )
    if not supported_paths:
        return "needs_review"
    if required_contract:
        try:
            if any(_resolve_field_path(record_data,path) in (None,'',[],{}) for path in required_contract):
                return 'partially_verified'
        except ValueError:
            return 'partially_verified'
    if not has_conflict and required_paths and all(
        any(
            _evidence_covers_path(evidence_path, required_path)
            for evidence_path in supported_paths
        )
        for required_path in required_paths
    ):
        return "verified"
    return "partially_verified"


def _record_review_status(connection, record_id, record_data):
    from app.object_quality import evaluate_object
    return evaluate_object(connection, record_id, data=record_data)['review_status']


def recompute_record_review_status(
    connection: sqlite3.Connection,
    record_id: str,
) -> str | None:
    """Synchronize stored review metadata with current, verifiable evidence."""

    connection.row_factory = sqlite3.Row
    row = connection.execute(
        "SELECT data_json FROM extracted_records WHERE id = ?", (record_id,)
    ).fetchone()
    if row is None:
        return None
    try:
        record_data = json.loads(row["data_json"])
    except (json.JSONDecodeError, TypeError):
        record_data = {}
    status = _record_review_status(connection, record_id, record_data)
    storage.update_record_review_status(connection, record_id, status)
    return status


def _validate_evidence(
    *,
    result: str,
    excerpt: str,
    doubt_reason: str | None,
    source_accessible: bool,
    source_readable: bool,
    subject_match: bool | None,
    field_match: bool | None,
    source_type: str,
) -> None:
    if type(source_accessible) is not bool or type(source_readable) is not bool:
        raise ValueError("Признаки доступности источника должны быть boolean")
    if subject_match is not None and type(subject_match) is not bool:
        raise ValueError("subject_match должен быть boolean или null")
    if field_match is not None and type(field_match) is not bool:
        raise ValueError("field_match должен быть boolean или null")
    if result not in VALID_VERIFICATION_RESULTS:
        raise ValueError("Некорректный результат проверки факта")
    if source_type not in VALID_SOURCE_TYPES:
        raise ValueError("Некорректный тип источника")
    if result in {"source_supported", "conflicting"}:
        if not source_accessible or not source_readable:
            raise ValueError(
                "Подтверждённый или спорный факт требует доступного читаемого источника"
            )
        if subject_match is not True:
            raise ValueError("Источник не подтверждён как относящийся к объекту")
        if field_match is not True:
            raise ValueError("Источник не подтверждает конкретное поле")
        if not excerpt:
            raise ValueError("Для вывода требуется фрагмент текста источника")
    if result in {"conflicting", "unverified"} and not doubt_reason:
        raise ValueError("Для спорного или неподтверждённого факта нужна причина")


def _evidence_from_row(row: sqlite3.Row) -> dict[str, Any]:
    record_value_json = row["record_value_json"]
    matches = bool(row['matches_record_value'])
    if 'live_data_json' in row.keys():
        try:
            live_value = _resolve_field_path(json.loads(row['live_data_json']),row['field_path'])
            record_value_json = _canonical_json(live_value)
            matches = _comparison_json(row['field_path'],live_value) == _comparison_json(row['field_path'],json.loads(row['value_json']))
        except ValueError:
            matches = False
    snapshot_matches = (
        bool(row["snapshot_matches"])
        if "snapshot_matches" in row.keys()
        else None
    )
    return {
        "id": row["id"],
        "research_id": row["research_id"],
        "record_id": row["record_id"],
        "field_path": row["field_path"],
        "value": json.loads(row["value_json"]),
        "record_value": (
            json.loads(record_value_json) if record_value_json is not None else None
        ),
        "matches_record_value": matches,
        "source_url": row["source_url"],
        "excerpt": row["excerpt"],
        "checked_at": row["checked_at"],
        "result": row["verification_result"],
        "doubt_reason": row["doubt_reason"],
        "source_accessible": bool(row["source_accessible"]),
        "source_readable": bool(row["source_readable"]),
        "subject_match": (
            None if row["subject_match"] is None else bool(row["subject_match"])
        ),
        "field_match": (
            None if row["field_match"] is None else bool(row["field_match"])
        ),
        "source_type": row["source_type"],
        "publication_date": row["publication_date"],
        "source_updated_at": row["source_updated_at"],
        "potentially_outdated": bool(row["potentially_outdated"]),
        "source_snapshot_url": row["source_snapshot_url"],
        "source_content_hash": row["source_content_hash"],
        "snapshot_matches": snapshot_matches,
        "is_current": bool(row["is_current"]),
        "supersedes_id": row["supersedes_id"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def save_fact_evidence(
    research_id: str,
    record_id: str,
    *,
    field_path: str,
    value: Any,
    source_url: str,
    excerpt: str,
    checked_at: str,
    result: str,
    doubt_reason: str | None,
    source_accessible: bool,
    source_readable: bool,
    subject_match: bool | None,
    field_match: bool | None,
    source_type: str,
    publication_date: str | None = None,
    source_updated_at: str | None = None,
    potentially_outdated: bool = False,
    _connection: sqlite3.Connection | None = None,
) -> SaveFactEvidenceResult:
    if not isinstance(field_path, str) or not field_path.strip():
        raise ValueError("Не указано проверяемое поле")
    field_path = field_path.strip()
    if len(field_path) > 500:
        raise ValueError("Путь проверяемого поля слишком длинный")
    value_json = _canonical_json(value)
    source_url = _clean_url(source_url)
    excerpt = _clean_optional_text(excerpt, maximum=5000) or ""
    doubt_reason = _clean_optional_text(doubt_reason, maximum=2000)
    publication_date = _clean_optional_text(publication_date, maximum=100)
    source_updated_at = _clean_optional_text(source_updated_at, maximum=100)
    if not isinstance(checked_at, str) or not checked_at.strip():
        raise ValueError("Не указана дата фактической проверки")
    try:
        parsed_checked_at = datetime.fromisoformat(
            checked_at.strip().replace("Z", "+00:00")
        )
    except ValueError as error:
        raise ValueError("Некорректная дата фактической проверки") from error
    if parsed_checked_at.tzinfo is None or parsed_checked_at.utcoffset() is None:
        raise ValueError("Дата фактической проверки должна содержать часовой пояс")
    parsed_checked_at = parsed_checked_at.astimezone(UTC)
    if parsed_checked_at > datetime.now(UTC) + MAX_FUTURE_CLOCK_SKEW:
        raise ValueError("Дата фактической проверки не может быть в будущем")
    checked_at = parsed_checked_at.isoformat()
    if type(potentially_outdated) is not bool:
        raise ValueError("potentially_outdated должен быть boolean")
    _validate_evidence(
        result=result,
        excerpt=excerpt,
        doubt_reason=doubt_reason,
        source_accessible=source_accessible,
        source_readable=source_readable,
        subject_match=subject_match,
        field_match=field_match,
        source_type=source_type,
    )

    if _connection is None:
        storage.init_db()
    manager = closing(sqlite3.connect(storage.DB_PATH, timeout=10)) if _connection is None else nullcontext(_connection)
    with manager as connection, (connection if _connection is None else nullcontext()):
        connection.row_factory = sqlite3.Row
        if _connection is None:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("BEGIN IMMEDIATE")
        record = connection.execute(
            """
            SELECT data_json FROM extracted_records
            WHERE id = ? AND research_id = ?
            """,
            (record_id, research_id),
        ).fetchone()
        if record is None:
            raise FactEvidenceNotFoundError(
                "Сохранённая запись не найдена в указанном исследовании"
            )

        try:
            record_data = json.loads(record["data_json"])
        except (json.JSONDecodeError, TypeError) as error:
            raise ValueError("Сохранённая запись содержит некорректный data_json") from error
        record_value = _resolve_field_path(record_data, field_path)
        record_value_json = _canonical_json(record_value)
        matches_record_value = _comparison_json(field_path,value) == _comparison_json(field_path,record_value)
        source_snapshot_url = None
        source_content_hash = None
        if result in {"source_supported", "conflicting"}:
            try:
                normalized_source_url = normalize_page_url(source_url)
            except ValueError as error:
                raise ValueError(
                    "Источник доказательства имеет некорректный URL"
                ) from error
            snapshot = connection.execute(
                """
                SELECT normalized_url, text, content_hash
                FROM page_snapshots WHERE normalized_url = ?
                """,
                (normalized_source_url,),
            ).fetchone()
            if snapshot is None:
                raise ValueError(
                    "Подтверждающий или спорный вывод требует успешно прочитанный "
                    "снимок этого URL; поисковый сниппет не является доказательством"
                )
            normalized_excerpt = _normalized_quote(excerpt)
            normalized_text = _normalized_quote(snapshot["text"])
            if not normalized_excerpt or normalized_excerpt not in normalized_text:
                raise ValueError(
                    "Фрагмент доказательства отсутствует в сохранённом тексте страницы; "
                    "выдуманная или неподтверждённая цитата недопустима"
                )
            source_snapshot_url = snapshot["normalized_url"]
            source_content_hash = snapshot["content_hash"]

        fingerprint_payload = {
            "research_id": research_id,
            "record_id": record_id,
            "field_path": field_path,
            "value": json.loads(value_json),
            "source_url": source_url,
            "excerpt": excerpt,
            "checked_at": checked_at,
            "result": result,
            "doubt_reason": doubt_reason,
            "source_accessible": source_accessible,
            "source_readable": source_readable,
            "subject_match": subject_match,
            "field_match": field_match,
            "source_type": source_type,
            "publication_date": publication_date,
            "source_updated_at": source_updated_at,
            "potentially_outdated": potentially_outdated,
            "source_snapshot_url": source_snapshot_url,
            "source_content_hash": source_content_hash,
        }
        fingerprint = hashlib.sha256(
            _canonical_json(fingerprint_payload).encode("utf-8")
        ).hexdigest()

        existing = connection.execute(
            """
            SELECT id, matches_record_value, is_current
            FROM record_fact_evidence WHERE fingerprint = ?
            """,
            (fingerprint,),
        ).fetchone()
        if existing is not None:
            return SaveFactEvidenceResult(
                existing["id"],
                False,
                bool(existing["matches_record_value"]),
                bool(existing["is_current"]),
            )

        current = connection.execute(
            """
            SELECT id, fingerprint, checked_at, verification_result
            FROM record_fact_evidence
            WHERE research_id = ? AND record_id = ? AND field_path = ?
              AND source_url = ? AND is_current = 1
            ORDER BY checked_at DESC, rowid DESC LIMIT 1
            """,
            (research_id, record_id, field_path, source_url),
        ).fetchone()
        candidate_is_current = current is None or _current_version_key(
            checked_at,
            result,
            fingerprint,
        ) > _current_version_key(
            current["checked_at"],
            current["verification_result"],
            current["fingerprint"],
        )
        supersedes_id = (
            current["id"] if current is not None and candidate_is_current else None
        )
        if current is not None and candidate_is_current:
            connection.execute(
                """
                UPDATE record_fact_evidence
                SET is_current = 0
                WHERE research_id = ? AND record_id = ? AND field_path = ?
                  AND source_url = ? AND is_current = 1
                """,
                (research_id, record_id, field_path, source_url),
            )

        evidence_id = str(uuid4())
        connection.execute(
            """
            INSERT INTO record_fact_evidence (
                id, fingerprint, research_id, record_id, field_path,
                value_json, record_value_json, matches_record_value,
                source_url, excerpt, checked_at,
                verification_result, doubt_reason, source_accessible,
                source_readable, subject_match, field_match, source_type,
                publication_date, source_updated_at, potentially_outdated,
                source_snapshot_url, source_content_hash, is_current, supersedes_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                evidence_id,
                fingerprint,
                research_id,
                record_id,
                field_path,
                value_json,
                record_value_json,
                int(matches_record_value),
                source_url,
                excerpt,
                checked_at,
                result,
                doubt_reason,
                int(source_accessible),
                int(source_readable),
                None if subject_match is None else int(subject_match),
                None if field_match is None else int(field_match),
                source_type,
                publication_date,
                source_updated_at,
                int(potentially_outdated),
                source_snapshot_url,
                source_content_hash,
                int(candidate_is_current),
                supersedes_id,
            ),
        )
        recompute_record_review_status(connection, record_id)
    return SaveFactEvidenceResult(
        evidence_id,
        True,
        matches_record_value,
        candidate_is_current,
    )


def get_fact_evidence(research_id: str, record_id: str) -> list[dict[str, Any]]:
    storage.init_db()
    with closing(sqlite3.connect(storage.DB_PATH)) as connection:
        connection.row_factory = sqlite3.Row
        record = connection.execute(
            """
            SELECT 1 FROM extracted_records
            WHERE id = ? AND research_id = ?
            """,
            (record_id, research_id),
        ).fetchone()
        if record is None:
            raise FactEvidenceNotFoundError(
                "Сохранённая запись не найдена в указанном исследовании"
            )
        rows = connection.execute(
            """
            SELECT evidence.*, live.data_json AS live_data_json,
                   EXISTS (
                       SELECT 1 FROM page_snapshots AS snapshot
                       WHERE snapshot.normalized_url = evidence.source_snapshot_url
                         AND snapshot.content_hash = evidence.source_content_hash
                   ) AS snapshot_matches
            FROM record_fact_evidence AS evidence
            JOIN extracted_records AS live ON live.id=evidence.record_id
            WHERE evidence.research_id = ? AND evidence.record_id = ?
            ORDER BY evidence.rowid
            """,
            (research_id, record_id),
        ).fetchall()
    return [_evidence_from_row(row) for row in rows]


def _review_reasons(evidence: dict[str, Any], status: str) -> set[str]:
    reasons: set[str] = set()
    if status == "conflicting":
        reasons.add("conflicting_values")
    if evidence["result"] == "conflicting":
        reasons.add("source_reports_conflict")
    if evidence["result"] == "unverified":
        reasons.add("insufficient_confirmation")
    if not evidence["source_accessible"]:
        reasons.add("source_unavailable")
    elif not evidence["source_readable"]:
        reasons.add("source_unreadable")
    if evidence["subject_match"] is False:
        reasons.add("wrong_subject")
    if evidence["field_match"] is False:
        reasons.add("field_not_supported")
    if evidence["potentially_outdated"]:
        reasons.add("potentially_outdated")
    if evidence.get('doubt_reason'):
        reasons.add('source_doubt')
    if not evidence["matches_record_value"]:
        reasons.add("differs_from_record")
    if (
        evidence["result"] in {"source_supported", "conflicting"}
        and (
            not evidence["source_content_hash"]
            or evidence.get("snapshot_matches") is False
        )
    ):
        reasons.add("snapshot_not_bound")
    return reasons


def build_verification_report(
    research_id: str,
    *,
    read_only: bool = False,
) -> dict[str, Any]:
    if read_only:
        database = f"{storage.DB_PATH.as_uri()}?mode=ro"
    else:
        storage.init_db()
        database = storage.DB_PATH
    with closing(
        sqlite3.connect(database, uri=read_only)
    ) as connection:
        connection.row_factory = sqlite3.Row
        if read_only:
            connection.execute("PRAGMA query_only = ON")
        research = connection.execute(
            "SELECT 1 FROM researches WHERE id = ?", (research_id,)
        ).fetchone()
        if research is None:
            raise FactEvidenceNotFoundError("Исследование не найдено")
        record_rows = connection.execute(
            "SELECT id FROM extracted_records WHERE research_id = ? ORDER BY rowid",
            (research_id,),
        ).fetchall()
        runner_plan = {}
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='research_runners'").fetchone():
            row = connection.execute('SELECT plan_json FROM research_runners WHERE research_id=?',(research_id,)).fetchone()
            runner_plan = json.loads(row[0] or '{}') if row else {}
        scoped = runner_plan.get('contract_version')==2
        evidence_rows = connection.execute(
            """
            SELECT evidence.*, live.data_json AS live_data_json,
                   EXISTS (
                       SELECT 1 FROM page_snapshots AS snapshot
                       WHERE snapshot.normalized_url = evidence.source_snapshot_url
                         AND snapshot.content_hash = evidence.source_content_hash
                       AND (? = 0 OR length(trim(snapshot.text)) >= 80)
                   ) AS snapshot_matches
            FROM record_fact_evidence AS evidence
            JOIN extracted_records AS live ON live.id=evidence.record_id
            WHERE evidence.research_id = ? ORDER BY evidence.rowid
            """,
            (int(scoped),research_id),
        ).fetchall()

        from app.object_quality import evaluate_object
        object_qualities = [evaluate_object(connection, row['id']) for row in record_rows]

    evidence_history = [_evidence_from_row(row) for row in evidence_rows]
    evidences = [item for item in evidence_history if item["is_current"]]
    legacy_assessments = [
        {
            "evidence_id": item["id"],
            "record_id": item["record_id"],
            "field_path": item["field_path"],
            "value": item["value"],
            "source_url": item["source_url"],
            "checked_at": item["checked_at"],
            "historical_result": item["result"],
            "is_current": item["is_current"],
            "status": "needs_reverification",
            "reason": "missing_source_content_hash",
        }
        for item in evidence_history
        if not item["source_content_hash"]
    ]
    credible_values: dict[tuple[str, str], set[str]] = {}
    for evidence in evidences:
        if (
            evidence["source_accessible"]
            and evidence["source_readable"]
            and evidence["subject_match"] is True
            and evidence["field_match"] is True
            and bool(evidence["source_content_hash"])
            and evidence["snapshot_matches"] is True
            and evidence["result"] in {"source_supported", "conflicting"}
        ):
            key = (evidence["record_id"], evidence["field_path"])
            credible_values.setdefault(key, set()).add(
                _comparison_json(evidence['field_path'],evidence["value"])
            )

    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for evidence in evidences:
        key = (
            evidence["record_id"],
            evidence["field_path"],
            _comparison_json(evidence['field_path'],evidence["value"]),
        )
        grouped.setdefault(key, []).append(evidence)

    counts = {name: 0 for name in VALID_VERIFICATION_RESULTS}
    facts: list[dict[str, Any]] = []
    needs_review: list[dict[str, Any]] = []
    checked_record_ids: set[str] = set()
    for (record_id, field_path, _value_json), items in grouped.items():
        checked_record_ids.add(record_id)
        field_key = (record_id, field_path)
        has_credible_mismatch = any(
            not item["matches_record_value"]
            and item["source_accessible"]
            and item["source_readable"]
            and item["subject_match"] is True
            and item["field_match"] is True
            and bool(item["source_content_hash"])
            and item["snapshot_matches"] is True
            and item["result"] in {"source_supported", "conflicting"}
            for item in items
        )
        has_supported = any(
            item["result"] == "source_supported"
            and not item.get('doubt_reason') and not item['potentially_outdated']
            and item["matches_record_value"]
            and item["source_accessible"]
            and item["source_readable"]
            and item["subject_match"] is True
            and item["field_match"] is True
            and bool(item["source_content_hash"])
            and item["snapshot_matches"] is True
            for item in items
        )
        has_conflicting = any(
            item["result"] == "conflicting"
            and item["source_accessible"]
            and item["source_readable"]
            and item["subject_match"] is True
            and item["field_match"] is True
            and bool(item["source_content_hash"])
            and item["snapshot_matches"] is True
            for item in items
        )
        if len(credible_values.get(field_key, set())) > 1 or has_credible_mismatch:
            status = "conflicting"
        elif has_conflicting:
            status = "conflicting"
        elif has_supported:
            status = "source_supported"
        else:
            status = "unverified"
        counts[status] += 1
        fact = {
            "record_id": record_id,
            "field_path": field_path,
            "value": items[0]["value"],
            "record_value": items[0]["record_value"],
            "matches_record_value": all(
                item["matches_record_value"] for item in items
            ),
            "status": status,
            "sources": list(dict.fromkeys(item["source_url"] for item in items)),
            "evidence_count": len(items),
        }
        facts.append(fact)

        reasons: set[str] = set()
        for item in items:
            reasons.update(_review_reasons(item, status))
        if reasons:
            needs_review.append(
                {
                    **fact,
                    "reasons": sorted(reasons),
                    "doubt_reasons": list(
                        dict.fromkeys(
                            item["doubt_reason"]
                            for item in items
                            if item["doubt_reason"]
                        )
                    ),
                }
            )

    record_ids = {row["id"] for row in record_rows}
    return {
        "research_id": research_id,
        "object_quality": object_qualities,
        'verification_scope': {'mode':'required_fields','required_fields':runner_plan.get('required_fields',[]),'optional_fields':runner_plan.get('optional_fields',[])} if scoped else {'mode':'all_populated_fields'},
        "records_total": len(record_ids),
        "records_checked": len(checked_record_ids),
        "records_without_evidence": len(record_ids - checked_record_ids),
        "facts_total": len(facts),
        "facts_source_supported": counts["source_supported"],
        "facts_conflicting": counts["conflicting"],
        "facts_unverified": counts["unverified"],
        "evidence_count": len(evidence_history),
        "current_evidence_count": len(evidences),
        "historical_evidence_count": len(evidence_history) - len(evidences),
        "legacy_unbound_evidence_count": len(legacy_assessments),
        "legacy_assessments": legacy_assessments,
        "facts": facts,
        "needs_review": needs_review,
        "generated_at": datetime.now(UTC).isoformat(),
        "notice": (
            "source_supported означает поддержку значения прочитанным источником, "
            "но не гарантирует абсолютную истинность или актуальность. "
            "Историческая оценка без source_content_hash показана отдельно "
            "и не считается новым подтверждением до перепроверки"
        ),
    }
