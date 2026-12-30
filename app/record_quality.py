from __future__ import annotations

import json
import math
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from app import storage
from app.contact_scope import VALID_CONTACT_SCOPES, invalid_contact_scope_paths
from app.entity_dedup import compare_entities, entity_signature
from app.record_fingerprint import data_fingerprint


DEFAULT_AUDIT_PAGE_SIZE = 500
DEFAULT_ISSUE_LIMIT = 100
MAX_ISSUE_LIMIT = 500
class AuditDataError(RuntimeError):
    """Stored data cannot be audited safely."""


@dataclass
class _IssuePage:
    offset: int
    limit: int
    total: int = 0
    items: list[dict[str, Any]] = field(default_factory=list)

    def add(self, issue: dict[str, Any]) -> None:
        position = self.total
        self.total += 1
        if self.offset <= position < self.offset + self.limit:
            self.items.append(issue)


def _strict_json_loads(raw_json: str) -> Any:
    def reject_constant(value: str) -> None:
        raise ValueError(f"non-standard JSON constant: {value}")

    return json.loads(raw_json, parse_constant=reject_constant)


def _is_valid_http_url(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False

    value = value.strip()
    if any(character.isspace() or ord(character) < 32 for character in value):
        return False

    try:
        parsed = urlsplit(value)
        hostname = parsed.hostname
    except ValueError:
        return False

    return bool(
        parsed.scheme.lower() in {"http", "https"}
        and parsed.netloc
        and hostname
        and parsed.username is None
        and parsed.password is None
    )


def _empty_paths(value: Any, path: str = "data", *, limit: int = 20) -> list[str]:
    paths: list[str] = []

    def visit(current: Any, current_path: str) -> None:
        if len(paths) >= limit:
            return

        if current is None or (isinstance(current, str) and not current.strip()):
            paths.append(current_path)
            return

        if isinstance(current, dict):
            if not current:
                paths.append(current_path)
                return
            for key, item in current.items():
                visit(item, f"{current_path}.{key}")
            return

        if isinstance(current, list):
            if not current:
                paths.append(current_path)
                return
            for index, item in enumerate(current):
                visit(item, f"{current_path}[{index}]")
            return

        if isinstance(current, float) and not math.isfinite(current):
            paths.append(current_path)

    visit(value, path)
    return paths


def _source_urls_problems(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, dict) or "source_urls" not in value:
        return []

    source_urls = value["source_urls"]
    if not isinstance(source_urls, list):
        return [
            {
                "code": "invalid_source_urls",
                "message": "data.source_urls должен быть массивом HTTP(S)-URL",
                "details": {"field": "data.source_urls"},
            }
        ]

    problems: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, source_url in enumerate(source_urls):
        field_path = f"data.source_urls[{index}]"
        if not _is_valid_http_url(source_url):
            problems.append(
                {
                    "code": "invalid_source_url",
                    "message": "Дополнительный источник не является допустимым HTTP(S)-URL",
                    "details": {"field": field_path},
                }
            )
            continue

        normalized = source_url.strip()
        if normalized in seen:
            problems.append(
                {
                    "code": "duplicate_source_url",
                    "message": "Дополнительный источник повторяется в записи",
                    "details": {"field": field_path},
                }
            )
        seen.add(normalized)

    return problems


def _issue(
    code: str,
    message: str,
    record_ids: list[str],
    *,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "code": code,
        "severity": "warning",
        "message": message,
        "record_ids": record_ids,
    }
    if details:
        result["details"] = details
    return result


def _add_record_issue(
    issues: _IssuePage,
    warning_record_ids: set[str],
    record_id: str,
    code: str,
    message: str,
    *,
    details: dict[str, Any] | None = None,
) -> None:
    warning_record_ids.add(record_id)
    issues.add(
        _issue(
            code,
            message,
            [record_id],
            details=details,
        )
    )


def audit_research_records(
    research_id: str,
    *,
    issue_offset: int = 0,
    issue_limit: int = DEFAULT_ISSUE_LIMIT,
    page_size: int = DEFAULT_AUDIT_PAGE_SIZE,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Audit saved records without changing SQLite.

    Rows are fetched in bounded pages. Only hashes, record identifiers and
    duplicate representatives are retained, so full JSON payloads are not
    accumulated in memory.
    """

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")
    if issue_offset < 0:
        raise ValueError("issue_offset не может быть отрицательным")
    if not 1 <= issue_limit <= MAX_ISSUE_LIMIT:
        raise ValueError(
            f"issue_limit должен быть от 1 до {MAX_ISSUE_LIMIT}"
        )
    if page_size < 1:
        raise ValueError("page_size должен быть больше нуля")

    database_path = Path(db_path or storage.DB_PATH).expanduser().resolve()
    database_uri = database_path.as_uri() + "?mode=ro"
    issues = _IssuePage(offset=issue_offset, limit=issue_limit)
    warning_record_ids: set[str] = set()
    exact_representatives: dict[tuple[str, str, str], str] = {}
    data_sources: dict[tuple[str, str], dict[str, str]] = {}
    records_checked = 0
    exact_duplicate_count = 0
    possible_duplicate_count = 0
    semantic_records: dict[str, tuple[str, dict[str, Any]]] = {}
    semantic_index: dict[tuple[str, str, str], set[str]] = {}
    semantic_pairs: set[tuple[str, str]] = set()

    try:
        connection = sqlite3.connect(database_uri, uri=True)
    except sqlite3.Error as error:
        raise AuditDataError("Не удалось открыть SQLite для аудита") from error

    cursor: sqlite3.Cursor | None = None
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        cursor = connection.execute(
            """
            SELECT id, record_type, data_json, source_url
            FROM extracted_records
            WHERE research_id = ?
            ORDER BY rowid
            """,
            (research_id,),
        )

        while True:
            rows = cursor.fetchmany(page_size)
            if not rows:
                break

            for row in rows:
                records_checked += 1
                record_id = str(row["id"])
                record_type = str(row["record_type"] or "").strip()
                source_url = str(row["source_url"] or "").strip()

                if not record_type:
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "empty_value",
                        "Тип объекта пуст",
                        details={"fields": ["record_type"]},
                    )

                if not source_url:
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "missing_source",
                        "Основной URL источника отсутствует",
                        details={"field": "source_url"},
                    )
                elif not _is_valid_http_url(source_url):
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "invalid_source_url",
                        "Основной источник не является допустимым HTTP(S)-URL",
                        details={"field": "source_url"},
                    )

                try:
                    data = _strict_json_loads(row["data_json"])
                except (json.JSONDecodeError, TypeError, UnicodeError, ValueError):
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "invalid_json",
                        "data_json не содержит корректный JSON",
                        details={"field": "data_json"},
                    )
                    continue

                if not isinstance(data, dict):
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "invalid_data_structure",
                        "data_json должен содержать JSON-объект",
                        details={"field": "data_json"},
                    )
                    continue

                empty_paths = _empty_paths(data)
                if empty_paths:
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "empty_value",
                        "Запись содержит пустые или явно некорректные значения",
                        details={"fields": empty_paths},
                    )

                contact_scope_paths = invalid_contact_scope_paths(data)
                if contact_scope_paths:
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        "invalid_contact_scope",
                        "contact_scope должен иметь одно из разрешённых значений",
                        details={
                            "fields": contact_scope_paths,
                            "allowed": sorted(VALID_CONTACT_SCOPES),
                        },
                    )

                for problem in _source_urls_problems(data):
                    _add_record_issue(
                        issues,
                        warning_record_ids,
                        record_id,
                        problem["code"],
                        problem["message"],
                        details=problem.get("details"),
                    )

                data_digest = data_fingerprint(data)
                exact_key = (record_type, source_url, data_digest)
                exact_first_id = exact_representatives.get(exact_key)
                if exact_first_id is None:
                    exact_representatives[exact_key] = record_id
                else:
                    exact_duplicate_count += 1
                    warning_record_ids.update({exact_first_id, record_id})
                    issues.add(
                        _issue(
                            "duplicate_exact",
                            "Тип, основной источник и нормализованные данные совпадают",
                            [exact_first_id, record_id],
                        )
                    )

                data_key = (record_type, data_digest)
                source_representatives = data_sources.setdefault(data_key, {})
                if source_url not in source_representatives:
                    if source_representatives:
                        first_id = next(iter(source_representatives.values()))
                        possible_duplicate_count += 1
                        warning_record_ids.update({first_id, record_id})
                        issues.add(
                            _issue(
                                "duplicate_candidate",
                                "Тип и нормализованные данные совпадают, но основные источники различаются",
                                [first_id, record_id],
                            )
                        )
                    source_representatives[source_url] = record_id

                signature = entity_signature(data)
                candidate_ids: set[str] = set()
                for signal in ("names", "identifiers", "phones", "domains"):
                    for value in signature[signal]:
                        candidate_ids.update(
                            semantic_index.get((record_type, signal, value), set())
                        )
                for candidate_id in sorted(candidate_ids):
                    candidate_type, candidate_data = semantic_records[candidate_id]
                    if candidate_type != record_type:
                        continue
                    pair = tuple(sorted((candidate_id, record_id)))
                    if pair in semantic_pairs:
                        continue
                    classification, reasons = compare_entities(candidate_data, data)
                    if classification is None:
                        continue
                    semantic_pairs.add(pair)
                    if data_fingerprint(candidate_data) == data_digest:
                        continue
                    warning_record_ids.update(pair)
                    if classification == "exact":
                        exact_duplicate_count += 1
                        code = "duplicate_entity_exact"
                        message = "Независимые идентификаторы указывают на один объект"
                    else:
                        possible_duplicate_count += 1
                        code = "duplicate_entity_candidate"
                        message = "Записи могут описывать один объект; требуется ручная сверка"
                    issues.add(
                        _issue(
                            code,
                            message,
                            list(pair),
                            details={"matching_signals": reasons},
                        )
                    )

                semantic_records[record_id] = (record_type, data)
                for signal in ("names", "identifiers", "phones", "domains"):
                    for value in signature[signal]:
                        semantic_index.setdefault(
                            (record_type, signal, value), set()
                        ).add(record_id)

    except sqlite3.Error as error:
        raise AuditDataError("Ошибка чтения SQLite во время аудита") from error
    finally:
        if cursor is not None:
            cursor.close()
        connection.close()

    returned = len(issues.items)
    return {
        "research_id": research_id,
        "records_checked": records_checked,
        "exact_duplicates": exact_duplicate_count,
        "possible_duplicates": possible_duplicate_count,
        "records_with_warnings": len(warning_record_ids),
        "issues_total": issues.total,
        "issues": issues.items,
        "pagination": {
            "offset": issue_offset,
            "limit": issue_limit,
            "returned": returned,
            "has_more": issue_offset + returned < issues.total,
        },
        "audit_scope": {
            "structural_validation": True,
            "factual_verification": False,
            "notice": (
                "URL и структура проверены формально; содержание источников "
                "и фактическая достоверность сведений не проверялись"
            ),
        },
    }
