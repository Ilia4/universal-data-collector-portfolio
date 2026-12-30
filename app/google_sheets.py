from __future__ import annotations

import json
import os
import re
import time
import urllib.parse
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

from app.exporter import ExportDataset, ExportLimitError, prepare_export_dataset


GOOGLE_SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
GOOGLE_SHEETS_API = "https://sheets.googleapis.com/v4"
DEFAULT_BATCH_ROWS = 500
DEFAULT_BATCH_BYTES = 1_500_000
SPREADSHEET_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{20,200}$")


class GoogleSheetsError(RuntimeError):
    """Base error for Google Sheets exports."""


class GoogleSheetsConfigurationError(GoogleSheetsError):
    """Service-account credentials are missing or invalid."""


class GoogleSheetsAuthenticationError(GoogleSheetsError):
    """Google rejected the configured service-account credentials."""


class GoogleSheetsPermissionError(GoogleSheetsError):
    """The service account cannot edit the requested spreadsheet."""


class GoogleSheetsNotFoundError(GoogleSheetsError):
    """The spreadsheet is missing or not visible to the service account."""


class GoogleSheetsTemporaryError(GoogleSheetsError):
    """Google Sheets is temporarily unavailable or rate-limited."""


class GoogleSheetsRequestError(GoogleSheetsError):
    """Google Sheets rejected the request."""


@dataclass(frozen=True)
class GoogleSheetsExportResult:
    spreadsheet_id: str
    sheet_id: int
    sheet_title: str
    url: str
    record_count: int
    column_count: int


def _positive_env_limit(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    try:
        value = int(raw_value)
    except ValueError as error:
        raise ExportLimitError(f"{name} должен быть целым числом") from error

    if value < 1:
        raise ExportLimitError(f"{name} должен быть больше нуля")

    return value


def _build_authorized_session() -> AuthorizedSession:
    credentials_path = os.getenv("UDC_GOOGLE_SERVICE_ACCOUNT_FILE")
    if not credentials_path:
        raise GoogleSheetsConfigurationError(
            "Авторизация Google Sheets не настроена"
        )

    path = Path(credentials_path)
    if not path.is_file():
        raise GoogleSheetsConfigurationError(
            "Файл авторизации Google Sheets не найден"
        )

    try:
        credentials = service_account.Credentials.from_service_account_file(
            path,
            scopes=[GOOGLE_SHEETS_SCOPE],
        )
    except (GoogleAuthError, OSError, ValueError) as error:
        raise GoogleSheetsConfigurationError(
            "Не удалось загрузить авторизацию Google Sheets"
        ) from error

    return AuthorizedSession(credentials)


def _raise_for_google_status(status_code: int) -> None:
    if status_code == 401:
        raise GoogleSheetsAuthenticationError(
            "Google отклонил авторизацию сервисного аккаунта"
        )
    if status_code == 403:
        raise GoogleSheetsPermissionError(
            "Сервисному аккаунту не предоставлен доступ редактора к таблице"
        )
    if status_code == 404:
        raise GoogleSheetsNotFoundError(
            "Google-таблица не найдена или недоступна сервисному аккаунту"
        )
    if status_code == 429 or 500 <= status_code <= 599:
        raise GoogleSheetsTemporaryError(
            "Google Sheets временно недоступен или ограничил частоту запросов"
        )
    if 400 <= status_code <= 499:
        raise GoogleSheetsRequestError("Google Sheets отклонил запрос")
    raise GoogleSheetsError("Неожиданный ответ Google Sheets")


def _request_json(
    session: AuthorizedSession,
    method: str,
    url: str,
    *,
    params: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    retry_temporary: bool = False,
) -> dict[str, Any]:
    attempts = 3 if retry_temporary else 1

    for attempt in range(1, attempts + 1):
        try:
            response = session.request(
                method,
                url,
                params=params,
                json=json_body,
                timeout=30,
            )
        except (GoogleAuthError, requests.RequestException) as error:
            if attempt == attempts:
                raise GoogleSheetsTemporaryError(
                    "Не удалось связаться с Google Sheets"
                ) from error
            time.sleep(attempt)
            continue

        if 200 <= response.status_code < 300:
            try:
                return response.json()
            except ValueError as error:
                raise GoogleSheetsError(
                    "Google Sheets вернул некорректный ответ"
                ) from error

        if (
            retry_temporary
            and attempt < attempts
            and (response.status_code == 429 or response.status_code >= 500)
        ):
            time.sleep(attempt)
            continue

        _raise_for_google_status(response.status_code)

    raise GoogleSheetsTemporaryError("Google Sheets временно недоступен")


def _spreadsheet_url(spreadsheet_id: str, suffix: str = "") -> str:
    encoded_id = urllib.parse.quote(spreadsheet_id, safe="")
    return f"{GOOGLE_SHEETS_API}/spreadsheets/{encoded_id}{suffix}"


def _new_sheet_title(research_id: str, existing_titles: set[str]) -> str:
    safe_id = re.sub(r"[][\\/*?:]+", "-", research_id).strip() or "research"
    base_title = f"UDC {safe_id}"[:90]
    title = base_title
    suffix_number = 2

    while title in existing_titles:
        suffix = f" ({suffix_number})"
        title = base_title[: 100 - len(suffix)] + suffix
        suffix_number += 1

    return title


def _quoted_sheet_range(sheet_title: str, row: int) -> str:
    escaped_title = sheet_title.replace("'", "''")
    return f"'{escaped_title}'!A{row}"


def _row_size(row: Sequence[Any]) -> int:
    return len(
        json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )


def _iter_row_batches(
    rows: Iterable[Sequence[Any]],
    *,
    max_rows: int,
    max_bytes: int,
) -> Iterator[list[list[Any]]]:
    batch: list[list[Any]] = []
    batch_bytes = 0

    for source_row in rows:
        row = list(source_row)
        row_bytes = _row_size(row)
        if row_bytes > max_bytes:
            raise ExportLimitError(
                "Одна строка превышает лимит запроса Google Sheets"
            )

        if batch and (len(batch) >= max_rows or batch_bytes + row_bytes > max_bytes):
            yield batch
            batch = []
            batch_bytes = 0

        batch.append(row)
        batch_bytes += row_bytes

    if batch:
        yield batch


def _delete_created_sheet(
    session: AuthorizedSession,
    spreadsheet_id: str,
    sheet_id: int,
) -> None:
    try:
        _request_json(
            session,
            "POST",
            _spreadsheet_url(spreadsheet_id, ":batchUpdate"),
            json_body={"requests": [{"deleteSheet": {"sheetId": sheet_id}}]},
        )
    except GoogleSheetsError:
        pass


def export_to_google_sheets(
    research_id: str,
    spreadsheet_id: str,
    *,
    session: AuthorizedSession | None = None,
    max_batch_rows: int | None = None,
    max_batch_bytes: int | None = None,
) -> GoogleSheetsExportResult:
    if not SPREADSHEET_ID_PATTERN.fullmatch(spreadsheet_id):
        raise ValueError("Некорректный spreadsheet_id")

    dataset: ExportDataset = prepare_export_dataset(research_id)
    if session is None:
        session = _build_authorized_session()

    if max_batch_rows is None:
        max_batch_rows = _positive_env_limit(
            "UDC_GOOGLE_SHEETS_BATCH_ROWS",
            DEFAULT_BATCH_ROWS,
        )
    if max_batch_bytes is None:
        max_batch_bytes = _positive_env_limit(
            "UDC_GOOGLE_SHEETS_BATCH_BYTES",
            DEFAULT_BATCH_BYTES,
        )

    metadata = _request_json(
        session,
        "GET",
        _spreadsheet_url(spreadsheet_id),
        params={"fields": "sheets.properties(sheetId,title)"},
        retry_temporary=True,
    )
    existing_titles = {
        sheet.get("properties", {}).get("title", "")
        for sheet in metadata.get("sheets", [])
    }
    sheet_title = _new_sheet_title(research_id, existing_titles)

    create_response = _request_json(
        session,
        "POST",
        _spreadsheet_url(spreadsheet_id, ":batchUpdate"),
        json_body={
            "requests": [
                {
                    "addSheet": {
                        "properties": {
                            "title": sheet_title,
                            "gridProperties": {
                                "rowCount": dataset.record_count + 1,
                                "columnCount": dataset.column_count,
                                "frozenRowCount": 1,
                            },
                        }
                    }
                }
            ]
        },
    )

    try:
        sheet_id = int(
            create_response["replies"][0]["addSheet"]["properties"]["sheetId"]
        )
    except (KeyError, IndexError, TypeError, ValueError) as error:
        raise GoogleSheetsError(
            "Google Sheets не подтвердил создание вкладки"
        ) from error

    try:
        values_url = _spreadsheet_url(
            spreadsheet_id,
            "/values/"
            + urllib.parse.quote(_quoted_sheet_range(sheet_title, 1), safe=""),
        )
        _request_json(
            session,
            "PUT",
            values_url,
            params={"valueInputOption": "RAW"},
            json_body={
                "majorDimension": "ROWS",
                "values": [list(dataset.columns)],
            },
            retry_temporary=True,
        )

        next_row = 2
        for batch in _iter_row_batches(
            dataset.iter_rows(),
            max_rows=max_batch_rows,
            max_bytes=max_batch_bytes,
        ):
            values_url = _spreadsheet_url(
                spreadsheet_id,
                "/values/"
                + urllib.parse.quote(
                    _quoted_sheet_range(sheet_title, next_row),
                    safe="",
                ),
            )
            _request_json(
                session,
                "PUT",
                values_url,
                params={"valueInputOption": "RAW"},
                json_body={"majorDimension": "ROWS", "values": batch},
                retry_temporary=True,
            )
            next_row += len(batch)

    except Exception:
        _delete_created_sheet(session, spreadsheet_id, sheet_id)
        raise

    return GoogleSheetsExportResult(
        spreadsheet_id=spreadsheet_id,
        sheet_id=sheet_id,
        sheet_title=sheet_title,
        url=(
            "https://docs.google.com/spreadsheets/d/"
            f"{spreadsheet_id}/edit#gid={sheet_id}"
        ),
        record_count=dataset.record_count,
        column_count=dataset.column_count,
    )
