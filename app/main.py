import re
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Response, status
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, HttpUrl, StringConstraints
from starlette.background import BackgroundTask

from app.api_auth import require_api_key
from app.artifacts import (
    cleanup_expired_artifacts,
    confirm_artifact_delivered,
    create_export_artifact,
    get_artifact,
)
from app.autonomous_research import (
    add_cycle_round,
    complete_cycle,
    create_cycle,
    get_cycle_state,
    read_cycle_state,
    resume_cycle,
    stop_cycle,
)
from app.batch_jobs import enqueue_research_batches
from app.collector import collect_pages
from app.crawler import PageReadError, read_page, save_browser_page
from app.disk_guard import DiskSpaceCriticalError, get_disk_status
from app.exporter import (
    ExportDataError,
    ExportLimitError,
    NoRecordsError,
    export_research_records,
)
from app.fact_verification import (
    FactEvidenceNotFoundError,
    build_verification_report,
    get_fact_evidence,
    save_fact_evidence,
)
from app.google_sheets import (
    GoogleSheetsAuthenticationError,
    GoogleSheetsConfigurationError,
    GoogleSheetsError,
    GoogleSheetsNotFoundError,
    GoogleSheetsPermissionError,
    GoogleSheetsRequestError,
    GoogleSheetsTemporaryError,
    export_to_google_sheets,
)
from app.jobs import enqueue_collection
from app.record_pagination import InvalidCursorError, get_extracted_records_page
from app.record_quality import AuditDataError, audit_research_records
from app.progress import get_research_progress
from app.research_context import (
    AmbiguousResearchContextError,
    ResearchContextNotFoundError,
    get_research_context,
)
from app.recovery import (
    RecoveryConflictError,
    RecoveryUnsafeError,
    diagnose_research,
    recover_research,
)
from app.search_multi import search_multi
from app.storage import (
    add_event,
    add_research_batches,
    create_research,
    get_research,
    get_research_batches,
    init_db,
    get_research_telemetry,
    save_research_telemetry,
    set_research_token_budget,
    save_extracted_record_with_status,
    save_extracted_records_bulk,
    update_research_status,
)

app = FastAPI(
    title="Universal AI Data Collector",
    version="0.4.0"
)


def _raise_page_read_http_error(error: PageReadError) -> None:
    if error.code == "invalid_url":
        status_code = 400
    elif error.code == "page_too_large":
        status_code = 413
    elif error.code in {"unsupported_content_type", "unsupported_content_encoding"}:
        status_code = 415
    elif error.code in {"parse_error", "empty_page", "invalid_compressed_response"}:
        status_code = 422
    elif error.retryable:
        status_code = 502
    else:
        status_code = 424
    raise HTTPException(status_code=status_code, detail=error.as_dict()) from error

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "universal-data-collector",
        "disk": get_disk_status(),
    }


@app.get(
    "/research-context",
    dependencies=[Depends(require_api_key)],
)
def research_context(
    research_id: str | None = Query(default=None, min_length=1, max_length=100),
    task: str | None = Query(default=None, min_length=2, max_length=5000),
):
    try:
        return get_research_context(research_id=research_id, task=task)
    except AmbiguousResearchContextError as error:
        raise HTTPException(
            status_code=409,
            detail={
                "message": str(error),
                "match_status": "ambiguous",
                "candidates": error.candidates,
            },
        ) from error
    except ResearchContextNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

@app.get("/search", dependencies=[Depends(require_api_key)])
def search(
    q: str = Query(min_length=2),
    limit: int = Query(default=5, ge=1, le=20)
):
    try:
        return search_multi(q, limit)

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=f"Ошибка поиска: {type(error).__name__}"
        ) from error



@app.get("/collect", dependencies=[Depends(require_api_key)])
def collect(
        q: str = Query(min_length=2),
        limit: int = Query(default=3, ge=1, le=5)
):
    try:
        return collect_pages(q, limit)

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=f"Ошибка сбора: {type(error).__name__}"
        ) from error

class ResearchRequest(BaseModel):
    query: str = Field(min_length=2)
    limit: int = Field(default=3, ge=1, le=5)


@app.post("/research", status_code=202, dependencies=[Depends(require_api_key)])
def start_research(request: ResearchRequest):
    try:
        result = enqueue_collection(
            request.query,
            request.limit
        )

        return {
            "status": "queued",
            "research_id": result["research_id"],
            "job_id": result["job_id"]
        }

    except DiskSpaceCriticalError as error:
        raise HTTPException(
            status_code=507,
            detail={"message": str(error), "disk": error.report},
        ) from error

    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Не удалось запустить исследование: {type(error).__name__}"
        ) from error



@app.get("/research/{research_id}", dependencies=[Depends(require_api_key)])
def research_status(
    research_id: str,
    include_text: bool = False
):
    result = get_research(research_id)

    if result is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    if not include_text:
        for event in result["events"]:
            event["payload"].pop("text", None)

    return result


@app.get("/read", dependencies=[Depends(require_api_key)])
def read(
    url: str = Query(min_length=10),
    research_id: str | None = Query(default=None, min_length=1, max_length=100),
    force_refresh: bool = False,
    max_attempts: int = Query(default=3, ge=1, le=5),
):
    try:
        if research_id is not None and get_research(research_id) is None:
            raise HTTPException(status_code=404, detail="Исследование не найдено")
        return read_page(
            url,
            research_id=research_id,
            force_refresh=force_refresh,
            max_attempts=max_attempts,
        )

    except PageReadError as error:
        if research_id is not None:
            add_event(
                research_id,
                "page_error",
                {"url": url, "error": error.as_dict(), "operation": "read"},
            )
        _raise_page_read_http_error(error)

    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"Ошибка чтения: {type(error).__name__}"
        ) from error


class BulkReadRequest(BaseModel):
    urls: list[HttpUrl] = Field(min_length=1, max_length=25)
    force_refresh: bool = False
    max_attempts: int = Field(default=3, ge=1, le=5)
    concurrency: int = Field(default=1, ge=1, le=4)
    include_text: bool = False
    max_text_chars: int = Field(default=2000, ge=1, le=10_000)


@app.post("/research/{research_id}/read/bulk", dependencies=[Depends(require_api_key)])
def read_bulk(research_id: str, request: BulkReadRequest):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")

    urls = [str(url) for url in request.urls]

    def read_one(url: str) -> dict:
        try:
            page = read_page(
                url,
                research_id=research_id,
                force_refresh=request.force_refresh,
                max_attempts=request.max_attempts,
            )
            result = {
                "url": url,
                "final_url": page.get("final_url", page["url"]),
                "status": "ok",
                "title": page.get("title", ""),
                "text_length": len(page.get("text", "")),
                "content_hash": page.get("content_hash"),
                "http_status": page.get("http_status"),
                "content_type": page.get("content_type"),
                "source_method": page.get("source_method", "http"),
                "cache_hit": bool(page.get("cache_hit", False)),
                "attempts": page.get("attempts", 1),
            }
            if request.include_text:
                result["text"] = page.get("text", "")[: request.max_text_chars]
                result["text_truncated"] = len(page.get("text", "")) > request.max_text_chars
            return result
        except PageReadError as error:
            return {"url": url, "status": "error", "error": error.as_dict()}

    with ThreadPoolExecutor(max_workers=request.concurrency) as executor:
        results = list(executor.map(read_one, urls))
    for item in results:
        if item["status"] == "error":
            add_event(
                research_id,
                "page_error",
                {"url": item["url"], "error": item["error"], "operation": "read-bulk"},
            )
    return {
        "research_id": research_id,
        "total": len(results),
        "read_ok": sum(item["status"] == "ok" for item in results),
        "read_errors": sum(item["status"] == "error" for item in results),
        "compact": not request.include_text,
        "results": results,
    }


class BrowserPageRequest(BaseModel):
    url: HttpUrl
    title: str = Field(default="", max_length=1000)
    text: str = Field(min_length=1, max_length=100_000)


@app.post(
    "/research/{research_id}/pages/browser",
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
def create_browser_page(research_id: str, request: BrowserPageRequest):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")
    try:
        return save_browser_page(
            str(request.url),
            title=request.title,
            text=request.text,
            research_id=research_id,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.get(
    "/research/{research_id}/records",
    dependencies=[Depends(require_api_key)]
)
def research_records(
    research_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    cursor: str | None = Query(default=None, min_length=1, max_length=2000),
):

    research = get_research(research_id)

    if research is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    try:
        return get_extracted_records_page(
            research_id,
            limit=limit,
            cursor=cursor,
        )
    except InvalidCursorError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.get(
    "/research/{research_id}/audit",
    dependencies=[Depends(require_api_key)],
)
def research_records_audit(
    research_id: str,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
):
    if get_research(research_id) is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено",
        )

    try:
        return audit_research_records(
            research_id,
            issue_offset=offset,
            issue_limit=limit,
        )
    except AuditDataError as error:
        raise HTTPException(status_code=500, detail=str(error)) from error


def _remove_export_file(path: str) -> None:
    Path(path).unlink(missing_ok=True)


@app.get(
    "/research/{research_id}/export",
    dependencies=[Depends(require_api_key)]
)
def research_export(
    research_id: str,
    export_format: Literal["csv", "xlsx"] = Query(alias="format")
):
    research = get_research(research_id)

    if research is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    temporary_file = tempfile.NamedTemporaryFile(
        prefix="udc-export-",
        suffix=f".{export_format}",
        delete=False
    )
    temporary_file.close()
    temporary_path = Path(temporary_file.name)

    try:
        export_research_records(
            research_id,
            export_format,
            temporary_path
        )

    except NoRecordsError as error:
        temporary_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=409,
            detail=str(error)
        ) from error

    except ExportLimitError as error:
        temporary_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=413,
            detail=str(error)
        ) from error

    except ExportDataError as error:
        temporary_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=500,
            detail=str(error)
        ) from error

    except Exception as error:
        temporary_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=500,
            detail=f"Ошибка экспорта: {type(error).__name__}"
        ) from error

    safe_research_id = re.sub(
        r"[^A-Za-z0-9_-]+",
        "-",
        research_id
    ).strip("-")[:80] or "research"

    media_types = {
        "csv": "text/csv; charset=utf-8",
        "xlsx": (
            "application/vnd.openxmlformats-officedocument."
            "spreadsheetml.sheet"
        )
    }

    return FileResponse(
        temporary_path,
        media_type=media_types[export_format],
        filename=f"udc-{safe_research_id}.{export_format}",
        background=BackgroundTask(
            _remove_export_file,
            str(temporary_path)
        )
    )


class ArtifactExportRequest(BaseModel):
    format: Literal["csv", "xlsx"]
    ttl_seconds: int = Field(default=604800, ge=300, le=604800)


@app.post(
    "/research/{research_id}/artifacts/export",
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
def create_research_export_artifact(
    research_id: str,
    request: ArtifactExportRequest,
):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")
    try:
        return create_export_artifact(
            research_id,
            request.format,
            ttl_seconds=request.ttl_seconds,
        )
    except NoRecordsError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ExportLimitError as error:
        raise HTTPException(status_code=413, detail=str(error)) from error
    except (ExportDataError, ValueError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.get(
    "/research/{research_id}/artifacts/{artifact_id}",
    dependencies=[Depends(require_api_key)],
)
def download_research_artifact(research_id: str, artifact_id: str):
    try:
        artifact = get_artifact(research_id, artifact_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    path = Path(artifact["path"])
    if artifact["status"] not in {"ready", "delivered"} or not path.is_file():
        raise HTTPException(status_code=410, detail="Артефакт уже удалён или истёк")
    media_type = (
        "text/csv; charset=utf-8"
        if artifact["artifact_format"] == "csv"
        else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    return FileResponse(
        path,
        media_type=media_type,
        filename=f"udc-{research_id}.{artifact['artifact_format']}",
    )


@app.post(
    "/research/{research_id}/artifacts/{artifact_id}/delivered",
    dependencies=[Depends(require_api_key)],
)
def mark_research_artifact_delivered(research_id: str, artifact_id: str):
    try:
        return confirm_artifact_delivered(research_id, artifact_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.post("/artifacts/cleanup", dependencies=[Depends(require_api_key)])
def cleanup_research_artifacts(limit: int = Query(default=100, ge=1, le=1000)):
    return cleanup_expired_artifacts(limit=limit)


SpreadsheetId = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=20,
        max_length=200,
        pattern=r"^[A-Za-z0-9_-]+$",
    ),
]


class GoogleSheetsExportRequest(BaseModel):
    spreadsheet_id: SpreadsheetId


@app.post(
    "/research/{research_id}/export/google-sheets",
    dependencies=[Depends(require_api_key)],
)
def research_export_google_sheets(
    research_id: str,
    request: GoogleSheetsExportRequest,
):
    research = get_research(research_id)

    if research is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено",
        )

    try:
        result = export_to_google_sheets(
            research_id,
            request.spreadsheet_id,
        )
    except NoRecordsError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ExportLimitError as error:
        raise HTTPException(status_code=413, detail=str(error)) from error
    except GoogleSheetsConfigurationError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    except GoogleSheetsAuthenticationError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    except GoogleSheetsPermissionError as error:
        raise HTTPException(status_code=403, detail=str(error)) from error
    except GoogleSheetsNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except GoogleSheetsTemporaryError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    except GoogleSheetsRequestError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except GoogleSheetsError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=f"Ошибка экспорта в Google Sheets: {type(error).__name__}",
        ) from error

    return {
        "status": "created",
        "research_id": research_id,
        "spreadsheet_id": result.spreadsheet_id,
        "sheet_id": result.sheet_id,
        "sheet_title": result.sheet_title,
        "url": result.url,
        "rows": result.record_count,
        "columns": result.column_count,
    }


class ExtractedRecordRequest(BaseModel):
    record_type: str = Field(min_length=1, max_length=80)
    data: dict[str, Any] = Field(min_length=1)
    source_url: HttpUrl

class BulkExtractedRecordsRequest(BaseModel):
    records: list[ExtractedRecordRequest] = Field(
        min_length=1,
        max_length=1000
    )


class FactEvidenceRequest(BaseModel):
    field_path: str = Field(min_length=1, max_length=500)
    value: Any
    source_url: HttpUrl
    excerpt: str = Field(default="", max_length=5000)
    checked_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    result: Literal["source_supported", "conflicting", "unverified"]
    doubt_reason: str | None = Field(default=None, max_length=2000)
    source_accessible: bool
    source_readable: bool
    subject_match: bool | None = None
    field_match: bool | None = None
    source_type: Literal["official", "third_party", "unknown"] = "unknown"
    publication_date: str | None = Field(default=None, max_length=100)
    source_updated_at: str | None = Field(default=None, max_length=100)
    potentially_outdated: bool = False


class BulkFactEvidenceItem(FactEvidenceRequest):
    record_id: str = Field(min_length=1, max_length=100)


class BulkFactEvidenceRequest(BaseModel):
    evidence: list[BulkFactEvidenceItem] = Field(min_length=1, max_length=100)


def _save_fact_evidence_request(
    research_id: str,
    record_id: str,
    request: FactEvidenceRequest,
):
    if request.checked_at.tzinfo is None:
        raise ValueError("checked_at должен содержать часовой пояс")
    return save_fact_evidence(
        research_id,
        record_id,
        field_path=request.field_path,
        value=request.value,
        source_url=str(request.source_url),
        excerpt=request.excerpt,
        checked_at=request.checked_at.astimezone(UTC).isoformat(),
        result=request.result,
        doubt_reason=request.doubt_reason,
        source_accessible=request.source_accessible,
        source_readable=request.source_readable,
        subject_match=request.subject_match,
        field_match=request.field_match,
        source_type=request.source_type,
        publication_date=request.publication_date,
        source_updated_at=request.source_updated_at,
        potentially_outdated=request.potentially_outdated,
    )


@app.post(
    "/research/{research_id}/records",
    status_code=201,
    dependencies=[Depends(require_api_key)]
)
def create_extracted_records(
    research_id: str,
    request: ExtractedRecordRequest,
    response: Response,
):
    research = get_research(research_id)

    if research is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    try:
        result = save_extracted_record_with_status(
            research_id=research_id,
            record_type=request.record_type,
            data=request.data,
            source_url=str(request.source_url)
        )
    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        ) from error
    response.status_code = (
        status.HTTP_201_CREATED
        if result.created
        else status.HTTP_200_OK
    )

    return {
        "status": "saved" if result.created else "already_exists",
        "record_id": result.record_id,
        "research_id": research_id
    }

@app.post(
    "/research/{research_id}/records/bulk",
    status_code=201,
    dependencies=[Depends(require_api_key)]
)
def create_extracted_records_bulk(
    research_id: str,
    request: BulkExtractedRecordsRequest,
    response: Response
):
    # Проверяем, существует ли исследование
    if get_research(research_id) is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    # Преобразуем полученные объекты в словари
    records = [
        {
            "record_type": item.record_type,
            "data": item.data,
            "source_url": str(item.source_url)
        }
        for item in request.records
    ]

    # Сохраняем весь пакет одной транзакцией
    try:
        results = save_extracted_records_bulk(
            research_id, records
        )
    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        ) from error

    # Считаем новые и повторные записи
    created = sum(result.created for result in results)
    already_exists = len(results) - created

    response.status_code = 201 if created > 0 else 200

    return {
        "research_id": research_id,
        "total": len(results),
        "created": created,
        "already_exists": already_exists,
        "results": [
            {
                "record_id": result.record_id,
                "status": (
                    "saved" if result.created
                    else "already_exists"
                )
            }
            for result in results
        ]
    }


@app.post(
    "/research/{research_id}/records/{record_id}/evidence",
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
def create_fact_evidence(
    research_id: str,
    record_id: str,
    request: FactEvidenceRequest,
    response: Response,
):
    try:
        result = _save_fact_evidence_request(research_id, record_id, request)
    except FactEvidenceNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    response.status_code = 201 if result.created else 200
    return {
        "status": "saved" if result.created else "already_exists",
        "evidence_id": result.evidence_id,
        "research_id": research_id,
        "record_id": record_id,
        "matches_record_value": result.matches_record_value,
        "is_current": result.is_current,
    }


@app.post(
    "/research/{research_id}/evidence/bulk",
    dependencies=[Depends(require_api_key)],
)
def create_fact_evidence_bulk(
    research_id: str,
    request: BulkFactEvidenceRequest,
):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")
    results = []
    saved = already_exists = failed = 0
    for item in request.evidence:
        try:
            result = _save_fact_evidence_request(research_id, item.record_id, item)
            state = "saved" if result.created else "already_exists"
            saved += int(result.created)
            already_exists += int(not result.created)
            results.append({
                "record_id": item.record_id,
                "status": state,
                "evidence_id": result.evidence_id,
                "matches_record_value": result.matches_record_value,
                "is_current": result.is_current,
            })
        except (FactEvidenceNotFoundError, ValueError) as error:
            failed += 1
            results.append({
                "record_id": item.record_id,
                "status": "error",
                "error": str(error),
            })
    return {
        "research_id": research_id,
        "total": len(results),
        "saved": saved,
        "already_exists": already_exists,
        "failed": failed,
        "results": results,
    }


@app.get(
    "/research/{research_id}/records/{record_id}/evidence",
    dependencies=[Depends(require_api_key)],
)
def record_fact_evidence(research_id: str, record_id: str):
    try:
        evidence = get_fact_evidence(research_id, record_id)
    except FactEvidenceNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {
        "research_id": research_id,
        "record_id": record_id,
        "count": len(evidence),
        "evidence": evidence,
    }


@app.get(
    "/research/{research_id}/verification",
    dependencies=[Depends(require_api_key)],
)
def research_fact_verification(research_id: str):
    try:
        return build_verification_report(research_id)
    except FactEvidenceNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.get(
    "/research/{research_id}/progress",
    dependencies=[Depends(require_api_key)],
)
def research_progress(research_id: str):
    try:
        return get_research_progress(research_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


class ResearchTelemetryRequest(BaseModel):
    category: Literal["main_agent", "subagent", "tool", "other"]
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cache_read_tokens: int = Field(default=0, ge=0)
    measured: bool
    source: str = Field(min_length=1, max_length=100)
    operation_id: str | None = Field(default=None, min_length=1, max_length=200)


class ResearchTokenBudgetRequest(BaseModel):
    max_total_tokens: int = Field(ge=1, le=100_000_000)


@app.post(
    "/research/{research_id}/telemetry",
    dependencies=[Depends(require_api_key)],
)
def create_research_telemetry(
    research_id: str,
    request: ResearchTelemetryRequest,
    response: Response,
):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")
    try:
        telemetry_id, created = save_research_telemetry(
            research_id,
            category=request.category,
            input_tokens=request.input_tokens,
            output_tokens=request.output_tokens,
            cache_read_tokens=request.cache_read_tokens,
            measured=request.measured,
            source=request.source,
            operation_id=request.operation_id,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    response.status_code = 201 if created else 200
    budget = get_research_telemetry(research_id)["budget"]
    return {
        "status": "saved" if created else "already_exists",
        "telemetry_id": telemetry_id,
        "research_id": research_id,
        "budget": budget,
    }


@app.get(
    "/research/{research_id}/telemetry",
    dependencies=[Depends(require_api_key)],
)
def research_telemetry(research_id: str):
    try:
        return get_research_telemetry(research_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.put(
    "/research/{research_id}/telemetry/budget",
    dependencies=[Depends(require_api_key)],
)
def update_research_token_budget(
    research_id: str,
    request: ResearchTokenBudgetRequest,
):
    try:
        return set_research_token_budget(research_id, request.max_total_tokens)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


class ManualResearchStateRequest(BaseModel):
    status: Literal["paused", "completed"]
    reason: str = Field(min_length=2, max_length=1000)


@app.post(
    "/research/{research_id}/state",
    dependencies=[Depends(require_api_key)],
)
def set_manual_research_state(
    research_id: str,
    request: ManualResearchStateRequest,
):
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Исследование не найдено")
    try:
        read_cycle_state(research_id)
    except ValueError:
        pass
    else:
        raise HTTPException(
            status_code=409,
            detail="Состояние автономного цикла нужно менять через cycle-stop/cycle-complete",
        )
    update_research_status(research_id, request.status)
    add_event(
        research_id,
        "research_paused" if request.status == "paused" else "research_completed",
        {"reason": request.reason, "manual": True},
    )
    return {
        "research_id": research_id,
        "status": request.status,
        "reason": request.reason,
    }


class BatchRunRequest(BaseModel):
    limit: int = Field(default=3, ge=1, le=5)
    max_batches: int = Field(default=2, ge=1, le=10)
    max_attempts: int = Field(default=3, ge=1, le=10)


@app.get(
    "/research/{research_id}/batches",
    dependencies=[Depends(require_api_key)]
)
def research_batches_status(research_id: str):

    batches = get_research_batches(research_id)

    counts = {
        "pending": 0,
        "running": 0,
        "completed": 0,
        "failed": 0
    }

    for batch in batches:
        counts[batch["status"]] += 1

    return {
        "research_id": research_id,
        "total_batches": len(batches),
        "status_counts": counts,
        "batches": batches
    }


@app.post(
    "/research/{research_id}/batches/run",
    status_code=202,
    dependencies=[Depends(require_api_key)]
)
def start_research_batches(
    research_id: str,
    request: BatchRunRequest
):

    try:
        return enqueue_research_batches(
            research_id=research_id,
            limit=request.limit,
            max_batches=request.max_batches,
            max_attempts=request.max_attempts
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        ) from error

    except DiskSpaceCriticalError as error:
        raise HTTPException(
            status_code=507,
            detail={"message": str(error), "disk": error.report},
        ) from error

    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=(
                "Не удалось поставить подзадачи в очередь: "
                f"{type(error).__name__}"
            )
        ) from error

class BatchCreateRequest(BaseModel):
    queries: list[
        Annotated[
            str,
            StringConstraints(
                strip_whitespace=True,
                min_length=2,
                max_length=250
            )
        ]
    ] = Field(min_length=1, max_length=50)

@app.post(
    "/research/{research_id}/batches",
    status_code=201,
    dependencies=[Depends(require_api_key)]
)
def create_research_batches(
    research_id: str,
    request: BatchCreateRequest
):
    research = get_research(research_id)

    if research is None:
        raise HTTPException(
            status_code=404,
            detail="Исследование не найдено"
        )

    try:
        batch_ids = add_research_batches(
            research_id,
            request.queries
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        ) from error

    return {
        "research_id": research_id,
        "created": len(batch_ids),
        "batch_ids": batch_ids
    }


class ResearchDraftRequest(BaseModel):
    task: Annotated[
        str,
        StringConstraints(
            strip_whitespace=True,
            min_length=2,
            max_length=500
        )
    ]

@app.post(
    "/research/draft",
    status_code=201,
    dependencies=[Depends(require_api_key)]
)
def create_research_draft(
    request: ResearchDraftRequest
):
    init_db()

    research_id = create_research(request.task)

    add_event(
        research_id,
        "research_created",
        {
            "task": request.task
        }
    )

    return {
        "research_id": research_id,
        "status": "new",
        "task": request.task
    }


class AutonomousQueryRequest(BaseModel):
    query: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=2, max_length=250),
    ]
    reason: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=2, max_length=1000),
    ]


class AutonomousCycleRequest(BaseModel):
    queries: list[AutonomousQueryRequest] = Field(min_length=1, max_length=20)
    rationale: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=2, max_length=2000),
    ]
    max_rounds: int = Field(default=3, ge=1, le=10)
    max_search_queries: int = Field(default=12, ge=1, le=100)
    max_page_reads: int = Field(default=15, ge=1, le=100)
    max_new_queries_per_round: int = Field(default=4, ge=1, le=20)
    max_seconds: int = Field(default=1800, ge=30, le=86400)
    max_attempts: int = Field(default=2, ge=1, le=10)


class AutonomousRoundRequest(BaseModel):
    queries: list[AutonomousQueryRequest] = Field(min_length=1, max_length=20)
    rationale: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=2, max_length=2000),
    ]


class AutonomousReasonRequest(BaseModel):
    reason: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=2, max_length=2000),
    ]


class AutonomousResumeRequest(BaseModel):
    max_rounds: int | None = Field(default=None, ge=1, le=10)
    max_search_queries: int | None = Field(default=None, ge=1, le=100)
    max_page_reads: int | None = Field(default=None, ge=1, le=100)
    max_seconds: int | None = Field(default=None, ge=30, le=86400)


class RecoveryApplyRequest(BaseModel):
    diagnostic_token: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=64, max_length=64),
    ]
    confirm: bool
    older_than_minutes: int = Field(default=30, ge=1, le=10080)


@app.post(
    "/research/{research_id}/cycle",
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
def start_autonomous_cycle(
    research_id: str,
    request: AutonomousCycleRequest,
):
    try:
        return create_cycle(
            research_id,
            [item.model_dump() for item in request.queries],
            request.rationale,
            max_rounds=request.max_rounds,
            max_search_queries=request.max_search_queries,
            max_page_reads=request.max_page_reads,
            max_new_queries_per_round=request.max_new_queries_per_round,
            max_seconds=request.max_seconds,
            max_attempts=request.max_attempts,
        )
    except ValueError as error:
        code = 409 if "уже существует" in str(error) else 400
        raise HTTPException(status_code=code, detail=str(error)) from error


@app.get(
    "/research/{research_id}/cycle",
    dependencies=[Depends(require_api_key)],
)
def autonomous_cycle_state(research_id: str):
    try:
        return get_cycle_state(research_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.post(
    "/research/{research_id}/cycle/rounds",
    status_code=201,
    dependencies=[Depends(require_api_key)],
)
def create_autonomous_round(
    research_id: str,
    request: AutonomousRoundRequest,
):
    try:
        return add_cycle_round(
            research_id,
            [item.model_dump() for item in request.queries],
            request.rationale,
        )
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.post(
    "/research/{research_id}/cycle/stop",
    dependencies=[Depends(require_api_key)],
)
def stop_autonomous_cycle(
    research_id: str,
    request: AutonomousReasonRequest,
):
    try:
        return stop_cycle(research_id, request.reason)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.post(
    "/research/{research_id}/cycle/resume",
    dependencies=[Depends(require_api_key)],
)
def resume_autonomous_cycle(
    research_id: str,
    request: AutonomousResumeRequest | None = None,
):
    try:
        limits = request.model_dump() if request is not None else {}
        return resume_cycle(research_id, **limits)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.post(
    "/research/{research_id}/cycle/complete",
    dependencies=[Depends(require_api_key)],
)
def complete_autonomous_cycle(
    research_id: str,
    request: AutonomousReasonRequest,
):
    try:
        return complete_cycle(research_id, request.reason)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.get(
    "/research/{research_id}/recovery",
    dependencies=[Depends(require_api_key)],
)
def research_recovery_dry_run(
    research_id: str,
    older_than_minutes: int = Query(default=30, ge=1, le=10080),
):
    try:
        return diagnose_research(research_id, older_than_minutes)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.post(
    "/research/{research_id}/recovery",
    dependencies=[Depends(require_api_key)],
)
def apply_research_recovery(
    research_id: str,
    request: RecoveryApplyRequest,
):
    try:
        return recover_research(
            research_id,
            diagnostic_token=request.diagnostic_token,
            confirm=request.confirm,
            older_than_minutes=request.older_than_minutes,
        )
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except (RecoveryConflictError, RecoveryUnsafeError) as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


class RunnerStartRequest(BaseModel):
    planner_version: int = Field(default=0, strict=True, ge=0, le=1)
    task: str = Field(min_length=2, max_length=10000)
    target: int = Field(ge=1, le=10000)
    limits: dict[str, int | None] = Field(default_factory=dict)
    telegram_target: str | None = Field(default=None, pattern=r"^telegram:-?[0-9]+(?::[0-9]+)?$")


@app.post("/runner/start", status_code=202, dependencies=[Depends(require_api_key)])
def start_durable_research(request: RunnerStartRequest):
    from app.research_runner_store import start
    from app.runner_contract import effective_limits
    try:
        result = start(request.task, request.target, effective_limits(request.target, request.limits), request.telegram_target,
                       planner_version=request.planner_version)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    # SQLite is the durable outbox. Dispatcher retries even if Redis is unavailable.
    from app.research_runner import dispatch
    try:
        dispatch()
    except Exception:
        result["dispatch_pending"] = True
    return result


@app.get("/research/{research_id}/runner", dependencies=[Depends(require_api_key)])
def durable_research_status(research_id: str):
    from app.research_runner_store import state
    try:
        return state(research_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.post("/research/{research_id}/runner/{action}", dependencies=[Depends(require_api_key)])
def control_durable_research(research_id: str, action: Literal["pause", "resume", "cancel", "reopen", "retry-delivery"], limits: dict[str, int | None] | None = None):
    from app.research_runner_store import control
    try:
        return control(research_id, action, limits)
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


class AtomicFactEvidenceRequest(FactEvidenceRequest):
    checked_at: datetime  # Required: a transport replay must not create a new check time.


class AtomicRecordRequest(BaseModel):
    operation_id: str = Field(min_length=1, max_length=200)
    record: ExtractedRecordRequest
    evidence: list[AtomicFactEvidenceRequest] = Field(min_length=1, max_length=100)


@app.post("/research/{research_id}/records-with-evidence", dependencies=[Depends(require_api_key)])
def save_atomic_record(research_id: str, request: AtomicRecordRequest):
    from app.research_runner_store import init, atomic_save
    init()
    if get_research(research_id) is None:
        raise HTTPException(status_code=404, detail="Research not found")
    evidence = []
    for item in request.evidence:
        value = item.model_dump(mode="json")
        evidence.append(value)
    try:
        return atomic_save(research_id, request.operation_id, request.record.model_dump(mode="json"), evidence)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
