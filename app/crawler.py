from __future__ import annotations

import gzip
import os
import socket
import time
import zlib
from dataclasses import dataclass
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup

from app import storage
from app.pinned_connection import open_public_connection


MAX_PAGE_BYTES = 2 * 1024 * 1024
MAX_TEXT_CHARS = 100_000
MAX_REDIRECTS = 3
DEFAULT_CACHE_TTL_SECONDS = 24 * 60 * 60
DEFAULT_MAX_ATTEMPTS = 3
RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
BROWSER_RECOMMENDED_STATUSES = frozenset({401, 403, 407, 429, 447})
# Failures that can be a network/geo restriction of THIS server rather than a
# property of the site; only these are retried once through the optional bridge.
BRIDGE_FALLBACK_CODES = frozenset({"timeout", "network_error", "http_403", "http_451"})
MAX_PDF_PAGES = 30
PDF_MIME_TYPES = frozenset({"application/pdf", "application/x-pdf"})


@dataclass
class PageReadError(ValueError):
    code: str
    message: str
    url: str
    retryable: bool = False
    http_status: int | None = None
    browser_recommended: bool = False
    attempts: int = 1

    def __str__(self) -> str:
        return self.message

    def as_dict(self) -> dict:
        return {
            "code": self.code,
            "message": self.message,
            "url": self.url,
            "retryable": self.retryable,
            "http_status": self.http_status,
            "browser_recommended": self.browser_recommended,
            "attempts": self.attempts,
        }


def normalize_page_url(url: str) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ValueError("Не указан URL")
    parsed = urlsplit(url.strip())
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise ValueError("Разрешены только публичные HTTP(S)-URL без credentials")
    host = (parsed.hostname or "").lower()
    port = parsed.port
    if port and not (
        (parsed.scheme.lower() == "http" and port == 80)
        or (parsed.scheme.lower() == "https" and port == 443)
    ):
        host = f"{host}:{port}"
    return urlunsplit(
        (parsed.scheme.lower(), host, parsed.path or "/", parsed.query, "")
    )


def _positive_int_env(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError:
        return default
    return value if value > 0 else default


def _request_path(url: str) -> str:
    parsed = urlsplit(url)
    path = quote(parsed.path or "/", safe="/%:@!$&'()*+,;=-._~")
    if parsed.query:
        path += "?" + quote(parsed.query, safe="/?:@!$&'()*+,;=%-._~")
    return path


def _read_response_bytes(response, *, url: str) -> bytes:
    content_length = response.getheader("Content-Length")
    if content_length and content_length.isdigit() and int(content_length) > MAX_PAGE_BYTES:
        raise PageReadError("page_too_large", "Размер страницы превышает 2 МБ", url)

    chunks: list[bytes] = []
    total_size = 0
    while True:
        chunk = response.read(8192)
        if not chunk:
            break
        total_size += len(chunk)
        if total_size > MAX_PAGE_BYTES:
            raise PageReadError("page_too_large", "Размер страницы превышает 2 МБ", url)
        chunks.append(chunk)

    raw = b"".join(chunks)
    encoding = response.getheader("Content-Encoding", "identity").lower().strip()
    try:
        if encoding in {"", "identity"}:
            decoded = raw
        elif encoding == "gzip":
            decoded = gzip.decompress(raw)
        elif encoding == "deflate":
            decoded = zlib.decompress(raw)
        else:
            raise PageReadError(
                "unsupported_content_encoding",
                f"Неподдерживаемое сжатие HTTP: {encoding}",
                url,
            )
    except (gzip.BadGzipFile, zlib.error) as error:
        raise PageReadError(
            "invalid_compressed_response",
            "Сайт вернул повреждённый сжатый ответ",
            url,
        ) from error
    if len(decoded) > MAX_PAGE_BYTES:
        raise PageReadError("page_too_large", "Размер распакованной страницы превышает 2 МБ", url)
    return decoded


def _pdf_text(body: bytes, url: str) -> tuple[str, str]:
    try:
        from pypdf import PdfReader
        import io
        reader = PdfReader(io.BytesIO(body))
        parts = []
        for page in reader.pages[:MAX_PDF_PAGES]:
            parts.append(page.extract_text() or "")
        title = ""
        if reader.metadata and reader.metadata.title:
            title = str(reader.metadata.title)
    except ImportError as error:
        raise PageReadError("unsupported_content_type", "PDF не поддерживается: нет pypdf", url) from error
    except Exception as error:
        raise PageReadError("parse_error", "Не удалось разобрать PDF", url) from error
    text = " ".join(" ".join(parts).split())
    if not text:
        raise PageReadError("empty_page", "PDF не содержит извлекаемого текста (скан?)", url)
    return title, text


def _fetch_once(url: str, via_proxy: bool = False) -> dict:
    current_url = normalize_page_url(url)
    for redirect_count in range(MAX_REDIRECTS + 1):
        connection = (open_public_connection(current_url, via_proxy=True) if via_proxy
                      else open_public_connection(current_url))
        try:
            connection.request(
                "GET",
                _request_path(current_url),
                headers={
                    "User-Agent": "UniversalDataCollector/0.4",
                    "Accept": "text/html,application/xhtml+xml,application/pdf;q=0.9",
                    "Accept-Encoding": "gzip, deflate, identity",
                    "Connection": "close",
                },
            )
            response = connection.getresponse()
            status = int(response.status)
            if 300 <= status < 400:
                location = response.getheader("Location", "").strip()
                if not location:
                    raise PageReadError("invalid_redirect", "Сайт вернул перенаправление без Location", current_url, http_status=status)
                if redirect_count >= MAX_REDIRECTS:
                    raise PageReadError("too_many_redirects", "Превышен лимит перенаправлений", current_url, http_status=status)
                current_url = normalize_page_url(urljoin(current_url, location))
                continue
            if not 200 <= status < 300:
                raise PageReadError(
                    f"http_{status}",
                    f"Сайт вернул HTTP {status}",
                    current_url,
                    retryable=status in RETRYABLE_HTTP_STATUSES,
                    http_status=status,
                    browser_recommended=status in BROWSER_RECOMMENDED_STATUSES,
                )

            content_type = response.getheader("Content-Type", "")
            mime_type = content_type.split(";", 1)[0].strip().lower()
            is_pdf = mime_type in PDF_MIME_TYPES or (
                mime_type == "application/octet-stream" and urlsplit(current_url).path.lower().endswith(".pdf"))
            if mime_type not in {"text/html", "application/xhtml+xml"} and not is_pdf:
                raise PageReadError(
                    "unsupported_content_type",
                    f"Сайт вернул {mime_type or 'неизвестный MIME'}, а не HTML",
                    current_url,
                    http_status=status,
                )
            body = _read_response_bytes(response, url=current_url)
        finally:
            connection.close()

        if is_pdf:
            title, text = _pdf_text(body, current_url)
            return {
                "url": url, "final_url": current_url, "title": title, "text": text[:MAX_TEXT_CHARS],
                "http_status": status, "content_type": "application/pdf",
            }
        try:
            soup = BeautifulSoup(body, "html.parser")
            title = soup.title.get_text(strip=True) if soup.title else ""
            for tag in soup(["script", "style", "nav", "footer", "noscript"]):
                tag.decompose()
            text = " ".join(soup.stripped_strings)
        except Exception as error:
            raise PageReadError("parse_error", "Не удалось разобрать HTML-страницу", current_url) from error
        if not text:
            raise PageReadError(
                "empty_page",
                "HTML-страница не содержит читаемого текста",
                current_url,
                browser_recommended=True,
            )
        return {
            "url": url,
            "final_url": current_url,
            "title": title,
            "text": text[:MAX_TEXT_CHARS],
            "http_status": status,
            "content_type": mime_type,
        }
    raise AssertionError("redirect loop must return or raise")


def read_page(
    url: str,
    *,
    research_id: str | None = None,
    force_refresh: bool = False,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> dict:
    if not 1 <= max_attempts <= 5:
        raise ValueError("max_attempts должен быть от 1 до 5")
    try:
        normalized_url = normalize_page_url(url)
    except ValueError as error:
        raise PageReadError("invalid_url", str(error), str(url)) from error

    if not force_refresh:
        cached = storage.get_page_snapshot(
            normalized_url,
            max_age_seconds=_positive_int_env("UDC_PAGE_CACHE_TTL_SECONDS", DEFAULT_CACHE_TTL_SECONDS),
        )
        if cached is not None:
            storage.touch_page_snapshot(normalized_url, research_id=research_id)
            return {
                "url": cached["url"],
                "final_url": cached["final_url"],
                "title": cached["title"],
                "text": cached["text"],
                "http_status": cached["http_status"],
                "content_type": cached["content_type"],
                "content_hash": cached["content_hash"],
                "source_method": cached["source_method"],
                "fetched_at": cached["fetched_at"],
                "cache_hit": True,
                "attempts": 0,
            }

    def via_bridge(error, attempt):
        """One extra try through the optional RF bridge for network/geo failures."""
        from app.pinned_connection import fetch_proxy
        if getattr(error, "code", "") not in BRIDGE_FALLBACK_CODES or fetch_proxy() is None:
            return None
        try:
            page = _fetch_once(normalized_url, via_proxy=True)
        except (PageReadError, OSError, ValueError):
            return None
        saved = storage.save_page_snapshot(
            normalized_url=normalized_url, url=normalized_url, final_url=page["final_url"],
            title=page["title"], text=page["text"], http_status=page["http_status"],
            content_type=page["content_type"], source_method="http", research_id=research_id)
        return {**page, **saved, "cache_hit": False, "attempts": attempt, "via_bridge": True}

    last_error: PageReadError | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            page = _fetch_once(normalized_url)
            saved = storage.save_page_snapshot(
                normalized_url=normalized_url,
                url=normalized_url,
                final_url=page["final_url"],
                title=page["title"],
                text=page["text"],
                http_status=page["http_status"],
                content_type=page["content_type"],
                source_method="http",
                research_id=research_id,
            )
            return {**page, **saved, "cache_hit": False, "attempts": attempt}
        except PageReadError as error:
            error.attempts = attempt
            last_error = error
            if not error.retryable or attempt >= max_attempts:
                bridged = via_bridge(error, attempt)
                if bridged is not None:
                    return bridged
                raise
        except (TimeoutError, socket.timeout) as error:
            last_error = PageReadError(
                "timeout", "Истекло время ожидания ответа сайта", normalized_url,
                retryable=True, attempts=attempt,
            )
            if attempt >= max_attempts:
                bridged = via_bridge(last_error, attempt)
                if bridged is not None:
                    return bridged
                raise last_error from error
        except OSError as error:
            last_error = PageReadError(
                "network_error", f"Сетевая ошибка: {type(error).__name__}", normalized_url,
                retryable=True, attempts=attempt,
            )
            if attempt >= max_attempts:
                bridged = via_bridge(last_error, attempt)
                if bridged is not None:
                    return bridged
                raise last_error from error
        time.sleep(min(2 ** (attempt - 1), 4))

    raise last_error or PageReadError("unknown_error", "Неизвестная ошибка чтения", normalized_url)


def save_browser_page(
    url: str,
    *,
    title: str,
    text: str,
    research_id: str | None = None,
) -> dict:
    """Store text that Hermes actually read using its supported browser."""

    normalized_url = normalize_page_url(url)
    saved = storage.save_page_snapshot(
        normalized_url=normalized_url,
        url=normalized_url,
        final_url=normalized_url,
        title=title.strip(),
        text=text,
        http_status=200,
        content_type="text/html",
        source_method="browser",
        research_id=research_id,
    )
    return {
        "url": normalized_url,
        "title": title.strip(),
        "text_length": len(text),
        **saved,
    }
