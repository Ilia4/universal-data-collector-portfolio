
from collections.abc import Callable

from app import storage
from app.crawler import PageReadError, normalize_page_url, read_page
from app.search_multi import search_multi


def collect_pages(
    query: str,
    limit: int = 5,
    *,
    research_id: str | None = None,
    claim_url: Callable[[str, str], tuple[bool, str]] | None = None,
    finish_url: Callable[[str, bool, str | None], None] | None = None,
):

    search_data = search_multi(query, limit)
    search_results = search_data["results"]

    pages = []
    seen_urls = set()
    duplicates_skipped = 0
    skipped = []

    for result in search_results:

        url = result.get("url", "")
        providers = result.get("providers", [])

        if not url:
            pages.append({
                "url": "",
                "title": result.get("title", ""),
                "status": "error",
                "error": "MissingURL",
                "providers": providers
            })
            continue

        normalized_url = url.rstrip("/")

        if normalized_url in seen_urls:
            duplicates_skipped += 1
            continue

        seen_urls.add(normalized_url)

        if claim_url is not None:
            allowed, reason = claim_url(url, result.get("title", ""))
            if not allowed:
                skipped.append({
                    "url": url,
                    "title": result.get("title", ""),
                    "reason": reason,
                    "providers": providers,
                })
                continue

        try:
            page = read_page(url)
            if research_id is not None:
                storage.touch_page_snapshot(
                    normalize_page_url(url), research_id=research_id
                )

            pages.append({
                "url": page["url"],
                "title": page["title"],
                "status": "ok",
                "text_length": len(page["text"]),
                "text": page["text"],
                "final_url": page.get("final_url", page["url"]),
                "content_hash": page.get("content_hash"),
                "source_method": page.get("source_method", "http"),
                "cache_hit": page.get("cache_hit", False),
                "attempts": page.get("attempts", 1),
                "providers": providers
            })

            if finish_url is not None:
                finish_url(url, True, None)

        except PageReadError as error:
            pages.append({
                "url": url,
                "title": result.get("title", ""),
                "status": "error",
                "error": error.code,
                "error_detail": error.as_dict(),
                "providers": providers
            })

            if finish_url is not None:
                finish_url(url, False, error.code)

        except Exception as error:
            pages.append({
                "url": url,
                "title": result.get("title", ""),
                "status": "error",
                "error": type(error).__name__,
                "error_detail": {
                    "code": "internal_read_error",
                    "message": type(error).__name__,
                    "retryable": False,
                    "browser_recommended": False,
                    "attempts": 1,
                },
                "providers": providers,
            })
            if finish_url is not None:
                finish_url(url, False, type(error).__name__)

    return {
        "query": query,
        "found": len(search_results),
        "unique_urls": len(seen_urls),
        "duplicates_skipped": duplicates_skipped,
        "already_processed_skipped": len(skipped),
        "read_ok": sum(
            1 for page in pages
            if page["status"] == "ok"
        ),
        "providers_used": search_data.get(
            "providers_used", []
        ),
        "provider_errors": search_data.get(
            "provider_errors", []
        ),
        "pages": pages,
        "skipped": skipped,
    }
