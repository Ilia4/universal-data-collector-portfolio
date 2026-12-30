
import hashlib
import json
import os

from app import storage

from app.search_providers import (
    search_ddgs,
    search_searxng
)
from app.search_merge import merge_search_results


def search_multi(
    query: str,
    limit: int = 5
) -> dict:

    if not 1 <= limit <= 20:
        raise ValueError("Лимит должен быть от 1 до 20")

    configured = ["ddgs"]
    if os.getenv("UDC_SEARXNG_URL", "").strip():
        configured.append("searxng")
    cache_key = hashlib.sha256(
        json.dumps(
            {"query": query.strip().casefold(), "limit": limit, "providers": configured},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    try:
        cache_ttl = max(1, int(os.getenv("UDC_SEARCH_CACHE_TTL_SECONDS", "900")))
    except ValueError:
        cache_ttl = 900
    cached = storage.get_cached_search(cache_key, max_age_seconds=cache_ttl)
    if cached is not None:
        return {**cached, "cache_hit": True}

    sources = {}
    provider_errors = []

    providers = [
        ("ddgs", search_ddgs)
    ]

    # SearXNG подключается, если указан его адрес
    if "searxng" in configured:
        providers.append(
            ("searxng", search_searxng)
        )

    for name, search_function in providers:
        try:
            results = search_function(query, limit)
            sources[name] = results

        except Exception as error:
            provider_errors.append({
                "provider": name,
                "error": type(error).__name__
            })

    if not sources:
        raise RuntimeError(
            "Все поисковые провайдеры завершились с ошибкой"
        )

    merged_results = merge_search_results(
        sources,
        limit=limit
    )

    response = {
        "query": query,
        "count": len(merged_results),
        "results": merged_results,
        "providers_used": list(sources.keys()),
        "provider_errors": provider_errors,
        "cache_hit": False,
    }
    if not provider_errors and merged_results:
        storage.save_cached_search(cache_key, query, response)
    return response
