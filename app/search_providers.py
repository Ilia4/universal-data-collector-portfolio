
import os

import requests

from app.search import search_web
from app.search_urls import filter_search_url


def search_ddgs(query: str, limit: int = 5) -> list[dict]:
    return search_web(query, limit)


def search_searxng(
    query: str,
    limit: int = 5,
    base_url: str | None = None
) -> list[dict]:

    url = (
        base_url
        or os.getenv("UDC_SEARXNG_URL", "")
    ).rstrip("/")

    if not url:
        raise ValueError("Не настроен UDC_SEARXNG_URL")

    response = requests.get(
        f"{url}/search",
        params={
            "q": query,
            "format": "json",
            "language": "ru-RU"
        },
        timeout=15,
        allow_redirects=False
    )

    if 300 <= response.status_code < 400:
        raise ValueError("Неожиданное перенаправление SearXNG")

    response.raise_for_status()

    data = response.json()

    if not isinstance(data, dict):
        raise ValueError("Некорректный ответ SearXNG")

    results = data.get("results", [])

    if not isinstance(results, list):
        raise ValueError("Некорректный список результатов SearXNG")

    websites = []

    for result in results:
        if not isinstance(result, dict):
            continue

        result_url = filter_search_url(
            result.get("url", "")
        )

        if result_url is None:
            continue

        websites.append({
            "title": result.get("title", ""),
            "url": result_url,
            "description": result.get("content", "")
        })

        if len(websites) >= limit:
            break

    return websites
