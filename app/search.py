import os
import time

from ddgs import DDGS

from app.search_urls import filter_search_url

def search_web(query: str, limit: int = 5):
    retries = max(1, min(int(os.getenv("UDC_SEARCH_RETRIES", "3")), 5))
    retry_delay = max(
        0.0,
        min(float(os.getenv("UDC_SEARCH_RETRY_DELAY", "1")), 10.0)
    )

    for attempt in range(1, retries + 1):
        try:
            results = DDGS(timeout=10).text(
                query=query,
                region="ru-ru",
                max_results=limit
            )
            break
        except Exception:
            if attempt == retries:
                raise
            time.sleep(retry_delay * attempt)

    websites = []

    for result in results:
        url = filter_search_url(result.get("href", ""))

        if url is None:
            continue

        websites.append({
            "title": result.get("title", ""),
            "url": url,
            "description": result.get("body", "")
        })

    return websites