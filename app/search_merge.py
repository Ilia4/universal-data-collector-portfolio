
from urllib.parse import urlsplit, urlunsplit

from app.search_urls import filter_search_url


def merge_search_results(
    sources: dict[str, list[dict]],
    limit: int = 20
) -> list[dict]:

    if limit < 1:
        raise ValueError("Лимит должен быть больше нуля")

    merged = {}

    max_count = max(
        (len(results) for results in sources.values()),
        default=0
    )

    for position in range(max_count):
        for provider, results in sources.items():

            if position >= len(results):
                continue

            result = results[position]
            url = filter_search_url(result.get("url", ""))

            if url is None:
                continue

            parsed = urlsplit(url)

            normalized = urlunsplit((
                parsed.scheme.lower(),
                parsed.netloc.lower(),
                parsed.path.rstrip("/") or "/",
                parsed.query,
                ""
            ))

            if normalized not in merged:
                merged[normalized] = {
                    "title": result.get("title", ""),
                    "url": url,
                    "description": result.get("description", ""),
                    "providers": [provider]
                }

            elif provider not in merged[normalized]["providers"]:
                merged[normalized]["providers"].append(provider)

    return list(merged.values())[:limit]
