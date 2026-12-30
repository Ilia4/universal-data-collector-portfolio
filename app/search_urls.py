from urllib.parse import urlsplit

def filter_search_url(raw_url: str) -> str | None:
    if not isinstance(raw_url, str):
        return None

    url = raw_url.strip()

    if not url:
        return None

    if any(ch.isspace() or ch in '“”<>' for ch in url):
        return None

    try:
        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https"):
            return None

        if not parsed.hostname:
            return None

        if parsed.username or parsed.password:
            return None

        if parsed.port not in (None, 80, 443):
            return None

    except ValueError:
        return None

    host = parsed.hostname.lower().rstrip(".")
    path = parsed.path.lower()

    if host in ("bing.com", "www.bing.com"):
        if path.startswith(("/ck/", "/aclick", "/clev")):
            return None

    return url
