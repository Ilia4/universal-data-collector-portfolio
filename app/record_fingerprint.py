from __future__ import annotations

import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def normalized_record_values(
    research_id: str,
    record_type: str,
    source_url: str,
    data: dict[str, Any],
) -> tuple[str, str, str, str]:
    return (
        research_id,
        record_type.strip(),
        source_url.strip(),
        canonical_json(data),
    )


def record_fingerprint(
    research_id: str,
    record_type: str,
    source_url: str,
    data: dict[str, Any],
) -> str:
    normalized = normalized_record_values(
        research_id,
        record_type,
        source_url,
        data,
    )
    fingerprint_payload = canonical_json(
        {
            "research_id": normalized[0],
            "record_type": normalized[1],
            "source_url": normalized[2],
            "data": json.loads(normalized[3]),
        }
    )
    return hashlib.sha256(fingerprint_payload.encode("utf-8")).hexdigest()


def data_fingerprint(data: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(data).encode("utf-8")).hexdigest()
