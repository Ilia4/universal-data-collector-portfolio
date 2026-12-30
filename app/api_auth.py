
import os
import secrets

from fastapi import HTTPException, Security
from fastapi.security import APIKeyHeader


api_key_header = APIKeyHeader(
    name="X-UDC-API-Key",
    auto_error=False
)


def require_api_key(
    api_key: str | None = Security(api_key_header)
) -> None:

    expected_key = os.getenv("UDC_API_KEY")

    # Если ключ не настроен, доступ закрыт
    if not expected_key:
        raise HTTPException(
            status_code=503,
            detail="UDC_API_KEY не настроен"
        )

    # Сравниваем ключи безопасным способом
    if (
        not api_key
        or not secrets.compare_digest(
            api_key,
            expected_key
        )
    ):
        raise HTTPException(
            status_code=401,
            detail="Неверный API-ключ"
        )
