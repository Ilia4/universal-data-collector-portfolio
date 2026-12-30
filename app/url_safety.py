
import socket
import ipaddress

from urllib.parse import urlsplit


def validate_public_url(url: str) -> str:
    try:
        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https"):
            raise ValueError("Запрещённый протокол")

        if not parsed.hostname:
            raise ValueError("Отсутствует домен")

        if parsed.username is not None or parsed.password is not None:
            raise ValueError("Авторизация в URL запрещена")

        port = parsed.port

        if port is not None and port not in (80, 443):
            raise ValueError("Запрещённый порт")

        addresses = socket.getaddrinfo(
            parsed.hostname,
            port or (443 if parsed.scheme == "https" else 80),
            type=socket.SOCK_STREAM
        )

        if not addresses:
            raise ValueError("IP-адрес не найден")

        for address in addresses:
            ip = ipaddress.ip_address(
                address[4][0]
            )

            if not ip.is_global:
                raise ValueError(
                    f"Внутренний или запрещённый IP: {ip}"
                )

        return url

    except (socket.gaierror, UnicodeError) as error:
        raise ValueError(
            "Не удалось определить безопасный IP сайта"
        ) from error
