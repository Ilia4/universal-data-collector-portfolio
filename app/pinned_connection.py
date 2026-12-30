import ipaddress
import os
import socket
import ssl
import struct

from http.client import HTTPConnection, HTTPSConnection
from urllib.parse import urlsplit

from app.url_safety import validate_public_url


def fetch_proxy():
    """Optional SOCKS5 bridge ("host:port") used only as a fallback for sites
    that are unreachable or geo-blocked from this server."""
    value = os.getenv("UDC_FETCH_PROXY", "").strip()
    if not value:
        return None
    host, _, port = value.removeprefix("socks5://").rpartition(":")
    if not host or not port.isdigit():
        raise ValueError("UDC_FETCH_PROXY must look like 127.0.0.1:1080")
    return host, int(port)


def socks5_connect(proxy, host, port, timeout):
    """Minimal RFC 1928 CONNECT without authentication. The hostname is sent to
    the bridge, so DNS is resolved on its side (the local pre-check already
    proved the name only points at public addresses)."""
    sock = socket.create_connection(proxy, timeout=timeout)
    try:
        sock.sendall(b"\x05\x01\x00")
        if sock.recv(2) != b"\x05\x00":
            raise OSError("SOCKS5 bridge refused the handshake")
        name = host.encode("idna")
        sock.sendall(b"\x05\x01\x00\x03" + bytes([len(name)]) + name + struct.pack("!H", port))
        reply = b""
        while len(reply) < 4:
            chunk = sock.recv(4 - len(reply))
            if not chunk:
                raise OSError("SOCKS5 bridge closed the connection")
            reply += chunk
        if reply[1] != 0:
            raise OSError(f"SOCKS5 bridge could not connect (code {reply[1]})")
        tail = {1: 4, 4: 16}.get(reply[3])
        if tail is None:
            tail = sock.recv(1)[0]
        remaining = tail + 2
        while remaining > 0:
            chunk = sock.recv(remaining)
            if not chunk:
                raise OSError("SOCKS5 bridge closed the connection")
            remaining -= len(chunk)
        return sock
    except Exception:
        sock.close()
        raise


class PinnedHTTPConnection(HTTPConnection):
    def __init__(self, host, port, ip, timeout=10, proxy=None):
        self.pinned_ip = ip
        self.proxy = proxy
        super().__init__(host, port, timeout=timeout)

    def connect(self):
        if self.proxy:
            self.sock = socks5_connect(self.proxy, self.host, self.port, self.timeout)
            return
        self.sock = socket.create_connection(
            (self.pinned_ip, self.port),
            timeout=self.timeout
        )


class PinnedHTTPSConnection(HTTPSConnection):
    def __init__(self, host, port, ip, timeout=10, proxy=None):
        self.pinned_ip = ip
        self.proxy = proxy
        super().__init__(
            host,
            port,
            timeout=timeout,
            context=ssl.create_default_context()
        )

    def connect(self):
        sock = (socks5_connect(self.proxy, self.host, self.port, self.timeout) if self.proxy
                else socket.create_connection((self.pinned_ip, self.port), timeout=self.timeout))

        try:
            self.sock = self._context.wrap_socket(
                sock,
                server_hostname=self.host
            )
        except Exception:
            sock.close()
            raise


def open_public_connection(url: str, *, via_proxy: bool = False):
    validate_public_url(url)

    parsed = urlsplit(url)
    host = parsed.hostname
    port = parsed.port or (
        443 if parsed.scheme == "https" else 80
    )

    addresses = socket.getaddrinfo(
        host,
        port,
        type=socket.SOCK_STREAM
    )

    ips = [
        address[4][0]
        for address in addresses
    ]

    if not ips:
        raise ValueError("IP-адрес не найден")

    if any(
        not ipaddress.ip_address(ip).is_global
        for ip in ips
    ):
        raise ValueError("Обнаружен непубличный IP")

    ip = ips[0]
    proxy = fetch_proxy() if via_proxy else None
    if via_proxy and proxy is None:
        raise ValueError("Мост UDC_FETCH_PROXY не настроен")

    connection_class = (
        PinnedHTTPSConnection
        if parsed.scheme == "https"
        else PinnedHTTPConnection
    )

    return connection_class(host, port, ip, proxy=proxy)
