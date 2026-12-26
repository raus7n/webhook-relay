"""SSRF protection. Client URLs are untrusted input that our servers will connect to.

Checking at registration is not enough, because DNS can change afterwards (rebinding). So the
address is checked again at connect time, inside the resolver whose answer is actually dialled.
"""

import ipaddress
from urllib.parse import urlsplit

from aiohttp.abc import AbstractResolver
from aiohttp.resolver import DefaultResolver

# Ranges that embed an IPv4 address and could tunnel to a private one.
_TUNNELS = [ipaddress.ip_network(n) for n in ("64:ff9b::/96", "64:ff9b:1::/48", "2002::/16")]


class UnsafeURL(ValueError):
    pass


def is_public(address: str) -> bool:
    ip = ipaddress.ip_address(address.split("%")[0])
    if ip.version == 6:
        if ip.ipv4_mapped:
            ip = ip.ipv4_mapped
        elif any(ip in net for net in _TUNNELS):
            return False
    return ip.is_global and not ip.is_multicast


def check_url(url: str, *, allow_http: bool, allow_private: bool) -> None:
    try:
        parts = urlsplit(url)
        host = parts.hostname
        _ = parts.port
    except ValueError as exc:
        raise UnsafeURL("malformed URL") from exc
    if parts.scheme != "https" and not (allow_http and parts.scheme == "http"):
        raise UnsafeURL("URL must use https")
    if not host:
        raise UnsafeURL("URL has no host")
    if parts.username or parts.password:
        raise UnsafeURL("URL must not contain credentials")
    if allow_private:
        return
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
        raise UnsafeURL("URL points to an internal host")
    try:
        public = is_public(host)
    except ValueError:
        return  # a DNS name: checked by SafeResolver when connecting
    if not public:
        raise UnsafeURL("URL points to a non-public address")


class SafeResolver(AbstractResolver):
    def __init__(self, allow_private: bool):
        self._inner = DefaultResolver()
        self._allow_private = allow_private

    async def resolve(self, host, port=0, family=0):
        results = await self._inner.resolve(host, port, family)
        if self._allow_private:
            return results
        safe = [r for r in results if is_public(r["host"])]
        if not safe:
            raise OSError(f"{host} resolves only to non-public addresses")
        return safe

    async def close(self):
        await self._inner.close()
