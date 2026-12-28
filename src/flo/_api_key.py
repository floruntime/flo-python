"""The key a client presents, and where it may be sent."""

import asyncio
import ipaddress
import os
import re

from .exceptions import (
    ForbiddenError,
    InvalidApiKeyError,
    KeyOffLoopbackError,
    NoNamespaceError,
    UnauthorizedError,
)

_KEY_VAR = "FLO_API_KEY"
_TRUST_VAR = "FLO_PLAINTEXT_CLIENTS"
_TRUSTED = "trusted-network"
_KEY_SHAPE = re.compile(r"flo_key_[0-9a-f]{80}")


def resolve_api_key(option: str | None) -> str | None:
    """The option's key, else FLO_API_KEY's. Raises InvalidApiKeyError, which
    never holds the text, when it isn't a key."""
    key = (os.environ.get(_KEY_VAR, "") if option is None else option).strip()
    if option is None and not key:
        return None
    if not _KEY_SHAPE.fullmatch(key):
        raise InvalidApiKeyError()
    return key


def resolve_trust(option: bool) -> bool:
    """Whether a key may cross the network to the server unencrypted."""
    return option or os.environ.get(_TRUST_VAR, "").strip() == _TRUSTED


def is_loopback(address: str) -> bool:
    """Whether an address is this machine: 127.0.0.0/8, also as ::ffff:127.x, or ::1."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback


def peer_address(writer: asyncio.StreamWriter) -> str:
    """The address a connection reached."""
    peer = writer.get_extra_info("peername")
    return str(peer[0]) if peer else "an unknown address"


def not_for_this_key(exc: BaseException) -> bool:
    """Whether exc stays the same until someone changes the key, its grants,
    the namespace or the client's options. A worker stops on one: asking
    again gets the same answer."""
    return isinstance(
        exc, (UnauthorizedError, ForbiddenError, NoNamespaceError, KeyOffLoopbackError)
    )
