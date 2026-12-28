"""Namespaces for the live tests, each test's its own."""

import os
import secrets

# Made by the server's operator for this run, comma-separated: a client with a
# key may make only 32 itself, fewer than there are tests.
_made = [n for n in os.environ.get("FLO_LIVE_NAMESPACES", "").split(",") if n]


def fresh_namespace() -> str:
    """One no other test has."""
    return _made.pop(0) if _made else f"sdk-live-{secrets.token_hex(4)}"
