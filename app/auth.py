"""
API-key authentication.

- Keys only in header X-API-Key
- Comparison: sha256 + hmac.compare_digest (constant-time)
- Two active keys per role for rotation (current + prev)
- Dependencies are attached to the client/admin routers; /healthz has none

Order of checks (see security.AuthGuard): cheap per-IP token bucket, then the
failed-attempt lockout, then the key itself, then the per-key rate limit.
Nothing here sleeps, so a flood of bad requests cannot hold worker threads.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
from threading import Lock
from typing import Annotated

from fastapi import Depends, HTTPException, Request, Security, status
from fastapi.security import APIKeyHeader

from app.config import Settings, get_settings
from app.security import AuthGuard, api_error

log = logging.getLogger(__name__)

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def _hash(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _matches(provided: str, candidates: list[str]) -> bool:
    if not provided:
        return False
    provided_h = _hash(provided)
    ok = False
    for c in candidates:  # no early exit: same work for every candidate
        ok |= hmac.compare_digest(provided_h, _hash(c))
    return ok


_guard: AuthGuard | None = None
_guard_lock = Lock()


def get_guard(settings: Settings | None = None) -> AuthGuard:
    global _guard
    if _guard is None:
        with _guard_lock:
            if _guard is None:
                s = settings or get_settings()
                _guard = AuthGuard(s.pre_auth_rps, s.rate_limit_per_minute)
    return _guard


def reset_guard() -> None:
    """For tests: drop the cached guard."""
    global _guard
    with _guard_lock:
        _guard = None


def _limited(status_code: int, code: str, retry_after: int) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail=api_error(code, retry_after=retry_after),
        headers={"Retry-After": str(retry_after)},
    )


def parse_forwarded_for(header_values: list[str]) -> list[str]:
    """All X-Forwarded-For headers as one list, in order (several headers = one list)."""
    out: list[str] = []
    for value in header_values:
        out.extend(p.strip() for p in value.split(",") if p.strip())
    return out


def pick_client_ip(forwarded: list[str], from_right: int, peer: str) -> str:
    """The n-th address from the right (1 = last). Too short a list, or n = 0: the peer."""
    if from_right > 0 and len(forwarded) >= from_right:
        return forwarded[-from_right][:64]                 # bounded: it is a dict key later
    return peer


def client_ip(request: Request) -> str:
    # Default (CLIENT_IP_FROM_RIGHT=0): with uvicorn --proxy-headers this is the address
    # uvicorn took from X-Forwarded-For (leftmost when FORWARDED_ALLOW_IPS="*").
    # With n >= 1: the n-th entry from the right, which only trusted proxies write.
    client = getattr(request, "client", None)
    peer = client.host if client else "unknown"
    n = getattr(getattr(request.app.state, "settings", None), "client_ip_from_right", 0)
    if not isinstance(n, int) or n <= 0:
        return peer
    return pick_client_ip(parse_forwarded_for(request.headers.getlist("x-forwarded-for")), n, peer)


def _authenticate(request: Request, api_key: str | None, keys: list[str]) -> str:
    guard = get_guard(getattr(request.app.state, "settings", None))
    ip = client_ip(request)

    blocked = guard.pre_check(ip)
    if blocked:
        raise _limited(*blocked)

    if not api_key or not _matches(api_key, keys):
        guard.key_failed(ip)
        # The key itself is never logged, only the fact of the failure.
        log.info("auth failure")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=api_error("unauthorized"),
            headers={"WWW-Authenticate": "ApiKey"},
        )

    key_h = _hash(api_key)
    limited = guard.key_ok(ip, key_h)
    if limited:
        raise _limited(*limited)
    return key_h


def _app_settings(request: Request) -> Settings:
    """Settings of the running app (create_app(settings) may differ from the env cache)."""
    return getattr(request.app.state, "settings", None) or get_settings()


def require_client(
    request: Request,
    api_key: Annotated[str | None, Security(_api_key_header)] = None,
    settings: Settings = Depends(_app_settings),
) -> str:
    """Dependency: valid client key. Returns the key hash for logging."""
    return _authenticate(request, api_key, settings.client_keys())


def require_admin(
    request: Request,
    api_key: Annotated[str | None, Security(_api_key_header)] = None,
    settings: Settings = Depends(_app_settings),
) -> str:
    """Dependency: valid admin key."""
    return _authenticate(request, api_key, settings.admin_keys())
