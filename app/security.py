"""
Framework-free security helpers (no fastapi / starlette imports).

- FailureTracker : failed-auth lockout per IP, sliding window, bounded memory
- TokenBuckets   : cheap per-IP limiter that runs BEFORE the key is checked
- SlidingLimiter : per-key request limit (after the key is verified)
- BodyLimitMiddleware : pure-ASGI 413 for oversized bodies (Content-Length or streamed)
- sanitize_*     : error bodies that never echo user input or exception text
- safe_exc_summary : exception description for logs without the message text

Nothing here sleeps: a limited client gets an immediate answer, so a flood of
bad requests cannot occupy worker threads.
"""

from __future__ import annotations

import json
import math
import re
import time
import traceback
from collections import OrderedDict, deque
from threading import Lock
from typing import Any, Callable

from app.utils import new_request_id

Clock = Callable[[], float]

MAX_TRACKED_IPS = 10_000
FAIL_LIMIT = 5
FAIL_WINDOW_SEC = 600.0

# --------------------------------------------------------------------------
# Limiters
# --------------------------------------------------------------------------


class FailureTracker:
    """Failed attempts per identity in a sliding window.

    After `limit` failures inside `window` seconds the identity is blocked
    until the oldest of those failures leaves the window. Blocked requests are
    NOT recorded again, so the block always ends. The table holds at most
    `max_entries` identities: expired ones go first, then the least recently
    touched.
    """

    def __init__(
        self,
        limit: int = FAIL_LIMIT,
        window: float = FAIL_WINDOW_SEC,
        max_entries: int = MAX_TRACKED_IPS,
        clock: Clock = time.monotonic,
    ) -> None:
        self.limit = limit
        self.window = window
        self.max_entries = max_entries
        self._clock = clock
        self._data: "OrderedDict[str, deque[float]]" = OrderedDict()
        self._lock = Lock()

    def __len__(self) -> int:
        return len(self._data)

    def _trim(self, dq: "deque[float]", now: float) -> None:
        while dq and now - dq[0] >= self.window:
            dq.popleft()

    def blocked_for(self, identity: str) -> int:
        """Seconds until the identity may try again; 0 if not blocked."""
        now = self._clock()
        with self._lock:
            dq = self._data.get(identity)
            if dq is None:
                return 0
            self._trim(dq, now)
            if not dq:
                del self._data[identity]
                return 0
            if len(dq) < self.limit:
                return 0
            return max(1, math.ceil(self.window - (now - dq[0])))

    def record(self, identity: str) -> None:
        now = self._clock()
        with self._lock:
            dq = self._data.get(identity)
            if dq is None:
                self._make_room(now)
                dq = self._data[identity] = deque(maxlen=self.limit)
            else:
                self._data.move_to_end(identity)
            self._trim(dq, now)
            dq.append(now)

    def reset(self, identity: str) -> None:
        with self._lock:
            self._data.pop(identity, None)

    def _make_room(self, now: float) -> None:
        if len(self._data) < self.max_entries:
            return
        # 1) drop expired entries (oldest-touched first, stop once there is room)
        for ident in list(self._data):
            dq = self._data[ident]
            self._trim(dq, now)
            if not dq:
                del self._data[ident]
            if len(self._data) < self.max_entries:
                return
        # 2) still full: evict least recently touched
        while len(self._data) >= self.max_entries:
            self._data.popitem(last=False)


class TokenBuckets:
    """Token bucket per identity (IP). `rate` tokens/s, capacity `burst`."""

    def __init__(
        self,
        rate: float,
        burst: float | None = None,
        max_entries: int = MAX_TRACKED_IPS,
        clock: Clock = time.monotonic,
    ) -> None:
        self.rate = float(rate)
        self.burst = float(burst if burst is not None else max(1.0, rate * 2))
        self.max_entries = max_entries
        self._clock = clock
        self._data: "OrderedDict[str, list[float]]" = OrderedDict()  # ident -> [tokens, last]
        self._lock = Lock()

    def __len__(self) -> int:
        return len(self._data)

    def allow(self, identity: str) -> int:
        """0 if the request is allowed, otherwise Retry-After in whole seconds (>=1)."""
        now = self._clock()
        with self._lock:
            b = self._data.get(identity)
            if b is None:
                self._make_room(now)
                b = self._data[identity] = [self.burst, now]
            else:
                self._data.move_to_end(identity)
                b[0] = min(self.burst, b[0] + (now - b[1]) * self.rate)
                b[1] = now
            if b[0] >= 1.0:
                b[0] -= 1.0
                return 0
            return max(1, math.ceil((1.0 - b[0]) / self.rate))

    def _make_room(self, now: float) -> None:
        if len(self._data) < self.max_entries:
            return
        # A full bucket carries no information: forget those first (TTL-like).
        for ident in list(self._data):
            tokens, last = self._data[ident]
            if min(self.burst, tokens + (now - last) * self.rate) >= self.burst:
                del self._data[ident]
            if len(self._data) < self.max_entries:
                return
        while len(self._data) >= self.max_entries:
            self._data.popitem(last=False)


class SlidingLimiter:
    """Requests per 60 s per identity (used per API-key hash, after auth)."""

    def __init__(
        self,
        limit_per_minute: int,
        max_entries: int = 1_000,
        clock: Clock = time.monotonic,
    ) -> None:
        self.limit = limit_per_minute
        self.max_entries = max_entries
        self._clock = clock
        self._hits: "OrderedDict[str, deque[float]]" = OrderedDict()
        self._lock = Lock()

    def check(self, identity: str) -> int:
        """0 if allowed, otherwise Retry-After seconds."""
        now = self._clock()
        with self._lock:
            dq = self._hits.get(identity)
            if dq is None:
                while len(self._hits) >= self.max_entries:
                    self._hits.popitem(last=False)
                dq = self._hits[identity] = deque()
            else:
                self._hits.move_to_end(identity)
            while dq and now - dq[0] >= 60.0:
                dq.popleft()
            if len(dq) >= self.limit:
                return max(1, math.ceil(60.0 - (now - dq[0])))
            dq.append(now)
            return 0


# --------------------------------------------------------------------------
# Error bodies
# --------------------------------------------------------------------------

_CODE_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")

_STATUS_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    413: "payload_too_large",
    422: "validation_error",
    429: "rate_limited",
    500: "internal",
    503: "unavailable",
}

# Extra keys that may reach the client, with the scalar type each must have.
_ALLOWED_EXTRA: dict[str, tuple[type, ...]] = {
    "expected": (int, str),
    "retry_after": (int,),
}


def api_error(code: str, **extra: Any) -> dict[str, Any]:
    """Detail dict in the project's error shape."""
    return {"error": code, "request_id": new_request_id(), **extra}


def sanitize_http_error(status_code: int, detail: Any) -> dict[str, Any]:
    """Build {"error", "request_id"} (+ whitelisted extras) from any HTTPException detail.

    Strings and unknown keys from `detail` are dropped. `error` is kept only if
    it looks like a machine code; otherwise it falls back to a code derived from
    the status. This is what keeps `detail_msg=str(exc)` from reaching clients.
    """
    body: dict[str, Any] = {}
    code: str | None = None
    rid: str | None = None
    extras: dict[str, Any] = {}
    if isinstance(detail, dict):
        c = detail.get("error")
        if isinstance(c, str) and _CODE_RE.match(c):
            code = c
        r = detail.get("request_id")
        if isinstance(r, str) and 0 < len(r) <= 64 and re.fullmatch(r"[A-Za-z0-9_-]+", r):
            rid = r
        for key, types_ in _ALLOWED_EXTRA.items():
            v = detail.get(key)
            if v is None or isinstance(v, bool) or not isinstance(v, types_):
                continue
            if isinstance(v, str) and (len(v) > 32 or not re.fullmatch(r"[0-9A-Za-z_\-]+", v)):
                continue
            extras[key] = v
    body["error"] = code or _STATUS_CODES.get(status_code, f"http_{status_code}")
    body["request_id"] = rid or new_request_id()
    body.update(extras)
    return body


def sanitize_validation_errors(errors: Any, limit: int = 5) -> list[dict[str, Any]]:
    """Keep only where (loc) and what (type) failed. No input, ctx, url or msg.

    `msg` is dropped too: custom validators may interpolate the value into it.
    loc parts that come from the client (field names, dict keys) are cut to 64
    characters.
    """
    out: list[dict[str, Any]] = []
    try:
        items = list(errors)[:limit]
    except TypeError:
        return out
    for e in items:
        if not isinstance(e, dict):
            continue
        loc: list[Any] = []
        for part in list(e.get("loc") or ())[:8]:
            if isinstance(part, int) and not isinstance(part, bool):
                loc.append(part)
            else:
                loc.append(str(part)[:64])
        typ = e.get("type")
        out.append({"loc": loc, "type": str(typ)[:64] if typ is not None else "error"})
    return out


def safe_exc_summary(exc: BaseException, max_frames: int = 3) -> str:
    """'ValueError at file.py:12 in func <- ...' — class and location, NEVER the message.

    Messages of driver and library exceptions can contain DSN fragments, SQL
    parameters, API keys or SNILS codes, so they must not reach the log.
    """
    parts = [type(exc).__name__]
    try:
        frames = traceback.extract_tb(exc.__traceback__)[-max_frames:]
        where = [f"{f.filename.rsplit('/', 1)[-1]}:{f.lineno} in {f.name}" for f in reversed(frames)]
        if where:
            parts.append(" <- ".join(where))
    except Exception:  # pragma: no cover - logging must never raise
        pass
    return " at ".join(parts)


# --------------------------------------------------------------------------
# Request body limit (pure ASGI)
# --------------------------------------------------------------------------


class _TooLarge(Exception):
    pass


class BodyLimitMiddleware:
    """Reject bodies larger than `max_bytes` with 413.

    - Content-Length above the limit: answered at once, the app never runs.
    - No Content-Length (chunked): bytes of http.request messages are counted;
      when the limit is crossed the app's receive() raises and the client gets 413.
    FastAPI wraps errors raised while reading the body into its own 422, so the
    outcome is decided by a flag: once set, whatever the app sends before its
    response has started is discarded and replaced by the 413.
    """

    def __init__(self, app: Any, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = int(max_bytes)

    async def __call__(self, scope: dict, receive: Callable, send: Callable) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        for name, value in scope.get("headers") or ():
            if name == b"content-length":
                try:
                    declared = int(value.decode("ascii").strip())
                    if declared < 0:
                        raise ValueError
                except (ValueError, UnicodeDecodeError):
                    await self._respond(send, 400, "bad_content_length")
                    return
                if declared > self.max_bytes:
                    await self._respond(send, 413, "payload_too_large")
                    return
                break

        total = 0
        exceeded = False
        started = False

        async def limited_receive() -> dict:
            nonlocal total, exceeded
            if exceeded:
                raise _TooLarge
            message = await receive()
            if message.get("type") == "http.request":
                total += len(message.get("body", b""))
                if total > self.max_bytes:
                    exceeded = True
                    raise _TooLarge
            return message

        async def guarded_send(message: dict) -> None:
            nonlocal started
            if exceeded and not started:
                return  # drop the app's own (422/500) answer, ours follows
            if message.get("type") == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except _TooLarge:
            pass
        if exceeded and not started:
            await self._respond(send, 413, "payload_too_large")

    @staticmethod
    async def _respond(send: Callable, status_code: int, code: str) -> None:
        payload = json.dumps(api_error(code)).encode()
        await send(
            {
                "type": "http.response.start",
                "status": status_code,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(payload)).encode()),
                    (b"connection", b"close"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": payload})


# --------------------------------------------------------------------------
# Guard: everything the auth dependencies need, in one object
# --------------------------------------------------------------------------


class AuthGuard:
    """Order of checks for one request: pre-auth bucket -> lockout -> key -> per-key limit.

    `verify` returns None when the request may proceed, otherwise
    (status, code, retry_after). It never sleeps.
    """

    def __init__(
        self,
        pre_auth_rps: float,
        key_limit_per_minute: int,
        clock: Clock = time.monotonic,
    ) -> None:
        self.pre_auth = TokenBuckets(pre_auth_rps, clock=clock)
        self.failures = FailureTracker(clock=clock)
        self.per_key = SlidingLimiter(key_limit_per_minute, clock=clock)

    def pre_check(self, ip: str) -> tuple[int, str, int] | None:
        wait = self.pre_auth.allow(ip)
        if wait:
            return 429, "rate_limited", wait
        wait = self.failures.blocked_for(ip)
        if wait:
            return 429, "too_many_auth_failures", wait
        return None

    def key_failed(self, ip: str) -> None:
        self.failures.record(ip)

    def key_ok(self, ip: str, key_hash: str) -> tuple[int, str, int] | None:
        self.failures.reset(ip)
        wait = self.per_key.check(key_hash)
        if wait:
            return 429, "rate_limited", wait
        return None
