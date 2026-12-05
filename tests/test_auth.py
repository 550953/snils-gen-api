"""Block 9 (security): limiters, body limit, error bodies, log hygiene.

Everything except the last section is framework-free (no fastapi needed).
The TestClient tests at the end use pytest.importorskip("fastapi").
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from unittest.mock import MagicMock

import pytest

from app.db import Database
from app.jobs import JobKind, JobManager
from app.security import (
    AuthGuard,
    BodyLimitMiddleware,
    FailureTracker,
    SlidingLimiter,
    TokenBuckets,
    api_error,
    safe_exc_summary,
    sanitize_http_error,
    sanitize_validation_errors,
)


class FakeClock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


@pytest.fixture
def no_sleep():
    """Any time.sleep during the test is a failure (9.1: nothing may sleep)."""
    real = time.sleep

    def boom(s):
        raise AssertionError(f"time.sleep({s}) called")

    time.sleep = boom
    try:
        yield
    finally:
        time.sleep = real


# ---------------------------------------------------------------------------
# 9.1 failure tracker
# ---------------------------------------------------------------------------


def test_five_failures_block_with_retry_after():
    clk = FakeClock()
    ft = FailureTracker(clock=clk)
    for _ in range(4):
        ft.record("1.1.1.1")
        assert ft.blocked_for("1.1.1.1") == 0
    ft.record("1.1.1.1")
    wait = ft.blocked_for("1.1.1.1")
    assert 1 <= wait <= 600
    assert wait == 600
    clk.advance(100)
    assert ft.blocked_for("1.1.1.1") == 500
    assert ft.blocked_for("2.2.2.2") == 0


def test_block_ends_after_window_and_blocked_requests_do_not_extend_it():
    clk = FakeClock()
    ft = FailureTracker(clock=clk)
    for _ in range(5):
        ft.record("ip")
    clk.advance(599)
    assert ft.blocked_for("ip") == 1          # still blocked; checking does not record
    clk.advance(2)
    assert ft.blocked_for("ip") == 0
    assert len(ft) == 0                       # expired entry is dropped


def test_failures_outside_the_window_do_not_count():
    clk = FakeClock()
    ft = FailureTracker(clock=clk)
    for _ in range(4):
        ft.record("ip")
    clk.advance(601)
    ft.record("ip")
    assert ft.blocked_for("ip") == 0


def test_reset_clears_failures():
    ft = FailureTracker(clock=FakeClock())
    for _ in range(5):
        ft.record("ip")
    ft.reset("ip")
    assert ft.blocked_for("ip") == 0


def test_failure_table_is_bounded_and_evicts_expired_first():
    clk = FakeClock()
    ft = FailureTracker(max_entries=100, clock=clk)
    for i in range(50):
        ft.record(f"old{i}")
    clk.advance(601)                          # all "old" entries expired
    for i in range(100):
        ft.record(f"new{i}")
    assert len(ft) == 100
    assert ft.blocked_for("old0") == 0
    # nothing expired now: least recently touched goes
    for i in range(100, 150):
        ft.record(f"new{i}")
    assert len(ft) == 100
    assert "new0" not in ft._data and "new149" in ft._data


def test_default_table_cap_is_10000():
    ft = FailureTracker(clock=FakeClock())
    for i in range(10_500):
        ft.record(f"ip{i}")
    assert len(ft) == 10_000


# ---------------------------------------------------------------------------
# 9.2 pre-auth bucket / per-key limit
# ---------------------------------------------------------------------------


def test_token_bucket_burst_then_limited_then_refills():
    clk = FakeClock()
    tb = TokenBuckets(rate=5, burst=10, clock=clk)
    assert [tb.allow("ip") for _ in range(10)] == [0] * 10
    wait = tb.allow("ip")
    assert wait >= 1
    clk.advance(1.0)                          # +5 tokens
    assert [tb.allow("ip") for _ in range(5)] == [0] * 5
    assert tb.allow("ip") >= 1
    assert tb.allow("other") == 0             # buckets are per identity


def test_token_bucket_table_is_bounded():
    tb = TokenBuckets(rate=1, burst=2, max_entries=50, clock=FakeClock())
    for i in range(500):
        tb.allow(f"ip{i}")
    assert len(tb) == 50


def test_sliding_limiter_per_minute():
    clk = FakeClock()
    sl = SlidingLimiter(3, clock=clk)
    assert [sl.check("k") for _ in range(3)] == [0, 0, 0]
    assert sl.check("k") >= 1
    clk.advance(61)
    assert sl.check("k") == 0


def test_guard_100_bad_keys_are_cheap_and_blocked_after_five(no_sleep):
    clk = FakeClock()
    g = AuthGuard(pre_auth_rps=1000, key_limit_per_minute=120, clock=clk)
    verdicts = []
    t0 = time.perf_counter()
    for _ in range(100):
        v = g.pre_check("9.9.9.9")
        if v is None:                         # the dependency would now check the key: wrong
            g.key_failed("9.9.9.9")
            verdicts.append(401)
        else:
            verdicts.append(v[0])
    assert time.perf_counter() - t0 < 1.0     # no waiting anywhere
    assert verdicts[:5] == [401] * 5
    assert verdicts[5:] == [429] * 95
    v = g.pre_check("9.9.9.9")
    assert v is not None and v[1] == "too_many_auth_failures" and v[2] >= 1


def test_guard_pre_auth_bucket_runs_before_lockout_and_key_check():
    clk = FakeClock()
    g = AuthGuard(pre_auth_rps=1, key_limit_per_minute=120, clock=clk)   # burst 2
    assert g.pre_check("ip") is None
    assert g.pre_check("ip") is None
    v = g.pre_check("ip")
    assert v is not None and v[:2] == (429, "rate_limited")


def test_guard_success_resets_failures_and_applies_key_limit():
    clk = FakeClock()
    g = AuthGuard(pre_auth_rps=1000, key_limit_per_minute=10, clock=clk)
    for _ in range(4):
        g.key_failed("ip")
    assert g.key_ok("ip", "kh") is None
    assert g.failures.blocked_for("ip") == 0
    for _ in range(9):
        assert g.key_ok("ip", "kh") is None
    v = g.key_ok("ip", "kh")
    assert v is not None and v[:2] == (429, "rate_limited")


# ---------------------------------------------------------------------------
# 9.3 body limit middleware
# ---------------------------------------------------------------------------

LIMIT = 262_144


def _run(coro):
    return asyncio.run(coro)


async def _call(app, *, headers=None, chunks=(b"",), scope_type="http"):
    scope = {"type": scope_type, "method": "POST", "path": "/x", "headers": headers or []}
    msgs = [
        {"type": "http.request", "body": c, "more_body": i < len(chunks) - 1}
        for i, c in enumerate(chunks)
    ]
    sent: list[dict] = []

    async def receive():
        if msgs:
            return msgs.pop(0)
        return {"type": "http.disconnect"}

    async def send(m):
        sent.append(m)

    await app(scope, receive, send)
    return sent


def _status(sent):
    return next(m["status"] for m in sent if m["type"] == "http.response.start")


def _body(sent):
    return b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")


def _reader_app(calls: list):
    """Plain ASGI app: reads the whole body, answers 200."""

    async def app(scope, receive, send):
        calls.append(1)
        got = 0
        while True:
            m = await receive()
            got += len(m.get("body", b""))
            if not m.get("more_body"):
                break
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": str(got).encode()})

    return app


def _wrapping_app(calls: list):
    """Mimics FastAPI: any error while reading the body becomes its own 422."""

    async def app(scope, receive, send):
        calls.append(1)
        try:
            while True:
                m = await receive()
                if not m.get("more_body"):
                    break
        except Exception:
            await send({"type": "http.response.start", "status": 422, "headers": []})
            await send({"type": "http.response.body", "body": b'{"detail":"parse"}'})
            return
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    return app


def test_content_length_over_limit_is_413_and_app_not_called():
    calls: list = []
    mw = BodyLimitMiddleware(_reader_app(calls), LIMIT)
    sent = _run(_call(mw, headers=[(b"content-length", b"307200")], chunks=(b"x" * 10,)))
    assert _status(sent) == 413
    assert calls == []
    body = json.loads(_body(sent))
    assert body["error"] == "payload_too_large" and body["request_id"]


def test_body_300kb_with_matching_content_length_is_413():
    calls: list = []
    mw = BodyLimitMiddleware(_reader_app(calls), LIMIT)
    payload = b"a" * 300 * 1024
    sent = _run(_call(mw, headers=[(b"content-length", str(len(payload)).encode())], chunks=(payload,)))
    assert _status(sent) == 413


def test_chunked_body_without_content_length_is_413():
    calls: list = []
    mw = BodyLimitMiddleware(_reader_app(calls), LIMIT)
    chunks = tuple(b"a" * 65_536 for _ in range(5))       # 320 KB
    sent = _run(_call(mw, chunks=chunks))
    assert _status(sent) == 413
    assert [m["status"] for m in sent if m["type"] == "http.response.start"] == [413]


def test_lying_content_length_is_still_caught_by_stream_count():
    mw = BodyLimitMiddleware(_reader_app([]), LIMIT)
    chunks = tuple(b"a" * 65_536 for _ in range(5))
    sent = _run(_call(mw, headers=[(b"content-length", b"100")], chunks=chunks))
    assert _status(sent) == 413


def test_413_wins_over_app_that_wraps_read_errors_into_422():
    mw = BodyLimitMiddleware(_wrapping_app([]), LIMIT)
    chunks = tuple(b"a" * 65_536 for _ in range(5))
    sent = _run(_call(mw, chunks=chunks))
    assert [m["status"] for m in sent if m["type"] == "http.response.start"] == [413]
    assert b"parse" not in _body(sent)


def test_body_within_limit_passes_through():
    calls: list = []
    mw = BodyLimitMiddleware(_reader_app(calls), LIMIT)
    sent = _run(_call(mw, headers=[(b"content-length", b"1000")], chunks=(b"a" * 1000,)))
    assert _status(sent) == 200 and _body(sent) == b"1000" and calls == [1]


def test_body_exactly_at_limit_passes():
    mw = BodyLimitMiddleware(_reader_app([]), LIMIT)
    sent = _run(_call(mw, chunks=(b"a" * LIMIT,)))
    assert _status(sent) == 200


def test_bad_content_length_is_400():
    for bad in (b"abc", b"-5"):
        mw = BodyLimitMiddleware(_reader_app([]), LIMIT)
        sent = _run(_call(mw, headers=[(b"content-length", bad)]))
        assert _status(sent) == 400


def test_non_http_scope_passes_through():
    seen = []

    async def app(scope, receive, send):
        seen.append(scope["type"])

    _run(_call(BodyLimitMiddleware(app, 10), scope_type="lifespan"))
    assert seen == ["lifespan"]


# ---------------------------------------------------------------------------
# 9.4 error bodies
# ---------------------------------------------------------------------------


def test_http_error_drops_unknown_keys_and_messages():
    detail = {
        "error": "invalid_format",
        "request_id": "abc123",
        "detail_msg": "postgresql://u:SECRETPW@host/db failed for 123-456-789 01",
        "expected": 42,
        "retry_after": 7,
        "debug": {"x": 1},
    }
    out = sanitize_http_error(400, detail)
    assert out == {"error": "invalid_format", "request_id": "abc123", "expected": 42, "retry_after": 7}
    assert "SECRETPW" not in json.dumps(out)


def test_http_error_string_detail_is_replaced_by_status_code():
    out = sanitize_http_error(401, "invalid or missing API key")
    assert out["error"] == "unauthorized" and out["request_id"]
    assert set(out) == {"error", "request_id"}
    assert sanitize_http_error(404, "Not Found")["error"] == "not_found"
    assert sanitize_http_error(418, "teapot")["error"] == "http_418"


def test_error_code_that_looks_like_text_is_not_echoed():
    out = sanitize_http_error(400, {"error": "bad value 123-456-789 01 for SECRET"})
    assert out["error"] == "bad_request"
    out = sanitize_http_error(409, {"error": "x" * 200})
    assert out["error"] == "conflict"


def test_extras_must_be_scalars_of_the_right_type():
    out = sanitize_http_error(422, {"error": "bad_checksum", "expected": {"a": 1}, "retry_after": "9"})
    assert "expected" not in out and "retry_after" not in out
    out = sanitize_http_error(422, {"error": "bad_checksum", "expected": "x y z with spaces"})
    assert "expected" not in out
    out = sanitize_http_error(422, {"error": "bad_checksum", "expected": 7})
    assert out["expected"] == 7


def test_validation_errors_have_no_input_ctx_url_msg():
    errors = [
        {
            "type": "int_parsing",
            "loc": ("body", "count"),
            "msg": "Input should be a valid integer, got 123-456-789 01",
            "input": "123-456-789 01",
            "ctx": {"error": "secret"},
            "url": "https://errors.pydantic.dev/2/v/int_parsing",
        }
    ] * 9
    out = sanitize_validation_errors(errors)
    assert len(out) == 5
    assert out[0] == {"loc": ["body", "count"], "type": "int_parsing"}
    text = json.dumps(out)
    for leak in ("123-456-789", "secret", "pydantic", "input", "ctx"):
        assert leak not in text


def test_validation_loc_from_client_is_cut():
    errs = sanitize_validation_errors([{"type": "extra_forbidden", "loc": ("body", "k" * 500, 3)}])
    assert errs[0]["loc"] == ["body", "k" * 64, 3]


def test_api_error_shape():
    e = api_error("x_y", retry_after=3)
    assert e["error"] == "x_y" and e["retry_after"] == 3 and e["request_id"]


# ---------------------------------------------------------------------------
# 9.5 logs carry no codes, keys or DSN fragments
# ---------------------------------------------------------------------------

CODE = "123-456-789 01"
KEY = "SECRETKEY-abcdef0123456789"
DSN = "postgresql://snils_app.projref:PASSWORD123@aws-0-eu.pooler.supabase.com:5432/postgres"
LEAKS = [CODE, "12345678901", "123-456-789", KEY, "PASSWORD123", "projref", "pooler.supabase.com", "postgresql://"]


@pytest.fixture
def log_lines():
    lines: list[str] = []
    fmt = logging.Formatter("%(levelname)s %(name)s %(message)s")

    class H(logging.Handler):
        def emit(self, record):
            lines.append(fmt.format(record))        # includes exc_text / traceback

    h = H(level=logging.DEBUG)
    root = logging.getLogger()
    old = root.level
    root.addHandler(h)
    root.setLevel(logging.DEBUG)
    try:
        yield lines
    finally:
        root.removeHandler(h)
        root.setLevel(old)


def _assert_clean(lines):
    text = "\n".join(lines)
    for leak in LEAKS:
        assert leak not in text, f"leaked {leak!r}"


def _nasty(exc_type=ValueError):
    return exc_type(f"bad code {CODE} key {KEY} dsn {DSN}")


def test_safe_exc_summary_has_class_and_place_but_no_message():
    def inner():
        raise _nasty()

    try:
        inner()
    except ValueError as exc:
        s = safe_exc_summary(exc)
    assert s.startswith("ValueError") and "inner" in s and "test_auth.py" in s
    for leak in LEAKS:
        assert leak not in s


def test_db_connection_error_logs_class_only(log_lines):
    import psycopg
    from tests.test_db import _db

    d, _ = _db(default=psycopg.OperationalError(f"connection to {DSN} failed: {KEY}"))
    with pytest.raises(Exception):
        d._execute("select 1", fetch="val")
    assert any("db connection error" in l for l in log_lines)
    _assert_clean(log_lines)


def test_job_crash_logs_no_exception_text(log_lines):
    db = MagicMock(spec=Database)
    db.create_job.return_value = {"result": "created", "job_id": None}
    alloc = MagicMock()
    alloc.issue_many.side_effect = _nasty()
    alloc.issue_one.side_effect = _nasty()
    m = JobManager(db, alloc, max_concurrent=1, max_run_sec=5, recent_codes_limit=50)
    m.start()
    try:
        job, _ = m.create(JobKind.BATCH, {"count": 5})
        deadline = time.time() + 5
        while job.status.value in ("queued", "running") and time.time() < deadline:
            time.sleep(0.02)
    finally:
        m.stop()
    assert job.error == "internal error: ValueError"
    assert any("crashed" in l for l in log_lines)
    _assert_clean(log_lines)


def test_auth_failure_log_does_not_contain_the_key(log_lines):
    pytest.importorskip("fastapi")
    from fastapi import HTTPException
    import app.auth as A

    A.reset_guard()
    req = MagicMock()
    req.client.host = "5.5.5.5"
    settings = MagicMock()
    settings.pre_auth_rps = 1000
    settings.rate_limit_per_minute = 1000
    settings.client_keys.return_value = ["the-real-key"]
    A.get_guard(settings)
    with pytest.raises(HTTPException) as ei:
        A.require_client(req, KEY, settings)
    assert ei.value.status_code == 401
    _assert_clean(log_lines)
    A.reset_guard()


# ---------------------------------------------------------------------------
# End-to-end through FastAPI (skipped without fastapi)
# ---------------------------------------------------------------------------


@pytest.fixture
def client():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    import app.auth as A
    from app.config import Settings
    from app.main import create_app

    A.reset_guard()
    settings = Settings(
        api_key_client="client-key-0123456789abcdef0123456789abcdef",
        api_key_admin="admin-key-0123456789abcdef0123456789abcdef",
        database_url=DSN,
        seed_secret="s" * 32,
        pre_auth_rps=1000,
    )
    app = create_app(settings)
    # no lifespan: raw routes only; /v1/status etc. need state, auth tests do not
    c = TestClient(app, raise_server_exceptions=False)
    yield c
    A.reset_guard()


def test_e2e_wrong_key_401_then_429_after_five(client, no_sleep):
    codes = []
    for _ in range(8):
        r = client.get("/v1/status", headers={"X-API-Key": KEY})
        codes.append(r.status_code)
    assert codes[:5] == [401] * 5
    assert codes[5:] == [429] * 3
    assert int(r.headers["Retry-After"]) >= 1
    body = r.json()
    assert set(body) <= {"error", "request_id", "retry_after"}
    assert KEY not in r.text


def test_e2e_401_body_shape(client):
    r = client.post("/v1/check", json={"code": CODE})
    assert r.status_code == 401
    assert set(r.json()) == {"error", "request_id"}
    assert r.headers["WWW-Authenticate"] == "ApiKey"


def test_e2e_oversized_body_413(client):
    r = client.post("/v1/check", content=b"a" * 300 * 1024, headers={"X-API-Key": "client-key-0123456789abcdef0123456789abcdef"})
    assert r.status_code == 413
    assert r.json()["error"] == "payload_too_large"


def test_e2e_chunked_oversized_body_413(client):
    def gen():
        for _ in range(5):
            yield b"a" * 65_536

    r = client.post("/v1/check", content=gen(), headers={"X-API-Key": "client-key-0123456789abcdef0123456789abcdef"})
    assert r.status_code == 413


def test_e2e_422_contains_no_input(client):
    r = client.post("/v1/jobs", json={"count": CODE, "kind": KEY}, headers={"X-API-Key": "client-key-0123456789abcdef0123456789abcdef"})
    assert r.status_code in (422, 400)
    assert CODE not in r.text and KEY not in r.text
    if r.status_code == 422:
        for d in r.json().get("detail", []):
            assert set(d) <= {"loc", "type"}


def test_e2e_unknown_route_is_sanitized(client):
    r = client.get("/nope")
    assert r.status_code == 404
    assert r.json()["error"] == "not_found"
    assert "detail" not in r.json()


# ---- Block C: client address behind a proxy that appends to X-Forwarded-For ----

from app.auth import parse_forwarded_for, pick_client_ip


def test_forwarded_for_is_one_list_across_headers():
    assert parse_forwarded_for(["1.1.1.1, 2.2.2.2", "3.3.3.3"]) == ["1.1.1.1", "2.2.2.2", "3.3.3.3"]
    assert parse_forwarded_for([" , "]) == [] and parse_forwarded_for([]) == []


def test_client_ip_is_taken_from_the_right_not_the_spoofable_left():
    xff = parse_forwarded_for(["6.6.6.6, 9.9.9.9"])       # 6.6.6.6 = what the client forged
    assert pick_client_ip(xff, 1, "peer") == "9.9.9.9"
    assert pick_client_ip(xff, 2, "peer") == "6.6.6.6"
    assert pick_client_ip(["8.8.8.8"], 0, "peer") == "peer"   # off: caller keeps uvicorn's choice
    assert pick_client_ip([], 1, "peer") == "peer"            # header missing
    assert pick_client_ip(["8.8.8.8"], 2, "peer") == "peer"   # shorter than n: never index out of range
    assert len(pick_client_ip(["x" * 500], 1, "p")) == 64     # bounded, it becomes a dict key


def test_client_ip_function_honours_the_setting():
    from types import SimpleNamespace
    from app.auth import client_ip

    class Hdr:
        def __init__(self, v): self.v = v
        def getlist(self, k): return self.v

    def req(n, headers):
        return SimpleNamespace(client=SimpleNamespace(host="10.0.0.9"), headers=Hdr(headers),
                               app=SimpleNamespace(state=SimpleNamespace(
                                   settings=SimpleNamespace(client_ip_from_right=n))))
    assert client_ip(req(0, ["6.6.6.6, 9.9.9.9"])) == "10.0.0.9"
    assert client_ip(req(1, ["6.6.6.6, 9.9.9.9"])) == "9.9.9.9"
    bare = SimpleNamespace(client=None, headers=Hdr([]), app=SimpleNamespace(state=SimpleNamespace()))
    assert client_ip(bare) == "unknown"


def test_auth_dependency_uses_settings_of_the_running_app():
    import app.auth as A
    from types import SimpleNamespace
    marker = object()
    req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=marker)))
    assert A._app_settings(req) is marker
