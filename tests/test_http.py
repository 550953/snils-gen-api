"""Block 8/9 acceptance over real HTTP (FastAPI TestClient).

Skipped when fastapi is not installed. It was written WITHOUT being able to run it
(the sandbox had no fastapi), so the first `pytest -q` with the real packages may need
small adjustments; every failure here is either a test slip or a real defect in the
HTTP layer, and the message tells which.

The app is used without its lifespan: app.state is filled with fakes by hand.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.utils import format_snils, snils_checksum

CK = "client-key-0123456789abcdef0123456789abcdef"
AK = "admin-key-0123456789abcdef0123456789abcdef"
OFFSET, SIZE = 500, 1000
BODY = 123456789
GOOD = format_snils(BODY)
BAD = f"{BODY:09d}{(snils_checksum(BODY) + 1) % 100:02d}"
H = {"X-API-Key": CK}
HA = {"X-API-Key": AK}


@pytest.fixture
def http(tmp_path):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    import app.auth as A
    from app.allocator import Allocator
    from app.config import Settings
    from app.db import Database, DbState
    from app.governor import Governor
    from app.jobs import JobManager
    from app.main import create_app
    from app.permutation import Permutation
    from app.statuses import StatusCache
    from app.store import LocalStore
    from app.syncer import Syncer

    A.reset_guard()
    settings = Settings(
        api_key_client=CK, api_key_admin=AK,
        database_url="postgresql://u:p@localhost:5432/db", seed_secret="s" * 32,
        pre_auth_rps=1000, rate_limit_per_minute=1000,
    )
    app = create_app(settings)

    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE
    db.code_current.return_value = None
    db.code_history.return_value = []
    db.index_state.return_value = "never"
    db.list_status_dict.return_value = []
    db.list_marks.return_value = []
    db.mark_stats.return_value = {"total": 0}
    db.add_mark.return_value = {"result": "created"}
    db.get_job.return_value = None
    alloc = MagicMock(spec=Allocator)
    alloc.status.return_value = {"db_state": "online", "verified": True}
    gov = MagicMock(spec=Governor)
    gov.status.return_value = {"level": "ok"}
    syncer = MagicMock(spec=Syncer)
    syncer.last_flush_at, syncer.last_flush_ok, syncer.last_flush_error = "t", True, None
    syncer.next_index, syncer.next_index_at = 42, "t2"
    syncer.last_audit = None
    syncer.force_flush.return_value = {"flushed": 0}
    syncer.refresh_exclusions.return_value = 0
    job = SimpleNamespace(job_id=uuid.uuid4(), status=SimpleNamespace(value="queued"))
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.create.return_value = (job, "created")
    jobs.get.return_value = None
    jobs.stop_job.return_value = False
    store = LocalStore(tmp_path / "h.db")
    statuses = StatusCache()

    st = app.state
    st.db, st.store, st.statuses, st.allocator, st.governor = db, store, statuses, alloc, gov
    st.syncer, st.jobs, st.shutting_down, st.verified = syncer, jobs, False, True
    st.permutation = Permutation(b"s", domain_size=SIZE, domain_offset=OFFSET, rounds=4)

    c = TestClient(app, raise_server_exceptions=False)
    c.db, c.jobs, c.store, c.job = db, jobs, store, job      # handles for the tests
    yield c
    store.close()
    A.reset_guard()


# ---- the 15 paths answer as planned ------------------------------------------

def test_all_fifteen_paths_answer(http):
    jid = str(uuid.uuid4())
    http.jobs.get.return_value = None
    http.db.get_job.return_value = None
    calls = [
        ("GET", "/healthz", None, None, 200),
        ("POST", "/v1/jobs", {"kind": "batch", "count": 5}, H, 202),
        ("GET", f"/v1/jobs/{jid}", None, H, 404),
        ("POST", f"/v1/jobs/{jid}/stop", None, H, 404),
        ("GET", "/v1/status", None, H, 200),
        ("POST", "/v1/check", {"code": GOOD}, H, 200),
        ("GET", "/v1/statuses", None, H, 200),
        ("POST", "/v1/marks", {"code": GOOD, "status": "accepted"}, H, 200),
        ("POST", "/v1/marks/batch", {"items": [{"code": GOOD, "status": "accepted"}]}, H, 200),
        ("POST", "/v1/marks/lookup", {"code": GOOD}, H, 200),
        ("GET", "/v1/marks", None, H, 200),
        ("GET", "/v1/stats/marks", None, H, 200),
        ("POST", "/v1/admin/flush", None, HA, 200),
        ("POST", "/v1/admin/statuses",
         {"status": "my_status", "description": "d"}, HA, 200),
        ("GET", "/v1/admin/openapi.json", None, HA, 200),
    ]
    for method, path, body, headers, want in calls:
        r = http.request(method, path, json=body, headers=headers)
        assert r.status_code == want, (method, path, r.status_code, r.text)


def test_client_key_does_not_open_admin_and_health_is_open(http):
    assert http.post("/v1/admin/flush", headers=H).status_code in (401, 403)
    assert http.get("/healthz").status_code == 200


# ---- 8.1: a wrong checksum is 422 on every code endpoint ----------------------

@pytest.mark.parametrize("path,body", [
    ("/v1/check", {"code": BAD}),
    ("/v1/marks/lookup", {"code": BAD}),
    ("/v1/marks", {"code": BAD, "status": "accepted"}),
    ("/v1/marks/batch", {"items": [{"code": BAD, "status": "accepted"}]}),
])
def test_bad_checksum_422_on_four_endpoints(http, path, body):
    r = http.post(path, json=body, headers=H)
    assert r.status_code == 422, r.text
    assert BAD not in r.text


def test_bad_format_is_400(http):
    r = http.post("/v1/check", json={"code": "12-3"}, headers=H)
    assert r.status_code == 400 and r.json()["error"] == "invalid_format"


# ---- 8.5 / 8.7 ----------------------------------------------------------------

def test_long_or_bad_idempotency_key_is_422_and_nothing_is_created(http):
    for key in ("k" * 129, "bad key!", ""):
        r = http.post("/v1/jobs", json={"kind": "batch", "count": 5},
                      headers={**H, "Idempotency-Key": key})
        assert r.status_code == 422, (key, r.status_code)
    http.jobs.create.assert_not_called()


def test_since_garbage_is_422_and_db_is_not_touched(http):
    r = http.get("/v1/marks", params={"since": "garbage"}, headers=H)
    assert r.status_code == 422 and r.json()["error"] == "bad_since"
    r = http.get("/v1/marks", params={"status": "Bad Status!"}, headers=H)
    assert r.status_code == 422
    http.db.list_marks.assert_not_called()


def test_status_has_flush_next_index_and_no_db_call(http):
    r = http.get("/v1/status", headers=H)
    j = r.json()
    assert r.status_code == 200
    assert j["last_flush"]["ok"] is True and j["next_index"] == 42 and j["verified"] is True
    assert "path" not in j["store"]
    assert http.db.method_calls == []


# ---- pydantic validation of the body -------------------------------------------

@pytest.mark.parametrize("body", [
    {"kind": "batch", "count": 0},
    {"kind": "batch", "count": 1_000_001},
    {"kind": "nope", "count": 5},
    {"kind": "batch", "count": 5, "extra": 1},          # extra=forbid
    {"kind": "run", "duration_sec": 5, "rate": "fast"},
])
def test_bad_job_bodies_are_422_without_echoing_input(http, body):
    r = http.post("/v1/jobs", json=body, headers=H)
    assert r.status_code == 422
    for d in r.json()["detail"]:
        assert set(d) <= {"loc", "type"}
    assert "nope" not in r.text and "fast" not in r.text


def test_bad_job_id_in_path_is_422(http):
    assert http.get("/v1/jobs/not-a-uuid", headers=H).status_code == 422


def test_empty_batch_and_too_many_items_are_422(http):
    assert http.post("/v1/marks/batch", json={"items": []}, headers=H).status_code == 422
    items = [{"code": GOOD, "status": "accepted"}] * 1001
    assert http.post("/v1/marks/batch", json={"items": items}, headers=H).status_code == 422


# ---- states and degraded modes ---------------------------------------------------

def test_queue_full_is_429_and_shutdown_is_503(http):
    from app.jobs import QueueFull
    http.jobs.create.side_effect = QueueFull()
    assert http.post("/v1/jobs", json={"kind": "batch", "count": 5}, headers=H).status_code == 429
    http.jobs.create.side_effect = None
    http.app.state.shutting_down = True
    assert http.post("/v1/jobs", json={"kind": "batch", "count": 5}, headers=H).status_code == 503


def test_db_offline_queues_mark_and_lookup_is_503(http):
    from app.db import DbState
    http.db.state = DbState.OFFLINE
    r = http.post("/v1/marks", json={"code": GOOD, "status": "accepted"}, headers=H)
    assert r.status_code == 200 and r.json()["result"] == "queued"
    assert http.post("/v1/marks/lookup", json={"code": GOOD}, headers=H).status_code == 503
    inside = format_snils(OFFSET + 5)                       # GOOD is outside this test domain -> "outside_domain"
    r = http.post("/v1/check", json={"code": inside}, headers=H)
    assert r.status_code == 200
    assert r.json()["issued_state"] is None and r.json()["db_available"] is False


def test_database_error_text_never_reaches_the_answer(http):
    http.db.add_mark.side_effect = RuntimeError("postgresql://u:PW123@host/db secret")
    r = http.post("/v1/marks", json={"code": GOOD, "status": "accepted"}, headers=H)
    assert r.status_code == 500 and r.json()["error"] == "internal"
    assert "PW123" not in r.text and "postgresql" not in r.text


def test_outside_domain_code_needs_no_database_round_trip(http):
    far = format_snils(OFFSET + SIZE + 50)
    r = http.post("/v1/check", json={"code": far}, headers=H)
    assert r.status_code == 200 and r.json()["issued_state"] == "outside_domain"
    http.db.index_state.assert_not_called()


# ---- 9.x: body limits on a real ASGI stack ----------------------------------------

def test_body_300kb_is_413(http):
    r = http.post("/v1/check", content=b"a" * 300 * 1024, headers=H)
    assert r.status_code == 413 and r.json()["error"] == "payload_too_large"


def test_chunked_body_over_limit_is_413(http):
    def gen():
        for _ in range(5):
            yield b"a" * 65_536
    r = http.post("/v1/check", content=gen(), headers=H)
    assert r.status_code == 413


def test_status_reports_client_ip_and_from_right_ignores_a_forged_left_entry(http):
    http.app.state.settings.client_ip_from_right = 1
    r = http.get("/v1/status", headers={**H, "X-Forwarded-For": "6.6.6.6, 9.9.9.9"})
    assert r.status_code == 200 and r.json()["client_ip"] == "9.9.9.9"
    http.app.state.settings.client_ip_from_right = 0
