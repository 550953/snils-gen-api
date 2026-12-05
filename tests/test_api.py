"""Block 8: API contracts, called at handler level.

app.api is imported through tests/fastapi_stub.py when fastapi is missing; the
handlers are plain functions, so every endpoint is called with a fake Request.
No TestClient and no FastAPI/pydantic validation of the HTTP body is involved
here (that part is for a run with the real packages).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator
from app.db import Database, DbState, DbUnavailable
from app.governor import Governor
from app.jobs import JobKind, JobManager, JobStatus, QueueFull
from app.permutation import Permutation
from app.statuses import StatusCache
from app.store import LocalStore
from app.syncer import Syncer
from app.utils import format_snils, snils_checksum
from tests.fastapi_stub import load_api
from tests.resp import payload

api = load_api()

OFFSET, SIZE = 500, 1000
SECRET = "boom postgresql://u:PW123@host/db code 123456789"


def _body_of(idx: int, perm: Permutation) -> int:
    return OFFSET + perm.permute(idx)


@pytest.fixture
def env(tmp_path: Path):
    perm = Permutation(b"s", domain_size=SIZE, domain_offset=OFFSET, rounds=4)
    store = LocalStore(tmp_path / "a.db")
    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE
    db.code_current.return_value = None
    db.code_history.return_value = []
    db.index_state.return_value = "never"
    alloc = MagicMock(spec=Allocator)
    alloc.status.return_value = {"db_state": "online", "verified": True}
    gov = MagicMock(spec=Governor)
    gov.status.return_value = {"level": "ok"}
    syncer = MagicMock(spec=Syncer)
    syncer.last_flush_at, syncer.last_flush_ok, syncer.last_flush_error = "t", True, None
    syncer.next_index, syncer.next_index_at = 42, "t2"
    syncer.last_audit = {"ok": True}
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    state = SimpleNamespace(
        db=db, store=store, statuses=StatusCache(), permutation=perm, allocator=alloc,
        governor=gov, syncer=syncer, jobs=jobs, shutting_down=False, verified=True,
    )
    req = SimpleNamespace(app=SimpleNamespace(state=state))
    yield req, db, store, jobs, syncer
    store.close()


def _err(info):
    return info.value.status_code, info.value.detail["error"]


def _good(body: int) -> str:
    return format_snils(body)


def _bad(body: int) -> str:
    return f"{body:09d}{(snils_checksum(body) + 1) % 100:02d}"


# ---- 8.1: one parser everywhere ---------------------------------------------


@pytest.mark.parametrize("call", ["check", "lookup", "mark", "batch"])
def test_bad_checksum_is_422_and_bad_format_is_400_on_all_code_endpoints(env, call):
    req, *_ = env

    def run(code):
        if call == "check":
            return api.check_code(api.CheckBody(code=code), req)
        if call == "lookup":
            return api.marks_lookup(api.CheckBody(code=code), req)
        if call == "mark":
            return api.add_mark(api.MarkBody(code=code, status="accepted"), req)
        return api.add_marks_batch(api.MarksBatchBody(items=[api.MarkBody(code=code, status="accepted")]), req)

    if call == "batch":
        r = run(_bad(123456789))
        assert getattr(r, "status_code", None) == 422
        assert payload(r)["rejected"] == [{"index": 0, "error": "bad_checksum"}]
        r = run("12-3")
        assert payload(r)["rejected"] == [{"index": 0, "error": "invalid_format"}]
        return
    with pytest.raises(Exception) as e:
        run(_bad(123456789))
    assert _err(e) == (422, "bad_checksum")
    assert e.value.detail["expected"] == snils_checksum(123456789)
    with pytest.raises(Exception) as e:
        run("12-3")
    assert _err(e) == (400, "invalid_format")


# ---- 8.2: /v1/status --------------------------------------------------------


def test_status_has_flush_next_index_outbox_verified_and_no_database_call(env):
    req, db, store, jobs, syncer = env
    store.outbox_enqueue(123, "accepted")
    st = api.status_endpoint(req)
    assert st["last_flush"] == {"at": "t", "ok": True, "error": None}
    assert (st["next_index"], st["next_index_at"]) == (42, "t2")
    assert st["outbox"] == {"count": 1, "dead_total": 0}
    assert st["verified"] is True and st["db_state"] == "online"
    assert st["allocator"] and st["governor"] and st["store"] and "last_audit" in st
    assert "path" not in st["store"]
    assert db.method_calls == []                         # not a single call to the database


# ---- 8.3: issued_state / checksum / db_available ---------------------------


def test_check_reports_issued_state_and_checksum_valid(env):
    req, db, *_ = env
    perm = req.app.state.permutation
    body = _body_of(7, perm)
    db.index_state.return_value = "issued"
    db.code_current.return_value = {"status": "accepted"}
    r = api.check_code(api.CheckBody(code=_good(body)), req)
    db.index_state.assert_called_once_with(7)             # perm.invert(body - offset)
    assert r["issued_state"] == "issued" and r["checksum"] == "valid"
    assert r["db_available"] is True and r["current_status"] == {"status": "accepted"}
    assert "checksum_ok" not in r


def test_check_without_checksum_says_absent(env):
    req, *_ = env
    r = api.check_code(api.CheckBody(code=f"{_body_of(3, req.app.state.permutation):09d}"), req)
    assert r["checksum"] == "absent"


def test_check_outside_domain_does_not_ask_the_database(env):
    req, db, *_ = env
    r = api.check_code(api.CheckBody(code=_good(OFFSET - 1)), req)
    assert r["issued_state"] == "outside_domain"
    db.index_state.assert_not_called()                   # nothing to look up by index
    db.code_current.assert_called_once_with(OFFSET - 1)  # but an external code may carry a mark


def test_check_with_unavailable_database_is_200_with_nulls(env):
    req, db, *_ = env
    db.state = DbState.DEGRADED
    r = api.check_code(api.CheckBody(code=_good(_body_of(5, req.app.state.permutation))), req)
    assert r["issued_state"] is None and r["db_available"] is False and r["current_status"] is None
    # database drops during the call
    db.state = DbState.ONLINE
    db.index_state.side_effect = DbUnavailable("down")
    r = api.check_code(api.CheckBody(code=_good(_body_of(5, req.app.state.permutation))), req)
    assert r["issued_state"] is None and r["db_available"] is False


def test_lookup_returns_history_issued_state_and_is_503_when_offline(env):
    req, db, *_ = env
    perm = req.app.state.permutation
    body = _body_of(9, perm)
    db.index_state.return_value = "leased"
    db.code_history.return_value = [{"mark_id": 1}]
    r = api.marks_lookup(api.CheckBody(code=_good(body)), req)
    assert r["issued_state"] == "leased" and r["history"] == [{"mark_id": 1}] and r["checksum"] == "valid"
    db.state = DbState.OFFLINE
    with pytest.raises(Exception) as e:
        api.marks_lookup(api.CheckBody(code=_good(body)), req)
    assert _err(e) == (503, "db_unavailable")


# ---- 8.4: GET /v1/jobs/{id} -------------------------------------------------


def test_job_from_postgres_and_503_when_postgres_is_down(env):
    req, db, store, jobs, _ = env
    jid = uuid.uuid4()
    jobs.get.return_value = None
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    db.get_job.return_value = {
        "job_id": jid, "kind": "batch", "status": "done", "requested": 5, "generated": 5,
        "params": {"count": 5}, "error": None, "created_at": now, "finished_at": now,
    }
    r = api.get_job(jid, req, offset=0, limit=100)
    assert r["source"] == "postgres" and r["status"] == "done"
    assert r["started_at"] is None and r["elapsed_sec"] is None and r["speed_per_sec"] is None
    db.get_job.side_effect = DbUnavailable("down")
    with pytest.raises(Exception) as e:
        api.get_job(jid, req, offset=0, limit=100)
    assert _err(e) == (503, "db_unavailable")
    db.get_job.side_effect = None
    db.get_job.return_value = None
    with pytest.raises(Exception) as e:
        api.get_job(jid, req, offset=0, limit=100)
    assert _err(e) == (404, "job_not_found")


def test_job_timing_fields_with_an_injected_clock():
    now = [100.0]
    db = MagicMock(spec=Database)
    db.create_job.return_value = {"result": "created", "job_id": None}
    m = JobManager(db, MagicMock(spec=Allocator), clock=lambda: now[0])
    job, _ = m.create(JobKind.BATCH, {"count": 10})
    d = m.public_dict(job)
    assert (d["started_at"], d["elapsed_sec"], d["speed_per_sec"]) == (None, None, None)
    picked = m._pick_next()
    assert picked is job and job.status is JobStatus.RUNNING and job.started_at == 100.0
    job.generated = 50
    now[0] = 110.0
    d = m.public_dict(job)
    assert d["started_at"] == 100.0 and d["elapsed_sec"] == 10.0 and d["speed_per_sec"] == 5.0
    job.finished_at = 105.0                               # finished: elapsed stops there
    d = m.public_dict(job)
    assert d["elapsed_sec"] == 5.0 and d["speed_per_sec"] == 10.0


# ---- 8.5 / 8.8: POST /v1/jobs ----------------------------------------------


@pytest.mark.parametrize("key", ["", "a b", "x" * 129, "ключ", "a/b", "a\nb"])
def test_bad_idempotency_key_is_422_before_anything_is_created(env, key):
    req, _, _, jobs, _ = env
    with pytest.raises(Exception) as e:
        api.create_job(api.CreateJobBody(kind="batch", count=1), req, idempotency_key=key)
    assert _err(e) == (422, "bad_idempotency_key")
    jobs.create.assert_not_called()


def test_good_idempotency_key_and_result(env):
    req, _, _, jobs, _ = env
    job = SimpleNamespace(job_id=uuid.uuid4(), status=JobStatus.QUEUED)
    jobs.create.return_value = (job, "created")
    r = api.create_job(api.CreateJobBody(kind="batch", count=3), req, idempotency_key="A_b.c:d-" + "1" * 120)
    assert r["result"] == "created" and r["status"] == "queued"


def test_create_job_error_mapping_uses_fixed_codes(env):
    req, _, _, jobs, _ = env
    body = api.CreateJobBody(kind="batch", count=3)

    def code(exc):
        jobs.create.side_effect = exc
        with pytest.raises(Exception) as e:
            api.create_job(body, req, idempotency_key=None)
        return _err(e)

    assert code(QueueFull("queue is full")) == (429, "queue_full")
    assert code(DbUnavailable("x")) == (503, "db_unavailable")
    assert code(ValueError("idempotency_conflict")) == (409, "idempotency_conflict")
    assert code(ValueError("invalid_count")) == (400, "invalid_count")
    assert code(ValueError(SECRET)) == (400, "invalid_request")          # unknown text never leaks


def test_shutting_down_is_503(env):
    req, _, _, jobs, _ = env
    req.app.state.shutting_down = True
    with pytest.raises(Exception) as e:
        api.create_job(api.CreateJobBody(kind="batch", count=3), req, idempotency_key=None)
    assert _err(e) == (503, "shutting_down")
    jobs.create.assert_not_called()


def test_job_manager_raises_fixed_codes():
    m = JobManager(MagicMock(spec=Database), MagicMock(spec=Allocator), max_run_sec=10)
    for kind, params, code in [
        (JobKind.BATCH, {"count": 0}, "invalid_count"),
        (JobKind.RUN, {"duration_sec": 99, "rate": "max"}, "invalid_duration"),
        (JobKind.RUN, {"duration_sec": 5, "rate": "fast"}, "invalid_rate"),
    ]:
        with pytest.raises(ValueError) as e:
            m.create(kind, params)
        assert str(e.value) == code


# ---- 8.7: GET /v1/marks -----------------------------------------------------


@pytest.mark.parametrize("since", ["garbage", "2026-13-45", "yesterday", "12"])
def test_bad_since_is_422_and_the_database_is_not_touched(env, since):
    req, db, *_ = env
    with pytest.raises(Exception) as e:
        api.list_marks(req, status_filter=None, since=since, limit=10)
    assert _err(e) == (422, "bad_since")
    assert db.method_calls == []


@pytest.mark.parametrize("st", ["A", "1abc", "a", "x" * 33, "a b", "a;drop"])
def test_bad_status_filter_is_422(env, st):
    req, db, *_ = env
    with pytest.raises(Exception) as e:
        api.list_marks(req, status_filter=st, since=None, limit=10)
    assert _err(e) == (422, "bad_status")
    assert db.method_calls == []


def test_list_marks_passes_a_datetime_not_a_string(env):
    req, db, *_ = env
    db.list_marks.return_value = [{"snils_body": 1}]
    r = api.list_marks(req, status_filter="accepted", since="2026-01-02T03:04:05", limit=7)
    status_, since_dt, limit = db.list_marks.call_args.args
    assert status_ == "accepted" and limit == 7
    assert isinstance(since_dt, datetime) and since_dt.tzinfo is not None
    assert r == {"marks": [{"snils_body": 1}]}
    api.list_marks(req, status_filter=None, since="2026-01-02T03:04:05Z", limit=7)


# ---- 8.6: no exception text anywhere ---------------------------------------


def test_database_errors_become_503_or_500_without_text(env, caplog_handler):
    req, db, *_ = env
    cases = [
        (lambda: api.list_statuses(req), "list_status_dict"),
        (lambda: api.marks_stats(req), "mark_stats"),
        (lambda: api.list_marks(req, status_filter=None, since=None, limit=5), "list_marks"),
    ]
    for call, name in cases:
        getattr(db, name).side_effect = DbUnavailable(SECRET)
        with pytest.raises(Exception) as e:
            call()
        assert _err(e) == (503, "db_unavailable")
        getattr(db, name).side_effect = RuntimeError(SECRET)
        with pytest.raises(Exception) as e:
            call()
        assert _err(e) == (500, "internal")
        assert "PW123" not in json.dumps(e.value.detail)
    assert "PW123" not in caplog_handler.text and "RuntimeError" in caplog_handler.text


def test_admin_status_errors(env):
    req, db, _, _, syncer = env
    body = api.StatusUpsertBody(status="mystery", description="d")
    db.upsert_status.side_effect = DbUnavailable(SECRET)
    with pytest.raises(Exception) as e:
        api.admin_upsert_status(body, req)
    assert _err(e) == (503, "db_unavailable")
    exc = RuntimeError(SECRET)
    exc.sqlstate = "23505"
    db.upsert_status.side_effect = exc
    with pytest.raises(Exception) as e:
        api.admin_upsert_status(body, req)
    assert _err(e) == (400, "status_rejected") and "PW123" not in json.dumps(e.value.detail)
    db.upsert_status.side_effect = RuntimeError(SECRET)
    with pytest.raises(Exception) as e:
        api.admin_upsert_status(body, req)
    assert _err(e) == (500, "internal")
    syncer.refresh_statuses.assert_not_called()
    db.upsert_status.side_effect = None
    assert api.admin_upsert_status(body, req) == {"ok": True, "status": "mystery"}
    syncer.refresh_statuses.assert_called_once()


def test_api_source_has_no_private_database_access_and_no_detail_msg():
    src = Path(api.__file__).read_text()
    assert "_execute" not in src and "detail_msg" not in src


@pytest.fixture
def caplog_handler():
    import logging

    class H(logging.Handler):
        def __init__(self):
            super().__init__()
            self.lines: list[str] = []

        def emit(self, record):
            self.lines.append(record.getMessage())

        @property
        def text(self):
            return "\n".join(self.lines)

    h = H()
    root = logging.getLogger()
    old = root.level
    root.addHandler(h)
    root.setLevel(logging.DEBUG)
    yield h
    root.removeHandler(h)
    root.setLevel(old)


def test_check_skips_second_db_read_when_first_was_slow(env):
    req, db, *_ = env
    perm = req.app.state.permutation
    ticks = iter([0.0, 3.0, 3.0, 3.0])                    # first read took 3 s > 2 s
    real = api.time.monotonic
    api.time.monotonic = lambda: next(ticks)
    try:
        db.index_state.return_value = "issued"
        r = api.check_code(api.CheckBody(code=_good(_body_of(7, perm))), req)
    finally:
        api.time.monotonic = real
    db.code_current.assert_not_called()
    assert r["issued_state"] == "issued" and r["db_available"] is False and r["current_status"] is None
