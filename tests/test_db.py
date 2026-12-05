"""Unit tests for app.db (mocked, no real Postgres required)."""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock, patch

import psycopg
import pytest

from app.config import Settings
import app.db as D
from app.db import Database, DbState, DbUnavailable, LeaseResult


def _make_settings() -> Settings:
    return Settings(
        api_key_client="c" * 32,
        api_key_admin="a" * 32,
        database_url="postgresql://u:p@localhost:5432/db",
        seed_secret="s" * 32,
    )


@pytest.fixture
def db() -> Database:
    d = Database(_make_settings())
    # Don't call open() – we mock the pool
    return d


def test_initial_state_online(db: Database):
    assert db.state is DbState.ONLINE


def test_lease_block_wrapper(db: Database):
    fake_row = {
        "o_lease_id": 42,
        "o_start": 0,
        "o_end": 1000,
        "o_domain_size": 998_998_001,
        "o_domain_offset": 0,
    }
    with patch.object(db, "_execute", return_value=fake_row) as ex:
        result = db.lease_block("inst-1", 1000, "work")
        assert isinstance(result, LeaseResult)
        assert result.lease_id == 42
        assert result.start == 0
        assert result.end == 1000
        ex.assert_called_once()
        sql = ex.call_args[0][0]
        assert "snils.lease_block" in sql


def test_lease_block_exhausted(db: Database):
    with patch.object(db, "_execute", return_value=None):
        assert db.lease_block("inst-1", 1000) is None


def test_lease_progress_length_check(db: Database):
    with pytest.raises(ValueError, match="length mismatch"):
        db.lease_progress([1, 2], [10], [False])


def test_create_job_wrapper(db: Database):
    jid = uuid.uuid4()
    fake = {"result": "created", "job_id": str(jid)}
    with patch.object(db, "_execute", return_value={"r": fake}):
        r = db.create_job(jid, "batch", {"count": 10}, 10)
        assert r["result"] == "created"


def test_add_mark_wrapper(db: Database):
    fake = {"result": "created", "mark_id": 7, "status": "accepted", "normalized": False}
    with patch.object(db, "_execute", return_value={"r": fake}):
        r = db.add_mark(123456789, "accepted")
        assert r["mark_id"] == 7


def test_exclusion_codes(db: Database):
    with patch.object(
        db, "_execute", return_value=[{"snils_body": 1}, {"snils_body": 2}]
    ):
        codes = db.exclusion_codes()
        assert codes == [1, 2]


def test_audit(db: Database):
    fake = {"ok": True, "next_index": 100, "overlaps": 0}
    with patch.object(db, "_execute", return_value={"r": fake}):
        r = db.audit()
        assert r["ok"] is True


def test_ensure_online_when_already_online(db: Database):
    assert db.ensure_online() is True


def test_offline_blocks_non_probe(db: Database):
    db._set_state(DbState.OFFLINE)
    with pytest.raises(RuntimeError, match="OFFLINE"):
        db._execute("select snils.audit()")


def test_retry_ladder_delays(db: Database):
    # Just check the helper produces positive delays
    for i in range(12):
        d = db._delay(i)
        assert d >= 0.1


# ---------------------------------------------------------------------------
# Block 2: states, single attempt, recover ladder, probe, open()
# ---------------------------------------------------------------------------

class _Script:
    """Scripted behaviour of the fake pool: list of exceptions (None = success)."""

    def __init__(self, outcomes=None, default=None):
        self.outcomes = list(outcomes or [])
        self.default = default
        self.calls = []

    def next(self):
        return self.outcomes.pop(0) if self.outcomes else self.default


class _Cur:
    def __init__(self, sc): self.sc = sc
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def execute(self, sql, params=None):
        self.sc.calls.append(sql)
        e = self.sc.next()
        if e is not None:
            raise e
    def fetchone(self): return {"v": 1}
    def fetchall(self): return [{"v": 1}]


class _Conn:
    def __init__(self, sc): self.sc = sc
    def cursor(self): return _Cur(self.sc)


class _PoolCtx:
    def __init__(self, sc): self.sc = sc
    def __enter__(self): return _Conn(self.sc)
    def __exit__(self, *a): return False


class _FakePool:
    def __init__(self, sc): self.sc = sc
    def connection(self): return _PoolCtx(self.sc)
    def close(self): pass


def _db(outcomes=None, default=None):
    d = Database(_make_settings())
    sc = _Script(outcomes, default)
    d._pool = _FakePool(sc)
    d.sleeps = []
    d._sleep = d.sleeps.append
    return d, sc


def test_connection_error_is_degraded_single_attempt_no_sleep():
    d, sc = _db(default=psycopg.OperationalError("down"))
    with pytest.raises(DbUnavailable):
        d._execute("select 1", fetch="val")
    assert d.state is DbState.DEGRADED
    assert len(sc.calls) == 1
    assert d.sleeps == []


@pytest.mark.parametrize("exc", [psycopg.InterfaceError("x"), psycopg.OperationalError("pool timeout")])
def test_interface_and_pool_errors_are_connection_errors(exc):
    d, sc = _db(default=exc)
    with pytest.raises(DbUnavailable):
        d._execute("select 1")
    assert d.state is DbState.DEGRADED


def test_sql_level_error_keeps_state_online():
    class RaiseException(psycopg.DatabaseError):
        pass

    d, sc = _db(default=RaiseException("requires a note"))
    with pytest.raises(RaiseException):
        d._execute("select snils.add_mark(1,'other')")
    assert d.state is DbState.ONLINE
    assert len(sc.calls) == 1 and d.sleeps == []


def test_data_error_like_bad_timestamp_keeps_state_online():
    class DataError(psycopg.DatabaseError):
        pass

    d, _ = _db(default=DataError("invalid input syntax for type timestamptz"))
    with pytest.raises(DataError):
        d._execute("select 1")
    assert d.state is DbState.ONLINE


def test_query_canceled_retried_once_and_state_unchanged():
    qc = psycopg.errors.QueryCanceled
    d, sc = _db(default=qc("statement timeout"))
    with pytest.raises(qc):
        d._execute("select slow()")
    assert d.state is DbState.ONLINE
    assert len(sc.calls) == 2
    assert len(d.sleeps) == 1 and 1.0 <= d.sleeps[0] <= 2.0


def test_query_canceled_then_success():
    d, sc = _db(outcomes=[psycopg.errors.QueryCanceled("t"), None])
    assert d._execute("select 1", fetch="val") == 1
    assert d.state is DbState.ONLINE and len(sc.calls) == 2


def test_success_after_degraded_goes_online():
    d, _ = _db()
    d._set_state(DbState.DEGRADED)
    d._execute("select 1")
    assert d.state is DbState.ONLINE


def test_offline_sends_no_sql():
    d, sc = _db()
    d._set_state(DbState.OFFLINE)
    for _ in range(3):
        with pytest.raises(DbUnavailable, match="OFFLINE"):
            d._execute("select snils.audit()")
    assert sc.calls == []


def test_recover_ladder_total_sleep():
    d, sc = _db(default=psycopg.OperationalError("down"))
    d._set_state(DbState.DEGRADED)
    with patch.object(D.random, "random", return_value=0.5):  # jitter = 0
        assert d.recover() is False
    assert d.state is DbState.OFFLINE
    assert len(sc.calls) == 10                      # 10 probes
    assert 540 <= sum(d.sleeps) <= 620, sum(d.sleeps)
    assert d.sleeps[:4] == [1, 2, 5, 15]


def test_recover_success_on_kth_probe():
    d, sc = _db(outcomes=[psycopg.OperationalError("x")] * 3, default=None)
    d._set_state(DbState.DEGRADED)
    with patch.object(D.random, "random", return_value=0.5):
        assert d.recover() is True
    assert d.state is DbState.ONLINE
    assert len(sc.calls) == 4                       # 3 failures + success
    assert d.sleeps == [1, 2, 5]


def test_recover_jitter_within_15_percent():
    d, _ = _db()
    for i in range(9):
        base = D._RETRY_DELAYS[i]
        for _ in range(50):
            assert base * 0.85 - 1e-9 <= d._delay(i) <= base * 1.15 + 1e-9


def test_offline_probe_at_most_once_per_minute():
    d, sc = _db(default=psycopg.OperationalError("down"))
    d._set_state(DbState.OFFLINE)
    t = [1000.0]
    with patch.object(D.time, "monotonic", side_effect=lambda: t[0]):
        assert d.probe_if_due() is False            # first probe, fails
        assert len(sc.calls) == 1
        t[0] += 30
        assert d.probe_if_due() is False            # too early: no SQL
        assert d.recover() is False
        assert len(sc.calls) == 1
        t[0] += 31
        assert d.probe_if_due() is False            # due again
        assert len(sc.calls) == 2


def test_offline_probe_success_goes_online():
    d, _ = _db()
    d._set_state(DbState.OFFLINE)
    assert d.recover() is True
    assert d.state is DbState.ONLINE


def test_second_recover_does_not_run_parallel_ladder():
    d, sc = _db(default=psycopg.OperationalError("down"))
    d._set_state(DbState.DEGRADED)
    assert d._recover_lock.acquire(blocking=False)
    try:
        assert d.recover() is False
        assert sc.calls == []
    finally:
        d._recover_lock.release()


class _OpenFakePool:
    created = []

    def __init__(self, **kw):
        self.kw = kw
        _OpenFakePool.created.append(self)
        self.sc = _Script(default=psycopg.OperationalError("down"))

    @staticmethod
    def check_connection(conn): return None
    def open(self, wait=True, timeout=30.0): self.opened_wait = wait
    def connection(self): return _PoolCtx(self.sc)
    def close(self): pass


def test_open_failure_goes_offline_without_sleep_and_without_raising():
    _OpenFakePool.created.clear()
    d = Database(_make_settings())
    d._sleep = lambda s: (_ for _ in ()).throw(AssertionError("sleep in open()"))
    with patch.object(D, "ConnectionPool", _OpenFakePool):
        d.open()                                    # must not raise
    assert d.state is DbState.OFFLINE
    pool = _OpenFakePool.created[0]
    assert pool.opened_wait is False
    assert pool.kw["min_size"] == 1 and pool.kw["max_size"] <= 3
    assert pool.kw["timeout"] == 5
    assert pool.kw["kwargs"]["connect_timeout"] >= 1
    assert pool.kw["check"] is not None


def test_open_success_stays_online():
    _OpenFakePool.created.clear()
    d = Database(_make_settings())
    with patch.object(D, "ConnectionPool", _OpenFakePool):
        orig = _OpenFakePool.__init__
        def init(self, **kw):
            orig(self, **kw); self.sc = _Script()
        with patch.object(_OpenFakePool, "__init__", init):
            d.open()
    assert d.state is DbState.ONLINE


def test_index_state_returns_none_not_text_none():
    d, _ = _db()
    with patch.object(d, "_execute", return_value=None):
        assert d.index_state(5) is None
    with patch.object(d, "_execute", return_value="issued"):
        assert d.index_state(5) == "issued"


def test_list_marks_passes_datetime_not_string():
    import datetime as dt
    d, _ = _db()
    since = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    with patch.object(d, "_execute", return_value=[{"snils_body": 1}]) as ex:
        out = d.list_marks("accepted", since, 5000)
    params = ex.call_args[0][1]
    assert since in params and params[-1] == 1000   # limit clamped
    assert out == [{"snils_body": 1}]


def test_code_reads_are_parameterised():
    d, _ = _db()
    with patch.object(d, "_execute", return_value=None) as ex:
        assert d.code_current(123) is None
        d.code_history(123)
    for c in ex.call_args_list:
        assert c[0][1][0] == 123 and "123" not in c[0][0]


def test_add_marks_batch_wrapper_always_has_items():
    d, _ = _db()
    with patch.object(d, "_execute", return_value={"r": {"created": 1, "unchanged": 0, "failed": 0}}):
        out = d.add_marks_batch([{"code": 1, "status": "accepted"}])
    assert out["items"] == [] and out["created"] == 1
    items = [{"i": 1, "result": "created"}]
    with patch.object(d, "_execute", return_value={"r": {"created": 1, "items": items}}):
        assert d.add_marks_batch([{}])["items"] == items
