"""Unit tests for Syncer (heavily mocked)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from app.allocator import Allocator
from app.db import Database, DbState
from app.permutation import Permutation
from app.store import LocalStore
from app.syncer import Syncer


@pytest.fixture
def env(tmp_path: Path):
    store = LocalStore(tmp_path / "s.db")
    perm = Permutation(b"s", domain_size=1000, rounds=4)
    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE
    alloc = Allocator(db, store, perm, instance_id="t")
    syncer = Syncer(db, store, alloc, flush_interval_sec=0, exclusions_interval_sec=0)
    yield db, store, alloc, syncer
    store.close()


def test_flush_progress_empty(env):
    db, store, alloc, syncer = env
    r = syncer.flush_progress()
    assert r["flushed"] == 0
    db.lease_progress.assert_not_called()


def test_flush_progress_with_pending(env):
    db, store, alloc, syncer = env
    store.lease_upsert(1, "work", 0, 100, 50)  # issued 50, synced defaults to 0
    db.lease_progress.return_value = 1
    r = syncer.flush_progress()
    assert r["flushed"] == 1
    db.lease_progress.assert_called_once()
    # After flush, synced should be advanced
    le = store.lease_get(1)
    assert le.synced_upto == 50


def test_drain_outbox_empty(env):
    db, store, alloc, syncer = env
    r = syncer.drain_outbox()
    assert r["sent"] == 0


def test_drain_outbox_batch(env):
    db, store, alloc, syncer = env
    store.outbox_enqueue(123, "accepted")
    store.outbox_enqueue(456, "other", note="x")
    db.add_marks_batch.return_value = {
        "created": 2, "unchanged": 0, "failed": 0, "errors": []
    }
    r = syncer.drain_outbox()
    assert r["sent"] == 2
    assert store.outbox_count() == 0


def test_refresh_exclusions(env):
    db, store, alloc, syncer = env
    db.exclusion_codes.return_value = [10, 20, 30]
    n = syncer.refresh_exclusions()
    assert n == 3
    assert len(alloc._excluded) == 3


# ---------------------------------------------------------------------------
# Block 6
# ---------------------------------------------------------------------------

import threading
import time
from datetime import datetime

import app.syncer as syncer_mod
from app.db import DbUnavailable


def _mk(tmp_path: Path, *, state=DbState.ONLINE, verified=True, verifier=None, **kw):
    store = LocalStore(tmp_path / "b6.db")
    perm = Permutation(b"s", domain_size=1000, rounds=4)
    db = MagicMock(spec=Database)
    db.state = state
    db.janitor.return_value = {}
    db.audit.return_value = {"ok": True}
    db.exclusion_codes.return_value = [1, 2]
    alloc = Allocator(db, store, perm, instance_id="t", verified=verified)
    alloc.ensure_reserve_lease = MagicMock(return_value=True)     # no real leasing here
    kw.setdefault("flush_interval_sec", 0)
    kw.setdefault("exclusions_interval_sec", 0)
    sy = Syncer(db, store, alloc, verifier=verifier, **kw)
    return db, store, alloc, sy


def test_tick_degraded_does_nothing_but_recover(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.DEGRADED)
    store.lease_upsert(1, "work", 0, 100, 50)
    store.outbox_enqueue(123, "accepted")
    ev = threading.Event()
    sy.tick(ev)
    db.recover.assert_called_once_with(ev)          # ladder runs in this thread
    db.lease_progress.assert_not_called()
    db.add_marks_batch.assert_not_called()
    db.janitor.assert_not_called()
    db.exclusion_codes.assert_not_called()
    alloc.ensure_reserve_lease.assert_not_called()
    store.close()


def test_tick_offline_also_skips_everything(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.OFFLINE)
    store.lease_upsert(1, "work", 0, 100, 50)
    sy.tick()
    db.lease_progress.assert_not_called()
    db.janitor.assert_not_called()
    store.close()


def test_tick_works_after_recover_succeeds(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.DEGRADED)
    store.lease_upsert(1, "work", 0, 100, 50)
    db.lease_progress.return_value = 1

    def _recover(stop=None):
        db.state = DbState.ONLINE
        return True

    db.recover.side_effect = _recover
    sy.tick()
    db.lease_progress.assert_called_once()
    db.janitor.assert_called_once()
    db.exclusion_codes.assert_called_once()
    alloc.ensure_reserve_lease.assert_called_once()
    store.close()


def test_recover_exception_is_swallowed_and_tick_stops(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.DEGRADED)
    db.recover.side_effect = RuntimeError("x")
    sy.tick()
    db.lease_progress.assert_not_called()
    store.close()


def test_after_online_verify_then_exclusions_then_reserve_once(tmp_path):
    order: list[str] = []
    db, store, alloc, sy = _mk(
        tmp_path, verified=False, verifier=lambda: order.append("verify") or True
    )
    db.exclusion_codes.side_effect = lambda: order.append("exclusions") or [1]
    alloc.ensure_reserve_lease.side_effect = lambda: order.append("reserve") or True
    sy.tick()
    assert order == ["verify", "exclusions", "reserve"]
    assert alloc.verified
    sy.tick()                                       # verified: the verifier is not called again
    assert order.count("verify") == 1
    store.close()


def test_failed_verification_keeps_gate_closed_and_is_retried_slowly(tmp_path):
    calls = {"n": 0}

    def bad():
        calls["n"] += 1
        raise RuntimeError("state mismatch")

    db, store, alloc, sy = _mk(tmp_path, verified=False, verifier=bad)
    now = [1000.0]
    with patch.object(syncer_mod.time, "monotonic", lambda: now[0]):
        sy.tick()
        sy.tick()
        now[0] += 30
        sy.tick()
        assert calls["n"] == 1                      # not retried every 3 s
        now[0] += 31
        sy.tick()
        assert calls["n"] == 2
    assert not alloc.verified
    db.exclusion_codes.assert_not_called()
    alloc.ensure_reserve_lease.assert_not_called()
    db.lease_progress.assert_not_called()           # nothing pending, but also no crash
    store.close()


def test_no_verifier_and_unverified_means_closed(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, verified=False, verifier=None)
    sy.tick()
    alloc.ensure_reserve_lease.assert_not_called()
    store.close()


def test_tick_calls_jobs_sweep_at_most_once_a_minute_even_when_db_down(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.OFFLINE)
    jobs = MagicMock()
    sy.attach_jobs(jobs)
    now = [5000.0]
    with patch.object(syncer_mod.time, "monotonic", lambda: now[0]):
        sy.tick()
        sy.tick()
        assert jobs.sweep.call_count == 1
        now[0] += 61
        sy.tick()
        assert jobs.sweep.call_count == 2
    jobs.sweep.side_effect = RuntimeError("x")
    now[0] += 61
    with patch.object(syncer_mod.time, "monotonic", lambda: now[0]):
        sy.tick()                                    # a failing sweep must not break tick
    store.close()


def test_last_flush_getters_ok_and_failed_without_values(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    assert sy.last_flush_at is None and sy.last_flush_ok is None and sy.last_flush_error is None
    store.lease_upsert(1, "work", 0, 100, 50)
    db.lease_progress.return_value = 1
    sy.force_flush()
    assert sy.last_flush_ok is True and sy.last_flush_error is None
    dt = datetime.fromisoformat(sy.last_flush_at)
    assert dt.tzinfo is not None and dt.utcoffset().total_seconds() == 0

    store.lease_upsert(1, "work", 0, 100, 80)
    db.lease_progress.side_effect = DbUnavailable("host db.example.com code 123456789")
    out = sy.force_flush()
    assert sy.last_flush_ok is False
    assert sy.last_flush_error == "db_unavailable"
    assert "example" not in str(out) and "123456789" not in str(out)
    assert out["outbox"].get("skipped") == "db_unavailable"      # no drain after a dead flush
    db.add_marks_batch.assert_not_called()

    db.lease_progress.side_effect = ValueError("secret 987654321")
    out = sy.force_flush()
    assert sy.last_flush_error == "ValueError" and "987654321" not in str(out)
    store.close()


def test_drain_db_unavailable_keeps_marks_and_does_not_fall_back_to_singles(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(123, "accepted")
    store.outbox_enqueue(456, "accepted")
    db.add_marks_batch.side_effect = DbUnavailable("down")
    r = sy.drain_outbox()
    assert r["error"] == "db_unavailable" and r["sent"] == 0
    db.add_mark.assert_not_called()
    assert store.outbox_count() == 2
    store.close()


def test_drain_singles_db_unavailable_does_not_count_an_attempt(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(123, "accepted")
    db.add_marks_batch.side_effect = ValueError("batch not supported")
    db.add_mark.side_effect = DbUnavailable("down")
    r = sy.drain_outbox()
    assert r["error"] == "db_unavailable"
    assert store.outbox_count() == 1
    assert store.outbox_fetch_ready(limit=10)[0].attempts == 0
    store.close()


def test_final_flush_fits_the_budget_with_a_dead_database(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.lease_upsert(1, "work", 0, 100, 50)
    release = threading.Event()
    db.lease_progress.side_effect = lambda *a: release.wait(3) and 1   # database hangs
    t0 = time.monotonic()
    out = sy.final_flush(budget_sec=0.3)
    assert time.monotonic() - t0 < 1.0
    assert out.get("timeout") is True
    assert sy.last_flush_ok is False and sy.last_flush_error == "timeout"
    release.set()
    time.sleep(0.2)
    store.close()


def test_final_flush_offline_returns_at_once_without_sql(tmp_path):
    db, store, alloc, sy = _mk(tmp_path, state=DbState.OFFLINE)
    store.lease_upsert(1, "work", 0, 100, 50)
    t0 = time.monotonic()
    out = sy.final_flush(budget_sec=10)
    assert time.monotonic() - t0 < 0.5
    assert out == {"skipped": "db_offline"}
    db.lease_progress.assert_not_called()
    store.close()


def test_final_flush_normal_path_returns_results(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.lease_upsert(1, "work", 0, 100, 50)
    db.lease_progress.return_value = 1
    out = sy.final_flush(budget_sec=5)
    assert out["progress"]["flushed"] == 1
    assert store.lease_get(1).synced_upto == 50
    store.close()


def test_flush_and_drain_do_not_run_concurrently(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.lease_upsert(1, "work", 0, 100, 50)
    active = {"n": 0, "max": 0}
    lock = threading.Lock()

    def slow(*a):
        with lock:
            active["n"] += 1
            active["max"] = max(active["max"], active["n"])
        time.sleep(0.15)
        with lock:
            active["n"] -= 1
        raise ValueError("fail: leases stay pending, every flush calls the database")

    db.lease_progress.side_effect = slow
    ts = [threading.Thread(target=sy.force_flush) for _ in range(3)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert db.lease_progress.call_count == 3     # all three really called the database
    assert active["max"] == 1                    # ... but one after another
    store.close()


# ---------------------------------------------------------------------------
# Block 7: drain_outbox
# ---------------------------------------------------------------------------

import logging


def _answers(*results):
    """add_marks_batch answer: one item per input, results like 'created'/'unchanged'/'failed'."""
    items = [
        {"i": i, "result": r, "status": "accepted", "normalized": False,
         "error": "invalid item (sqlstate 22003)" if r == "failed" else None}
        for i, r in enumerate(results, start=1)
    ]
    return {"created": results.count("created"), "unchanged": results.count("unchanged"),
            "failed": results.count("failed"), "errors": [], "items": items}


def test_drain_created_and_unchanged_deleted_failed_goes_to_dead(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    for body in (11, 22, 33):
        store.outbox_enqueue(body, "accepted")
    db.add_marks_batch.return_value = _answers("created", "failed", "unchanged")
    r = sy.drain_outbox()
    assert r["sent"] == 2 and r["dead"] == 1
    assert store.outbox_count() == 0
    dead = store.outbox_dead_list()
    assert [(d["snils_body"], d["reason"]) for d in dead] == [(22, "sqlstate 22003")]
    store.close()


def test_drain_loops_over_packets_until_empty(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    for body in range(1, 8):
        store.outbox_enqueue(body, "accepted")
    db.add_marks_batch.side_effect = lambda items: _answers(*["created"] * len(items))
    r = sy.drain_outbox(batch_limit=3)
    assert r["sent"] == 7 and db.add_marks_batch.call_count == 3
    assert store.outbox_count() == 0
    store.close()


def test_drain_stops_at_the_time_budget(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    for body in range(1, 6):
        store.outbox_enqueue(body, "accepted")
    db.add_marks_batch.side_effect = lambda items: _answers(*["created"] * len(items))
    clock = iter([0.0, 0.0, 11.0, 11.0, 11.0, 11.0])        # 2nd check is past the 10 s budget
    with patch.object(syncer_mod.time, "monotonic", lambda: next(clock)):
        r = sy.drain_outbox(batch_limit=2)
    assert r["budget_exhausted"] is True and r["sent"] == 2
    assert store.outbox_count() == 3
    store.close()


def test_drain_db_unavailable_in_second_packet_keeps_the_rest(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    for body in range(1, 6):
        store.outbox_enqueue(body, "accepted")
    calls = []

    def fake(items):
        calls.append(1)
        if len(calls) == 2:
            raise DbUnavailable("down")
        return _answers(*["created"] * len(items))

    db.add_marks_batch.side_effect = fake
    r = sy.drain_outbox(batch_limit=2)
    assert r["error"] == "db_unavailable" and r["sent"] == 2
    assert store.outbox_count() == 3
    assert all(m.attempts == 0 for m in store.outbox_fetch_ready(10))
    store.close()


def test_drain_item_without_verdict_stays_and_does_not_spin(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(1, "accepted")
    store.outbox_enqueue(2, "accepted")
    first = _answers("created", "created")
    first["items"] = first["items"][:1]                      # no verdict for the 2nd
    answers = iter([first, {**first, "items": []}])          # and none on the retry either
    db.add_marks_batch.side_effect = lambda items: next(answers)
    r = sy.drain_outbox()
    assert r["sent"] == 1 and store.outbox_count() == 1
    assert db.add_marks_batch.call_count == 2                # 2nd pass retried it once, then stopped
    store.close()


def test_drain_old_style_answer_without_items_deletes_all(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(1, "accepted")
    db.add_marks_batch.return_value = {"created": 1, "unchanged": 0, "failed": 0}
    assert sy.drain_outbox()["sent"] == 1 and store.outbox_count() == 0
    store.close()


class _SqlErr(Exception):
    def __init__(self, sqlstate):
        super().__init__("boom 123456789")
        self.sqlstate = sqlstate


def test_singles_temporary_error_postpones_that_code_but_not_others(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(5, "accepted")                      # id 1: fails temporarily
    store.outbox_enqueue(6, "accepted")                      # id 2: fine
    store.outbox_enqueue(5, "other", note="second of 5")     # id 3: must wait for id 1
    db.add_marks_batch.side_effect = ValueError("no batch")
    sent_codes = []

    def one(body, status, note, source):
        if body == 5 and not sent_codes.count("x"):
            raise RuntimeError("temporary")
        sent_codes.append(body)

    db.add_mark.side_effect = one
    r = sy.drain_outbox()
    assert sent_codes == [6]                                  # id 3 was NOT sent before id 1
    left = {m.id: m for m in store.outbox_fetch_ready(10)}
    assert left == {}                                          # id 1 rescheduled, id 3 held back
    with store._cursor() as cur:
        cur.execute("select id, attempts from outbox_marks order by id")
        assert [tuple(x) for x in cur.fetchall()] == [(1, 1), (3, 0)]
    assert r["sent"] == 1 and r["failed"] == 1
    store.close()


def test_singles_permanent_error_goes_to_dead(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(5, "accepted")
    db.add_marks_batch.side_effect = ValueError("no batch")
    db.add_mark.side_effect = _SqlErr("22003")
    r = sy.drain_outbox()
    assert r["dead"] == 1 and store.outbox_count() == 0
    d = store.outbox_dead_list()[0]
    assert d["reason"] == "sqlstate 22003" or d["reason"] == "22003"
    assert "123456789" not in d["reason"]
    store.close()


def test_singles_give_up_after_max_attempts(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    mid = store.outbox_enqueue(5, "accepted")
    store.outbox_reschedule(mid, attempts=syncer_mod._OUTBOX_MAX_ATTEMPTS - 1, next_try="2000-01-01 00:00:00")
    db.add_marks_batch.side_effect = ValueError("no batch")
    db.add_mark.side_effect = RuntimeError("temporary")
    r = sy.drain_outbox()
    assert r["dead"] == 1 and store.outbox_count() == 0
    assert store.outbox_dead_list()[0]["reason"] == "RuntimeError"
    store.close()


def test_drain_logs_carry_no_codes(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.outbox_enqueue(123456789, "accepted")
    store.outbox_enqueue(987654321, "accepted")
    db.add_marks_batch.return_value = _answers("failed", "created")
    lines: list[str] = []

    class H(logging.Handler):
        def emit(self, record):
            lines.append(self.format(record))

    h = H(level=logging.DEBUG)
    lg = logging.getLogger("app.syncer")
    lg.addHandler(h)
    old = lg.level
    lg.setLevel(logging.DEBUG)
    try:
        sy.drain_outbox()
    finally:
        lg.removeHandler(h)
        lg.setLevel(old)
    text = "\n".join(lines)
    assert "123456789" not in text and "987654321" not in text and lines
    store.close()


def test_refresh_statuses_updates_cache_and_keeps_it_on_failure(tmp_path):
    from app.statuses import StatusCache
    db, store, alloc, sy = _mk(tmp_path)
    cache = StatusCache()
    sy.attach_statuses(cache)
    db.list_status_dict.return_value = [{"status": "needs_review", "requires_note": True, "is_active": True}]
    assert sy.refresh_statuses() == 2                         # + implicit 'other'
    assert "needs_review" in cache.snapshot()
    db.list_status_dict.side_effect = DbUnavailable("down")
    assert sy.refresh_statuses() == 0
    assert "needs_review" in cache.snapshot()                 # stale beats empty
    store.close()


def test_tick_refreshes_statuses(tmp_path):
    from app.statuses import StatusCache
    db, store, alloc, sy = _mk(tmp_path)
    cache = StatusCache()
    sy.attach_statuses(cache)
    db.list_status_dict.return_value = [{"status": "x_status"}]
    sy.tick()
    assert "x_status" in cache.snapshot()
    store.close()


# ---------------------------------------------------------------------------
# Block 8: next_index for /v1/status
# ---------------------------------------------------------------------------

def test_flush_remembers_next_index_from_generator_state(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    assert sy.next_index is None and sy.next_index_at is None
    db.get_generator_state.return_value = MagicMock(next_index=777)
    sy.force_flush()
    assert sy.next_index == 777 and sy.next_index_at
    db.get_generator_state.side_effect = DbUnavailable("down")
    sy.force_flush()
    assert sy.next_index == 777                              # last known value is kept
    store.close()


def test_next_index_not_read_when_progress_flush_failed(tmp_path):
    db, store, alloc, sy = _mk(tmp_path)
    store.lease_upsert(1, "work", 0, 100, 50)
    db.lease_progress.side_effect = DbUnavailable("down")
    sy.force_flush()
    db.get_generator_state.assert_not_called()
    store.close()
