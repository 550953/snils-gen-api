"""Unit tests for JobManager (mocked DB + Allocator). Block 5."""

from __future__ import annotations

import itertools
import threading
import time
import uuid
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator, IssueResult
from app.db import Database, DbUnavailable
from app.jobs import (
    JobKind,
    JobManager,
    JobStatus,
    QueueFull,
    parse_rate,
)


def wait_for(cond, timeout=3.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.02)
    return cond()


def make_alloc(delay: float = 0.0, track: dict | None = None):
    alloc = MagicMock(spec=Allocator)
    counter = itertools.count(1)
    lock = threading.Lock()

    def issue_one():
        i = next(counter)
        return IssueResult(body=i, index=i, lease_id=1)

    def issue_many(n):
        if track is not None:
            with lock:
                track["now"] = track.get("now", 0) + 1
                track["max"] = max(track.get("max", 0), track["now"])
        try:
            if delay:
                time.sleep(delay)
            return [issue_one() for _ in range(n)]
        finally:
            if track is not None:
                with lock:
                    track["now"] -= 1

    alloc.issue_one.side_effect = issue_one
    alloc.issue_many.side_effect = issue_many
    return alloc


@pytest.fixture
def build():
    made: list[JobManager] = []

    def _build(*, start=True, alloc=None, **kw):
        db = MagicMock(spec=Database)
        db.create_job.return_value = {"result": "created", "job_id": None}
        alloc = alloc or make_alloc()
        kw.setdefault("max_concurrent", 2)
        kw.setdefault("max_run_sec", 5)
        kw.setdefault("recent_codes_limit", 50)
        m = JobManager(db, alloc, **kw)
        if start:
            m.start()
        made.append(m)
        return m, db, alloc

    yield _build
    for m in made:
        m.stop()


@pytest.fixture
def mgr(build):
    return build()


def _done(job):
    return job.status in (JobStatus.DONE, JobStatus.FAILED, JobStatus.STOPPED)


def test_create_batch_and_complete(mgr):
    m, db, alloc = mgr
    job, result = m.create(JobKind.BATCH, {"count": 10})
    assert result == "created"
    assert job.kind is JobKind.BATCH
    assert wait_for(lambda: _done(job))
    assert job.status is JobStatus.DONE
    assert job.generated == 10
    assert len(job.recent_codes) == 10


def test_recent_codes_is_a_ring_of_limit(build):
    m, db, _ = build(recent_codes_limit=50)
    job, _ = m.create(JobKind.BATCH, {"count": 200})
    assert wait_for(lambda: _done(job))
    assert job.generated == 200
    codes = job.to_public_dict(limit=500)["codes"]
    assert len(codes) == 50 and codes[-1] == 200


def test_stop_job(mgr):
    m, db, alloc = mgr
    job, _ = m.create(JobKind.RUN, {"duration_sec": 3, "rate": 100})
    assert wait_for(lambda: job.generated > 0)
    assert m.stop_job(job.job_id)
    assert wait_for(lambda: job.status is JobStatus.STOPPED)
    assert job.generated > 0
    assert job.stop_reason == "user"
    assert db.job_update.call_args.kwargs["error"] == "stopped: user"


def test_stop_queued_job_is_immediate(build):
    m, db, _ = build(start=False)
    job, _ = m.create(JobKind.BATCH, {"count": 5})
    assert job.status is JobStatus.QUEUED
    assert m.stop_job(job.job_id)
    assert job.status is JobStatus.STOPPED and job.stop_reason == "user"
    assert db.job_update.call_args.kwargs["error"] == "stopped: user"


def test_unknown_job_stop_returns_false(mgr):
    m, *_ = mgr
    assert m.stop_job(uuid.uuid4()) is False


# --- rate ---------------------------------------------------------------

@pytest.mark.parametrize("rate,interval", [
    (None, 0.0), ("max", 0.0), (10, 0.1), (0.5, 2.0), ("every_1", 1.0), ("every_3600", 3600.0),
])
def test_parse_rate_ok(rate, interval):
    assert abs(parse_rate(rate) - interval) < 1e-9


@pytest.mark.parametrize("rate", [
    "every_abc", "every_0", "every_3601", "every_", "every_-1", "every_1.5", "every_٣",
    "fast", "5", "", 0, -1, True, float("inf"), float("nan"), [], {},
])
def test_parse_rate_bad(rate):
    with pytest.raises(ValueError):
        parse_rate(rate)


def test_create_rejects_bad_rate_without_touching_pg(mgr):
    m, db, _ = mgr
    with pytest.raises(ValueError):
        m.create(JobKind.RUN, {"duration_sec": 3, "rate": "every_abc"})
    db.create_job.assert_not_called()


def test_every_3_is_not_faster_than_one_code_per_3s(build):
    m, db, _ = build()
    job, _ = m.create(JobKind.RUN, {"duration_sec": 5, "rate": "every_3"})
    assert wait_for(lambda: job.generated >= 1)
    time.sleep(1.2)
    assert job.generated == 1            # next code is due only ~3 s after the first
    m.stop_job(job.job_id)
    assert wait_for(lambda: job.status is JobStatus.STOPPED)


def test_rate_n_per_second_keeps_average(build):
    m, db, _ = build()
    job, _ = m.create(JobKind.RUN, {"duration_sec": 2, "rate": 50})
    assert wait_for(lambda: job.status is JobStatus.DONE, timeout=5)
    assert 80 <= job.generated <= 105    # about 50/s for 2 s, no burst, no big loss


# --- stop reasons ---------------------------------------------------------

def test_ram_pressure_reason_is_kept(mgr):
    m, db, _ = mgr
    job, _ = m.create(JobKind.RUN, {"duration_sec": 4, "rate": 100})
    assert wait_for(lambda: job.generated > 0)
    m.stop_job(job.job_id, "ram_pressure")
    assert wait_for(lambda: job.status is JobStatus.STOPPED)
    assert job.stop_reason == "ram_pressure"
    assert job.error == "stopped: ram_pressure"
    assert db.job_update.call_args.kwargs["error"] == "stopped: ram_pressure"


def test_governor_style_direct_flags_work(mgr):
    m, db, _ = mgr
    job, _ = m.create(JobKind.RUN, {"duration_sec": 4, "rate": 100})
    assert wait_for(lambda: job.generated > 0)
    job.stop_reason = "ram_pressure"
    job.stop_requested = True
    assert wait_for(lambda: job.status is JobStatus.STOPPED)
    assert job.stop_reason == "ram_pressure"


def test_first_stop_reason_wins(build):
    m, db, _ = build(start=False)
    job, _ = m.create(JobKind.BATCH, {"count": 5})
    m.request_stop(job, "ram_pressure")
    m.request_stop(job, "user")
    assert job.stop_reason == "ram_pressure"


def test_finish_does_not_overwrite_error(build):
    m, db, _ = build(start=False)
    job, _ = m.create(JobKind.BATCH, {"count": 5})
    job.error = "boom"
    m._finish(job, JobStatus.STOPPED)
    assert job.error == "boom"
    m._finish(job, JobStatus.DONE)          # already final: no-op
    assert job.status is JobStatus.STOPPED


def test_shutdown_stops_running_and_queued_and_writes_pg(build):
    m, db, _ = build(max_concurrent=1)
    j1, _ = m.create(JobKind.RUN, {"duration_sec": 5, "rate": 100})
    j2, _ = m.create(JobKind.BATCH, {"count": 5})
    assert wait_for(lambda: j1.generated > 0)
    assert j2.status is JobStatus.QUEUED
    m.stop()
    assert j1.status is JobStatus.STOPPED and j2.status is JobStatus.STOPPED
    assert j1.stop_reason == "shutdown" and j2.stop_reason == "shutdown"
    errors = [c.kwargs.get("error") for c in db.job_update.call_args_list]
    assert errors.count("stopped: shutdown") == 2


# --- pause ----------------------------------------------------------------

def test_pause_blocks_batch_and_resume_finishes(build):
    m, db, _ = build()
    paused = [True]
    m.set_pause_check(lambda: paused[0])
    job, _ = m.create(JobKind.BATCH, {"count": 10})
    time.sleep(0.8)
    assert job.generated == 0 and job.status is JobStatus.RUNNING
    paused[0] = False
    assert wait_for(lambda: job.status is JobStatus.DONE, timeout=3)
    assert job.generated == 10


def test_pause_does_not_shift_run_deadline(build):
    m, db, _ = build()
    paused = [True]
    m.set_pause_check(lambda: paused[0])
    t0 = time.monotonic()
    job, _ = m.create(JobKind.RUN, {"duration_sec": 2, "rate": "max"})
    time.sleep(1.0)
    assert job.generated == 0
    paused[0] = False
    assert wait_for(lambda: job.status is JobStatus.DONE, timeout=4)
    assert time.monotonic() - t0 < 2.6   # deadline stayed at ~2 s, not 3 s
    assert job.generated > 0


def test_stop_works_while_paused(build):
    m, db, _ = build()
    m.set_pause_check(lambda: True)
    job, _ = m.create(JobKind.BATCH, {"count": 10})
    time.sleep(0.3)
    m.stop_job(job.job_id)
    assert wait_for(lambda: job.status is JobStatus.STOPPED, timeout=2)
    assert job.generated == 0


# --- idempotency ------------------------------------------------------------

def test_idempotency_replay_unknown_job_uses_real_pg_status(mgr):
    m, db, _ = mgr
    jid = uuid.uuid4()
    db.create_job.return_value = {"result": "replayed", "job_id": str(jid)}
    db.get_job.return_value = {
        "job_id": jid, "kind": "batch", "status": "running", "requested": 5,
        "generated": 2, "params": {"count": 5}, "error": None,
        "created_at": None, "finished_at": None,
    }
    job, result = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="abc")
    assert result == "replayed"
    assert job.job_id == jid and job.status is JobStatus.RUNNING and job.generated == 2


def test_replay_outside_memory_with_pg_down_raises_not_done(mgr):
    m, db, _ = mgr
    db.create_job.return_value = {"result": "replayed", "job_id": str(uuid.uuid4())}
    db.get_job.side_effect = DbUnavailable("down")
    with pytest.raises(DbUnavailable):
        m.create(JobKind.BATCH, {"count": 5}, idempotency_key="abc")


def test_idempotency_conflict(mgr):
    m, db, _ = mgr
    db.create_job.return_value = {"result": "conflict"}
    with pytest.raises(ValueError, match="conflict"):
        m.create(JobKind.BATCH, {"count": 5}, idempotency_key="abc")


def test_repeat_post_with_pg_down_does_not_create_second_job(build):
    m, db, _ = build(start=False)
    db.create_job.side_effect = DbUnavailable("down")
    j1, r1 = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    j2, r2 = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    assert r1 == "created" and r2 == "replayed" and j1 is j2
    assert db.create_job.call_count == 1       # second one served from the local map
    assert len(m._jobs) == 1
    with pytest.raises(ValueError, match="conflict"):
        m.create(JobKind.BATCH, {"count": 6}, idempotency_key="k1")


def test_local_map_hit_but_job_gone_needs_pg(build):
    m, db, _ = build(start=False)
    db.create_job.side_effect = DbUnavailable("down")
    j1, _ = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    m._jobs.clear()
    db.get_job.side_effect = DbUnavailable("down")
    with pytest.raises(DbUnavailable):
        m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    db.get_job.side_effect = None
    db.get_job.return_value = {"status": "done", "requested": 5, "generated": 5, "params": {"count": 5}}
    j2, r = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    assert r == "replayed" and j2.job_id == j1.job_id and j2.status is JobStatus.DONE


def test_idempotency_map_ttl(build):
    now = [1000.0]
    m, db, _ = build(start=False, clock=lambda: now[0])
    db.create_job.side_effect = DbUnavailable("down")
    m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    now[0] += 3601
    _, r = m.create(JobKind.BATCH, {"count": 5}, idempotency_key="k1")
    assert r == "created"                      # entry expired, a new job is made


# --- queue / workers ---------------------------------------------------------------

def test_queue_full_on_21st(build):
    m, db, _ = build(start=False, max_queued=20)
    jobs = [m.create(JobKind.BATCH, {"count": 1})[0] for _ in range(20)]
    with pytest.raises(QueueFull):
        m.create(JobKind.BATCH, {"count": 1})
    assert db.create_job.call_count == 20      # the rejected one never reached PG
    m.stop_job(jobs[0].job_id)                 # frees a slot
    m.create(JobKind.BATCH, {"count": 1})


def test_running_jobs_do_not_count_as_queued(build):
    m, db, _ = build(max_concurrent=1, max_queued=2, alloc=make_alloc(delay=0.3))
    m.create(JobKind.BATCH, {"count": 1})
    assert wait_for(lambda: any(j.status is JobStatus.RUNNING for j in m._jobs.values()))
    m.create(JobKind.BATCH, {"count": 1})
    m.create(JobKind.BATCH, {"count": 1})
    with pytest.raises(QueueFull):
        m.create(JobKind.BATCH, {"count": 1})


def test_two_workers_run_in_parallel_third_waits(build):
    track: dict = {}
    m, db, _ = build(max_concurrent=2, alloc=make_alloc(delay=0.4, track=track))
    jobs = [m.create(JobKind.BATCH, {"count": 1})[0] for _ in range(3)]
    assert wait_for(lambda: sum(j.status is JobStatus.RUNNING for j in jobs) == 2, timeout=1)
    assert sum(j.status is JobStatus.QUEUED for j in jobs) == 1
    assert wait_for(lambda: all(j.status is JobStatus.DONE for j in jobs), timeout=4)
    assert track["max"] == 2


def test_pick_next_is_atomic_under_contention(build):
    m, db, _ = build(start=False, max_concurrent=4)
    for _ in range(8):
        m.create(JobKind.BATCH, {"count": 1})
    picked, lock = [], threading.Lock()

    def grab():
        for _ in range(8):
            j = m._pick_next()
            if j is not None:
                with lock:
                    picked.append(j.job_id)

    # one slot count is global, so at most max_concurrent jobs can be RUNNING
    ts = [threading.Thread(target=grab) for _ in range(4)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert len(picked) == len(set(picked)) == 4


# --- sweep ----------------------------------------------------------------

def test_sweep_expires_after_ttl_then_drops_stub(build):
    now = [10_000.0]
    m, db, _ = build(clock=lambda: now[0])
    job, _ = m.create(JobKind.BATCH, {"count": 5})
    assert wait_for(lambda: job.status is JobStatus.DONE)
    assert m.sweep() == {"expired": 0, "removed": 0}
    now[0] += 601
    assert m.sweep()["expired"] == 1
    assert job.status is JobStatus.EXPIRED and len(job.recent_codes) == 0
    assert job.to_public_dict()["codes"] == []
    db.job_update.assert_any_call(job.job_id, "expired")
    assert m.get(job.job_id) is job            # stub still in memory
    now[0] += 3601
    assert m.sweep()["removed"] == 1
    assert m.get(job.job_id) is None


def test_sweep_does_not_touch_running_and_retries_pg_write(build):
    now = [10_000.0]
    m, db, _ = build(start=False, clock=lambda: now[0])
    queued, _ = m.create(JobKind.BATCH, {"count": 5})
    done, _ = m.create(JobKind.BATCH, {"count": 5})
    m._finish(done, JobStatus.DONE)
    now[0] += 700
    db.job_update.side_effect = DbUnavailable("down")
    m.sweep()
    assert done.status is JobStatus.EXPIRED and not done.pg_expired
    assert queued.status is JobStatus.QUEUED
    db.job_update.side_effect = None
    m.sweep()
    assert done.pg_expired
