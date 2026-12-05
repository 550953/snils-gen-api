"""Unit tests for Governor."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from app.governor import Governor, _rss_mb
from app.jobs import JobManager
from app.syncer import Syncer


def test_rss_readable():
    # Just ensure it doesn't crash and returns a non-negative number
    assert _rss_mb() >= 0


def test_check_ok_level():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 0
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    syncer.force_flush.return_value = {}

    gov = Governor(jobs, syncer, ceiling_mb=1000, flush_pct=50, pause_pct=75, stop_pct=85)
    with patch("app.governor._rss_mb", return_value=100.0):  # 10 %
        st = gov.check()
    assert st.level == "ok"
    assert not gov.paused


def test_check_flush_level():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 2
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    syncer.force_flush.return_value = {"progress": {"flushed": 1}}

    gov = Governor(jobs, syncer, ceiling_mb=200, flush_pct=50, pause_pct=75, stop_pct=85)
    with patch("app.governor._rss_mb", return_value=120.0):  # 60 %
        st = gov.check()
    assert st.level == "flush"
    assert "flush" in st.actions
    syncer.force_flush.assert_called()


def test_check_pause_level():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 0
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    syncer.force_flush.return_value = {}

    gov = Governor(jobs, syncer, ceiling_mb=200, flush_pct=50, pause_pct=75, stop_pct=85)
    with patch("app.governor._rss_mb", return_value=160.0):  # 80 %
        st = gov.check()
    assert st.level == "pause"
    assert gov.paused
    assert "pause" in st.actions


# ---------------------------------------------------------------------------
# Block 6
# ---------------------------------------------------------------------------

import ast
import itertools
import time
import uuid
from pathlib import Path

from app.allocator import Allocator, IssueResult
from app.db import Database
from app.jobs import Job, JobKind, JobStatus


def _job(age: float, status=JobStatus.RUNNING, codes=()):
    j = Job(job_id=uuid.uuid4(), kind=JobKind.RUN, params={}, status=status,
            created_at=time.time() - age)
    j.recent_codes.extend(codes)
    return j


def _gov(jobs, syncer, **kw):
    kw.setdefault("ceiling_mb", 200)
    return Governor(jobs, syncer, flush_pct=50, pause_pct=75, stop_pct=85, **kw)


def test_stop_level_stops_oldest_running_with_ram_pressure_and_orders_actions():
    old, new = _job(100), _job(10)
    queued = _job(500, status=JobStatus.QUEUED)
    done = _job(50, status=JobStatus.DONE, codes=[1, 2, 3])
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = [new, queued, old]
    jobs._jobs = {done.job_id: done}
    syncer = MagicMock(spec=Syncer)

    gov = _gov(jobs, syncer)
    with patch("app.governor._rss_mb", return_value=180.0):          # 90 %
        st = gov.check()

    assert st.level == "stop" and gov.paused
    jobs.request_stop.assert_called_once_with(old, "ram_pressure")   # oldest RUNNING only
    kinds = [a.split(":")[0] for a in st.actions]
    assert kinds == ["stop_job", "pause", "evict_codes", "flush"]    # required order
    assert len(done.recent_codes) == 0


def test_pause_level_order_has_no_stop():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = [_job(10)]
    done = _job(50, status=JobStatus.DONE, codes=[1])
    jobs._jobs = {done.job_id: done}
    gov = _gov(jobs, MagicMock(spec=Syncer))
    with patch("app.governor._rss_mb", return_value=160.0):          # 80 %
        st = gov.check()
    assert [a.split(":")[0] for a in st.actions] == ["pause", "evict_codes", "flush"]
    jobs.request_stop.assert_not_called()


def test_flush_level_resumes_and_flushes_and_purges():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 1
    jobs._jobs = {}
    gov = _gov(jobs, MagicMock(spec=Syncer))
    gov._paused = True
    with patch("app.governor._rss_mb", return_value=120.0):          # 60 %
        st = gov.check()
    assert not gov.paused
    assert st.actions == ["resume", "flush", "purge_jobs:1"]


def test_flush_at_most_once_per_60s():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 0
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    now = [1000.0]
    gov = _gov(jobs, syncer, clock=lambda: now[0])
    with patch("app.governor._rss_mb", return_value=120.0):          # 60 %
        gov.check()
        assert syncer.force_flush.call_count == 1
        now[0] += 30
        gov.check()
        gov.check()
        assert syncer.force_flush.call_count == 1                    # still inside 60 s
        now[0] += 31
        gov.check()
        assert syncer.force_flush.call_count == 2


def test_flush_limit_also_applies_at_pause_and_stop_levels():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    now = [0.0]
    gov = _gov(jobs, syncer, clock=lambda: now[0])
    with patch("app.governor._rss_mb", return_value=180.0):
        for _ in range(5):
            gov.check()
            now[0] += 5
    assert syncer.force_flush.call_count == 1


def test_flush_error_does_not_break_check_and_waits_for_the_interval():
    jobs = MagicMock(spec=JobManager)
    jobs.list_active.return_value = []
    jobs.purge_finished.return_value = 0
    jobs._jobs = {}
    syncer = MagicMock(spec=Syncer)
    syncer.force_flush.side_effect = RuntimeError("boom 123456789")
    now = [0.0]
    gov = _gov(jobs, syncer, clock=lambda: now[0])
    with patch("app.governor._rss_mb", return_value=120.0):
        st = gov.check()
        assert "flush_error" in st.actions
        gov.check()
    assert syncer.force_flush.call_count == 1                        # no hammering after an error


def _fake_alloc():
    alloc = MagicMock(spec=Allocator)
    counter = itertools.count(1)

    def one():
        i = next(counter)
        return IssueResult(body=i, index=i, lease_id=1)

    alloc.issue_one.side_effect = one
    alloc.issue_many.side_effect = lambda n: [one() for _ in range(n)]
    return alloc


def _wait(cond, timeout=3.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.02)
    return cond()


def test_governor_stop_with_real_jobmanager_keeps_ram_pressure():
    db = MagicMock(spec=Database)
    db.create_job.return_value = {"result": "created", "job_id": None}
    jm = JobManager(db, _fake_alloc(), max_concurrent=2, max_run_sec=5)
    jm.start()
    try:
        job, _ = jm.create(JobKind.RUN, {"duration_sec": 5, "rate": 100})
        assert _wait(lambda: job.generated > 0)
        gov = _gov(jm, MagicMock(spec=Syncer))
        with patch("app.governor._rss_mb", return_value=190.0):
            gov.check()
        assert _wait(lambda: job.status is JobStatus.STOPPED)
        assert job.stop_reason == "ram_pressure"
        assert job.error == "stopped: ram_pressure"
        assert db.job_update.call_args.kwargs["error"] == "stopped: ram_pressure"
    finally:
        jm.stop()


def test_pause_blocks_jobs_and_resume_continues():
    db = MagicMock(spec=Database)
    db.create_job.return_value = {"result": "created", "job_id": None}
    jm = JobManager(db, _fake_alloc(), max_concurrent=1, max_run_sec=5)
    syncer = MagicMock(spec=Syncer)
    gov = _gov(jm, syncer)
    jm.set_pause_check(gov.is_paused)
    jm.start()
    try:
        with patch("app.governor._rss_mb", return_value=160.0):      # 80 % -> pause
            gov.check()
        assert gov.is_paused()
        job, _ = jm.create(JobKind.BATCH, {"count": 20})
        time.sleep(0.8)
        assert job.generated == 0
        with patch("app.governor._rss_mb", return_value=20.0):       # 10 % -> resume
            gov.check()
        assert not gov.is_paused()
        assert _wait(lambda: job.status is JobStatus.DONE)
        assert job.generated == 20
    finally:
        jm.stop()


def test_default_ceiling_is_512():
    gov = Governor(MagicMock(spec=JobManager), MagicMock(spec=Syncer))
    assert gov._ceiling == 512.0


def test_background_loop_does_not_call_governor_check():
    """main.py cannot be imported without fastapi: check its source (ast)."""
    src = (Path(__file__).resolve().parent.parent / "app" / "main.py").read_text()
    tree = ast.parse(src)
    bg = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_Background")
    called = {
        n.func.attr for n in ast.walk(bg)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
    }
    assert "check" not in called and "tick" in called
    init = next(n for n in bg.body if isinstance(n, ast.FunctionDef) and n.name == "__init__")
    assert "governor" not in [a.arg for a in init.args.args]
