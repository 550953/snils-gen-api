"""Block 10.4: end-to-end behaviour across allocator, jobs and API handlers.

Real Allocator + real JobManager + real SQLite store; Postgres is a small in-memory
fake that hands out disjoint index ranges (same idea as tests/test_lease_flow.py).
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator
from app.db import Database, DbState, DbUnavailable, LeaseResult
from app.jobs import JobKind, JobManager, JobStatus
from app.permutation import Permutation
from app.store import LocalStore
from tests.fastapi_stub import load_api

api = load_api()

SIZE, OFFSET = 20_000, 1_001_999


class FakePg:
    def __init__(self, size: int = SIZE) -> None:
        self.size, self.next = size, 0
        self.lock = threading.Lock()
        self.ranges: list[tuple[int, int]] = []
        self.state = DbState.ONLINE
        self.fail: Exception | None = None

    def lease_block(self, instance_id, size, kind="work"):
        if self.fail:
            raise self.fail
        with self.lock:
            if self.next >= self.size:
                return None
            start, end = self.next, min(self.next + size, self.size)
            self.next = end
            self.ranges.append((start, end))
            return LeaseResult(len(self.ranges), start, end, self.size, OFFSET)


def _wait(cond, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.02)
    return cond()


def _done(job) -> bool:
    return job.status in (JobStatus.DONE, JobStatus.FAILED, JobStatus.STOPPED)


@pytest.fixture
def perm() -> Permutation:
    return Permutation(b"int-seed", domain_size=SIZE, domain_offset=OFFSET, rounds=6)


@pytest.fixture
def world(tmp_path: Path, perm):
    stores: list[LocalStore] = []
    managers: list[JobManager] = []

    def instance(pg, name, *, clock=time.time, work=100, reserve=50):
        st = LocalStore(tmp_path / f"{name}.db")
        stores.append(st)
        al = Allocator(pg, st, perm, instance_id=name, work_size=work, reserve_size=reserve, clock=clock)
        seen: list[int] = []
        db = MagicMock(spec=Database)
        db.create_job.return_value = {"result": "created", "job_id": None}
        jm = JobManager(db, al, on_code=lambda r: seen.append(r.body))
        jm.start()
        managers.append(jm)
        return al, jm, seen, db

    yield instance
    for m in managers:
        m.stop()
    for s in stores:
        s.close()


def test_two_instances_running_jobs_together_never_overlap(world, perm):
    pg = FakePg()
    _, jm_a, seen_a, _ = world(pg, "a")
    _, jm_b, seen_b, _ = world(pg, "b")
    ja, _ = jm_a.create(JobKind.BATCH, {"count": 1500})
    jb, _ = jm_b.create(JobKind.BATCH, {"count": 1500})
    assert _wait(lambda: _done(ja) and _done(jb))
    assert ja.status is JobStatus.DONE and jb.status is JobStatus.DONE
    both = seen_a + seen_b
    assert len(both) == 3000 and len(set(both)) == 3000
    assert all(OFFSET <= b < OFFSET + SIZE for b in both)
    ranges = sorted(pg.ranges)
    assert all(ranges[i][1] <= ranges[i + 1][0] for i in range(len(ranges) - 1))


def test_database_down_runs_on_reserve_then_job_fails_cleanly_and_recovers(world):
    pg = FakePg()
    now = [1000.0]
    al, jm, seen, _ = world(pg, "a", clock=lambda: now[0], work=100, reserve=50)
    assert al.ensure_reserve_lease()
    pg.fail = DbUnavailable("down")                    # Postgres drops: no new blocks at all

    job, _ = jm.create(JobKind.BATCH, {"count": 80})
    assert _wait(lambda: _done(job))
    # only the 50 reserved codes could be issued; then the job stops with a fixed message
    assert job.status is JobStatus.FAILED and job.error == "no codes available"
    assert job.generated == 50 and len(set(seen)) == 50

    pg.fail = None                                     # Postgres is back; backoff window passes
    now[0] += 60
    job2, _ = jm.create(JobKind.BATCH, {"count": 30})
    assert _wait(lambda: _done(job2))
    assert job2.status is JobStatus.DONE
    assert len(set(seen)) == 80                        # nothing issued twice across the outage


def test_idempotent_post_survives_database_failure(world, perm):
    pg = FakePg()
    al, jm, _, db = world(pg, "a")
    db.create_job.side_effect = DbUnavailable("down")  # Postgres down for every create
    db.get_job.side_effect = DbUnavailable("down")
    req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(jobs=jm, shutting_down=False)))
    body = api.CreateJobBody(kind="batch", count=5)
    first = api.create_job(body, req, idempotency_key="k-1")
    again = api.create_job(body, req, idempotency_key="k-1")
    assert first["result"] == "created" and again["result"] == "replayed"
    assert first["job_id"] == again["job_id"]          # same job, no second one started
    with pytest.raises(Exception) as e:
        api.create_job(api.CreateJobBody(kind="batch", count=6), req, idempotency_key="k-1")
    assert (e.value.status_code, e.value.detail["error"]) == (409, "idempotency_conflict")
