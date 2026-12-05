"""Block 4: lease flow, locking, closing, skip counting, verification gate."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator
from app.db import Database, DbState, DbUnavailable, LeaseResult
from app.permutation import Permutation
from app.store import LocalStore
from app.syncer import Syncer

DOMAIN = 20_000


def body_of(perm: Permutation, idx: int) -> int:
    return perm.domain_offset + perm.permute(idx)


class FakePg:
    """Shared fake Postgres: hands out disjoint ranges from one counter."""

    def __init__(self, size: int = DOMAIN) -> None:
        self.size = size
        self.next = 0
        self.lock = threading.Lock()
        self.leases: list[tuple[int, int, int, str]] = []
        self.state = DbState.ONLINE
        self.calls = 0
        self.fail: Exception | None = None
        self.hook = None  # called inside lease_block (to simulate a hang)

    def lease_block(self, instance_id, size, kind="work"):
        self.calls += 1
        if self.hook:
            self.hook()
        if self.fail:
            raise self.fail
        with self.lock:
            if self.next >= self.size:
                return None
            start, end = self.next, min(self.next + size, self.size)
            self.next = end
            lid = len(self.leases) + 1
            self.leases.append((lid, start, end, kind))
            return LeaseResult(lid, start, end, self.size, 0)


@pytest.fixture
def perm() -> Permutation:
    return Permutation(b"flow-seed", domain_size=DOMAIN, rounds=6)


@pytest.fixture
def mk(tmp_path: Path, perm):
    stores: list[LocalStore] = []

    def make(db, name="a", **kw):
        st = LocalStore(tmp_path / f"{name}.db")
        stores.append(st)
        kw.setdefault("work_size", 100)
        kw.setdefault("reserve_size", 50)
        return Allocator(db, st, perm, instance_id=name, **kw), st

    yield make
    for s in stores:
        s.close()


def test_two_allocators_never_issue_duplicates(mk):
    pg = FakePg()
    a, _ = mk(pg, "a")
    b, _ = mk(pg, "b")
    out: dict[str, list[int]] = {"a": [], "b": []}

    def run(name, al):
        for _ in range(3000):
            r = al.issue_one()
            assert r is not None
            out[name].append(r.body)

    ts = [threading.Thread(target=run, args=(n, al)) for n, al in (("a", a), ("b", b))]
    [t.start() for t in ts]
    [t.join() for t in ts]
    allb = out["a"] + out["b"]
    assert len(allb) == 6000 and len(set(allb)) == 6000
    ranges = sorted((s, e) for _, s, e, _ in pg.leases)
    assert all(ranges[i][1] <= ranges[i + 1][0] for i in range(len(ranges) - 1))


def test_status_answers_immediately_while_lease_block_hangs(mk):
    pg = FakePg()
    entered, release = threading.Event(), threading.Event()

    def hook():
        entered.set()
        release.wait(5)

    pg.hook = hook
    al, _ = mk(pg)
    t = threading.Thread(target=al.issue_one)
    t.start()
    assert entered.wait(2)
    t0 = time.monotonic()
    st = al.status()
    assert time.monotonic() - t0 < 0.3
    assert st["work"] is None
    release.set()
    t.join(5)


def test_follower_waits_for_leader_instead_of_burning_reserve(mk):
    pg = FakePg()
    al, _ = mk(pg)
    assert al.ensure_reserve_lease()            # reserve present
    entered, release = threading.Event(), threading.Event()
    state = {"n": 0}

    def hook():
        state["n"] += 1
        entered.set()
        release.wait(5)

    pg.hook = hook
    res: dict[str, object] = {}
    t1 = threading.Thread(target=lambda: res.__setitem__("lead", al.issue_one()))
    t1.start()
    assert entered.wait(2)
    t2 = threading.Thread(target=lambda: res.__setitem__("follow", al.issue_one()))
    t2.start()
    time.sleep(0.2)
    release.set()
    t1.join(5)
    t2.join(5)
    assert res["lead"].lease_id == res["follow"].lease_id != 1   # both from the new WORK lease
    assert state["n"] == 1                                         # a single lease_block call
    assert al.status()["reserve"]["remaining"] == 50               # reserve untouched


def test_db_unavailable_goes_to_reserve_without_waiting_and_backs_off(mk):
    pg = FakePg()
    now = [100.0]
    al, _ = mk(pg, clock=lambda: now[0])
    assert al.ensure_reserve_lease()
    pg.fail = DbUnavailable("down")
    calls0 = pg.calls
    r = al.issue_one()
    assert r is not None and r.lease_id == 1          # reserve
    assert pg.calls == calls0 + 1
    for _ in range(5):
        assert al.issue_one() is not None
    assert pg.calls == calls0 + 1                     # no hammering within the retry window
    now[0] += 6
    pg.fail = None
    r = al.issue_one()
    assert r is not None and r.lease_id == 2          # new work lease after the backoff


def test_domain_exhausted_is_not_polled_every_call(mk):
    pg = FakePg(size=100)
    now = [0.0]
    al, _ = mk(pg, clock=lambda: now[0], work_size=100)
    got = 0
    while al.issue_one() is not None:                 # last call probes the DB once
        got += 1
    assert got == 100
    calls = pg.calls
    for _ in range(20):
        assert al.issue_one() is None
    assert pg.calls == calls                          # no polling inside the 60 s window
    now[0] += 61
    assert al.issue_one() is None
    assert pg.calls == calls + 1                      # exactly one new probe after it


def test_exhausted_block_is_closed_synced_and_pruned(mk):
    pg = FakePg()
    al, store = mk(pg, work_size=10)
    for _ in range(10):
        assert al.issue_one() is not None
    le = store.lease_get(1)
    assert le is not None and le.closed and le.issued_upto == le.end_idx

    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE
    db.lease_progress.return_value = 1
    sy = Syncer(db, store, al, flush_interval_sec=0)
    out = sy.flush_progress()
    ids, uptos, closes = db.lease_progress.call_args[0]
    assert ids == [1] and uptos == [10] and closes == [True]       # do_close sent
    assert out["pruned"] == 1
    assert store.lease_get(1) is None                              # removed from local_leases


def test_closed_fully_synced_lease_is_not_restored(mk):
    pg = FakePg()
    al, store = mk(pg, work_size=10)
    for _ in range(10):
        al.issue_one()
    store.lease_mark_synced(1, 10)
    store.lease_prune()
    al2 = Allocator(pg, store, al._perm, instance_id="a2", work_size=10)
    al2.restore_from_store()
    assert al2._work is None


def test_fully_issued_but_unclosed_row_is_closed_on_restore(mk):
    pg = FakePg()
    al, store = mk(pg)
    store.lease_upsert(7, "work", 0, 10, 10)          # old data: full but closed=0
    al.restore_from_store()
    assert al._work is None and store.lease_get(7).closed


def test_skipped_counter_matches_excluded_indices(mk, perm):
    pg = FakePg()
    al, store = mk(pg, work_size=100)
    excluded_idx = [3, 4, 5, 20, 99]
    al.set_exclusions([body_of(perm, i) for i in excluded_idx])
    skipped_sum, issued = 0, []
    for _ in range(95):                                # indices 0..98 minus 4 excluded
        r = al.issue_one()
        assert r is not None
        skipped_sum += r.skipped
        issued.append(r.index)
    assert set(issued).isdisjoint(excluded_idx)
    assert skipped_sum == 4                            # idx 99 not consumed yet
    assert al.status()["skipped_excluded_total"] == 4
    assert 6 in issued                                 # 6 follows the 3,4,5 gap

    r = al.issue_one()                                 # consumes idx 99, moves to lease 2
    assert r is not None and r.lease_id == 2 and r.index == 100
    assert al.status()["skipped_excluded_total"] == 5


def test_trailing_exclusions_are_counted_and_lease_closes(mk, perm):
    pg = FakePg()
    al, store = mk(pg, work_size=10)
    al.set_exclusions([body_of(perm, i) for i in (8, 9)])
    for _ in range(8):
        assert al.issue_one().index < 8
    # indices 8, 9 are excluded: the next call consumes them and moves on
    r = al.issue_one()
    assert r is not None and r.lease_id == 2           # next work lease
    assert al.status()["skipped_excluded_total"] == 2
    assert store.lease_get(1).closed


def test_gate_blocks_new_leases_until_verified(mk):
    pg = FakePg()
    al, store = mk(pg, verified=False)
    assert al.issue_one() is None and pg.calls == 0     # no verifier: stays closed
    store.lease_upsert(9, "work", 500, 520, 500)        # restored block is usable
    al.restore_from_store()
    r = al.issue_one()
    assert r is not None and r.lease_id == 9
    assert pg.calls == 0


def test_gate_verifier_ok_opens_and_mismatch_keeps_closed(mk):
    pg = FakePg()
    ok = {"v": False}
    al, _ = mk(pg, verified=False, verifier=lambda: ok["v"])
    assert al.issue_one() is None and pg.calls == 0
    ok["v"] = True
    assert al.issue_one() is not None and al.verified

    pg2 = FakePg()

    def boom():
        raise RuntimeError("state mismatch")

    al2, _ = mk(pg2, "b", verified=False, verifier=boom)
    assert al2.issue_one() is None and pg2.calls == 0 and not al2.verified
