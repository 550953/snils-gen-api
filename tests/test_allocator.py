"""Unit tests for Allocator (mocked DB / real LocalStore + Permutation)."""

from __future__ import annotations

import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator, ActiveLease
from app.db import Database, DbState, LeaseResult
from app.permutation import Permutation
from app.store import LocalStore


@pytest.fixture
def perm() -> Permutation:
    return Permutation(b"test-seed", domain_size=10_000, rounds=6)


@pytest.fixture
def store(tmp_path: Path) -> LocalStore:
    s = LocalStore(tmp_path / "a.db")
    yield s
    s.close()


def _mock_db(online: bool = True) -> MagicMock:
    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE if online else DbState.OFFLINE
    return db


def test_issue_basic(perm, store):
    db = _mock_db()
    # First lease_block call returns a block
    db.lease_block.return_value = LeaseResult(
        lease_id=1, start=0, end=100, domain_size=10_000, domain_offset=0
    )
    alloc = Allocator(db, store, perm, instance_id="t1", work_size=100)

    r = alloc.issue_one()
    assert r is not None
    assert 0 <= r.body < 10_000
    assert r.lease_id == 1
    assert r.index == 0

    # Second call advances
    r2 = alloc.issue_one()
    assert r2 is not None
    assert r2.index == 1
    assert r2.body != r.body  # different indices → different bodies


def test_exclusion_skip(perm, store):
    db = _mock_db()
    db.lease_block.return_value = LeaseResult(
        lease_id=1, start=0, end=50, domain_size=10_000, domain_offset=0
    )
    alloc = Allocator(db, store, perm, instance_id="t1", work_size=50)

    # Pre-compute body for index 0 and mark it excluded
    body0 = perm.permute(0)
    alloc.set_exclusions([body0])

    r = alloc.issue_one()
    assert r is not None
    # Should have skipped index 0
    assert r.index == 1
    assert r.body != body0


def test_offline_uses_reserve(perm, store):
    db = _mock_db(online=True)
    # First call (reserve) succeeds
    db.lease_block.side_effect = [
        LeaseResult(lease_id=10, start=0, end=20, domain_size=10_000, domain_offset=0),
    ]
    alloc = Allocator(db, store, perm, instance_id="t1", reserve_size=20)
    assert alloc.ensure_reserve_lease()
    assert alloc._reserve is not None

    # Now go offline — work lease requests will fail / not be called usefully
    db.state = DbState.OFFLINE
    db.lease_block.side_effect = Exception("offline")

    r = alloc.issue_one()
    assert r is not None
    assert r.lease_id == 10  # came from reserve


def test_restore_from_store(perm, store):
    store.lease_upsert(5, "work", 100, 200, 150)
    db = _mock_db()
    alloc = Allocator(db, store, perm, instance_id="t1")
    alloc.restore_from_store()
    assert alloc._work is not None
    assert alloc._work.lease_id == 5
    assert alloc._work.next_idx == 150


def test_status(perm, store):
    db = _mock_db()
    db.lease_block.return_value = LeaseResult(
        lease_id=1, start=0, end=100, domain_size=10_000, domain_offset=0
    )
    alloc = Allocator(db, store, perm, instance_id="t1")
    alloc.ensure_work_lease()
    st = alloc.status()
    assert st["work"]["lease_id"] == 1
    assert st["work"]["remaining"] == 100
    assert st["db_state"] == "online"
