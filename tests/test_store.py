"""Unit tests for LocalStore (SQLite buffer)."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from app.store import LocalStore


@pytest.fixture
def store(tmp_path: Path):
    db = tmp_path / "test.db"
    s = LocalStore(db, max_outbox=5)
    yield s
    s.close()


def test_meta_roundtrip(store: LocalStore):
    assert store.meta_get("missing") is None
    assert store.meta_get("missing", "default") == "default"
    store.meta_set("seed_fp", "abc123")
    assert store.meta_get("seed_fp") == "abc123"
    store.meta_set("seed_fp", "updated")
    assert store.meta_get("seed_fp") == "updated"
    assert store.meta_get_many(["seed_fp", "nope"]) == {"seed_fp": "updated"}


def test_outbox_enqueue_and_fetch(store: LocalStore):
    assert store.outbox_count() == 0
    id1 = store.outbox_enqueue(123456789, "accepted", note="ok", source="test")
    assert id1 is not None
    assert store.outbox_count() == 1

    ready = store.outbox_fetch_ready(limit=10)
    assert len(ready) == 1
    m = ready[0]
    assert m.snils_body == 123456789
    assert m.status == "accepted"
    assert m.note == "ok"
    assert m.attempts == 0

    store.outbox_delete([m.id])
    assert store.outbox_count() == 0


def test_outbox_full_returns_none(store: LocalStore):
    for i in range(5):
        assert store.outbox_enqueue(i, "other", note=f"n{i}") is not None
    assert store.outbox_enqueue(99, "other", note="overflow") is None
    assert store.outbox_count() == 5


def test_outbox_reschedule(store: LocalStore):
    mid = store.outbox_enqueue(1, "accepted")
    assert mid is not None
    store.outbox_reschedule(mid, attempts=3, next_try="2099-01-01 00:00:00")
    # Future next_try → not ready
    assert store.outbox_fetch_ready() == []
    # Force ready by setting past
    store.outbox_reschedule(mid, attempts=3, next_try="2000-01-01 00:00:00")
    ready = store.outbox_fetch_ready()
    assert len(ready) == 1
    assert ready[0].attempts == 3


def test_lease_lifecycle(store: LocalStore):
    store.lease_upsert(
        lease_id=10,
        kind="work",
        start_idx=0,
        end_idx=1000,
        issued_upto=0,
    )
    le = store.lease_get(10)
    assert le is not None
    assert le.kind == "work"
    assert le.issued_upto == 0
    assert le.synced_upto == 0
    assert not le.closed

    store.lease_advance(10, 500)
    le = store.lease_get(10)
    assert le.issued_upto == 500

    # Monotonic: cannot go backwards (trigger)
    store.lease_advance(10, 200)  # lower value ignored by max()
    le = store.lease_get(10)
    assert le.issued_upto == 500

    store.lease_mark_synced(10, 500)
    le = store.lease_get(10)
    assert le.synced_upto == 500

    assert store.leases_needing_sync() == []

    store.lease_advance(10, 800)
    pending = store.leases_needing_sync()
    assert len(pending) == 1
    assert pending[0].issued_upto == 800

    store.lease_close(10)
    assert store.leases_open() == []
    le = store.lease_get(10)
    assert le.closed


def test_leases_open_filter(store: LocalStore):
    store.lease_upsert(1, "work", 0, 100, 0)
    store.lease_upsert(2, "reserve", 100, 200, 100)
    store.lease_upsert(3, "work", 200, 300, 200)
    store.lease_close(3)

    assert len(store.leases_open()) == 2
    assert len(store.leases_open("work")) == 1
    assert len(store.leases_open("reserve")) == 1


def test_stats(store: LocalStore):
    store.outbox_enqueue(1, "accepted")
    store.lease_upsert(1, "work", 0, 100, 50)
    s = store.stats()
    assert s["outbox_marks"] == 1
    assert s["open_leases"] == 1
    assert s["pending_sync"] == 1
    assert "path" in s


def test_context_manager(tmp_path: Path):
    db = tmp_path / "ctx.db"
    with LocalStore(db) as s:
        s.meta_set("x", "y")
        assert s.meta_get("x") == "y"
    # after close
    with pytest.raises(RuntimeError):
        s.meta_get("x")


# ---------------------------------------------------------------------------
# Block 7: outbox_dead, enqueue_many, ordering, file modes
# ---------------------------------------------------------------------------

import os
import re
from pathlib import Path


def test_enqueue_many_is_atomic_and_reports_dropped(store: LocalStore):     # max_outbox=5
    store.outbox_enqueue(1, "accepted")
    q, d = store.outbox_enqueue_many([(i, "accepted", None, None) for i in range(10, 16)])
    assert (q, d) == (4, 2)
    assert store.outbox_count() == 5
    assert [m.snils_body for m in store.outbox_fetch_ready(10)] == [1, 10, 11, 12, 13]   # first win, order kept


def test_enqueue_many_rejects_bad_body_without_partial_insert(store: LocalStore):
    with pytest.raises(ValueError):
        store.outbox_enqueue_many([(1, "accepted", None, None), (10**9, "accepted", None, None)])
    assert store.outbox_count() == 0


def test_move_to_dead_removes_from_outbox_and_counts(store: LocalStore):
    mid = store.outbox_enqueue(7, "other", note="x")
    assert store.outbox_move_to_dead(mid, "note_required") is True
    assert store.outbox_count() == 0
    dead = store.outbox_dead_list()
    assert len(dead) == 1 and dead[0]["snils_body"] == 7 and dead[0]["reason"] == "note_required"
    assert store.outbox_move_to_dead(mid, "again") is False        # already gone
    s = store.stats()
    assert s["outbox_dead"] == 1 and s["outbox_dead_total"] == 1


def test_dead_letters_capped_at_1000_total_keeps_counting(tmp_path: Path):
    s = LocalStore(tmp_path / "d.db", max_outbox=5000)
    try:
        for i in range(1005):
            s.outbox_move_to_dead(s.outbox_enqueue(i, "other", note="n"), "r")
        assert s.outbox_dead_count() == 1000
        assert s.outbox_dead_total() == 1005
        assert s.outbox_dead_list(1)[0]["snils_body"] == 1004      # newest kept
    finally:
        s.close()


def test_fetch_ready_is_by_id_and_holds_back_later_marks_of_a_waiting_code(store: LocalStore):
    a = store.outbox_enqueue(5, "accepted")
    b = store.outbox_enqueue(6, "accepted")
    c = store.outbox_enqueue(5, "other", note="later mark of code 5")
    store.outbox_reschedule(a, attempts=1, next_try="2099-01-01 00:00:00")
    ready = [m.id for m in store.outbox_fetch_ready(10)]
    assert ready == [b]                      # c waits for a: per-code order is kept
    store.outbox_reschedule(a, attempts=1, next_try="2000-01-01 00:00:00")
    assert [m.id for m in store.outbox_fetch_ready(10)] == [a, b, c]


def test_files_including_wal_and_shm_are_0600(tmp_path: Path):
    old = os.umask(0o022)                    # a permissive process umask must not matter
    try:
        s = LocalStore(tmp_path / "p.db")
        s.outbox_enqueue(1, "accepted")      # touches the WAL
        try:
            for suffix in ("", "-wal", "-shm"):
                f = Path(str(tmp_path / "p.db") + suffix)
                assert f.exists(), suffix
                assert (f.stat().st_mode & 0o777) == 0o600, suffix
        finally:
            s.close()
    finally:
        os.umask(old)


def test_process_umask_is_restored_after_open(tmp_path: Path):
    old = os.umask(0o022)
    try:
        LocalStore(tmp_path / "u.db").close()
        assert os.umask(0o022) == 0o022
    finally:
        os.umask(old)


def _create_tables(sql: str) -> dict[str, list[str]]:
    out = {}
    for m in re.finditer(r"create table if not exists (\w+) \((.*?)\n\);", sql, re.S):
        cols = []
        for line in m.group(2).splitlines():
            line = re.sub(r"--.*", "", line).strip().rstrip(",")
            if line:
                cols.append(re.sub(r"\s+", " ", line))
        out[m.group(1)] = cols
    return out


def test_store_schema_matches_sql_local_schema():
    import app.store as S
    file_sql = (Path(S.__file__).resolve().parent.parent / "sql" / "local_schema.sql").read_text()
    a, b = _create_tables(S._SCHEMA_SQL), _create_tables(file_sql)
    assert set(a) == set(b) and "outbox_dead" in a
    for t in a:
        assert a[t] == b[t], t
