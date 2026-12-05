"""
SQLite local buffer (NOT the source of truth).

Responsibilities:
- meta key/value (schema_version, seed_fp, instance_id, last_sync_ok, …)
- outbox_marks: marks that could not be written to Postgres (offline / degraded)
- local_leases: progress of blocks already leased from Postgres

File location: configurable (default /tmp/snils_local.db), mode 0600.
On Render free the disk is ephemeral — this is only a short-lived buffer.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

# ---------------------------------------------------------------------------
# Schema (kept in sync with sql/local_schema.sql)
# ---------------------------------------------------------------------------

_SCHEMA_SQL = """
pragma journal_mode = wal;
pragma foreign_keys = on;
pragma busy_timeout = 5000;

create table if not exists meta (
  k text primary key,
  v text not null
);
insert or ignore into meta (k, v) values ('schema_version', '1');

create table if not exists outbox_marks (
  id         integer primary key autoincrement,
  snils_body integer not null check (snils_body between 0 and 999999999),
  status     text    not null check (length(status) <= 64),
  note       text    check (length(note) <= 500),
  source     text    check (length(source) <= 64),
  attempts   integer not null default 0 check (attempts >= 0),
  next_try   text,
  created_at text    not null default (datetime('now'))
);
create index if not exists outbox_next_idx on outbox_marks (next_try, id);

-- Метки, которые Postgres отверг окончательно (не временная ошибка). Не более 1000 строк.
create table if not exists outbox_dead (
  id         integer primary key autoincrement,
  snils_body integer not null check (snils_body between 0 and 999999999),
  status     text    not null check (length(status) <= 64),
  reason     text    not null check (length(reason) <= 200),
  created_at text    not null default (datetime('now'))
);

create table if not exists local_leases (
  lease_id    integer primary key,
  kind        text    not null check (kind in ('work','reserve')),
  start_idx   integer not null check (start_idx >= 0),
  end_idx     integer not null,
  issued_upto integer not null,
  synced_upto integer not null,
  closed      integer not null default 0 check (closed in (0,1)),
  check (end_idx > start_idx),
  check (issued_upto between start_idx and end_idx),
  check (synced_upto between start_idx and issued_upto)
);

create trigger if not exists local_leases_monotonic
before update of issued_upto on local_leases
when new.issued_upto < old.issued_upto
begin
  select raise(abort, 'issued_upto cannot decrease');
end;
"""


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@dataclass(frozen=True, slots=True)
class OutboxMark:
    id: int
    snils_body: int
    status: str
    note: str | None
    source: str | None
    attempts: int
    next_try: str | None
    created_at: str


@dataclass(frozen=True, slots=True)
class LocalLease:
    lease_id: int
    kind: str                 # 'work' | 'reserve'
    start_idx: int
    end_idx: int
    issued_upto: int
    synced_upto: int
    closed: bool


class LocalStore:
    """
    Thread-safe thin wrapper around the SQLite buffer.
    One connection per thread (sqlite3 is not fully shareable across threads
    without check_same_thread=False + careful locking; we use a lock + single
    connection for simplicity and safety on free-tier).
    """

    def __init__(self, path: str | Path, *, max_outbox: int = 10_000) -> None:
        self.path = Path(path)
        self.max_outbox = max_outbox
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._open()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # umask 077 while the files are created: the main file AND its -wal / -shm
        # companions come out 0600 (they hold the same data as the main file).
        old_umask = os.umask(0o077)
        try:
            conn = sqlite3.connect(
                str(self.path),
                check_same_thread=False,   # we protect with our own lock
                isolation_level=None,      # we manage transactions explicitly
            )
            conn.row_factory = sqlite3.Row
            conn.executescript(_SCHEMA_SQL)
        finally:
            os.umask(old_umask)
        # Files that already existed (older deploys) keep their old mode: fix them.
        for suffix in ("", "-wal", "-shm"):
            try:
                os.chmod(str(self.path) + suffix, 0o600)
            except OSError:
                pass
        self._conn = conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def __enter__(self) -> "LocalStore":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    @contextmanager
    def _cursor(self) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            if self._conn is None:
                raise RuntimeError("LocalStore is closed")
            cur = self._conn.cursor()
            try:
                yield cur
            finally:
                cur.close()

    # ------------------------------------------------------------------
    # Meta
    # ------------------------------------------------------------------

    def meta_get(self, key: str, default: str | None = None) -> str | None:
        with self._cursor() as cur:
            cur.execute("select v from meta where k = ?", (key,))
            row = cur.fetchone()
            return row["v"] if row else default

    def meta_set(self, key: str, value: str) -> None:
        with self._cursor() as cur:
            cur.execute(
                "insert into meta (k, v) values (?, ?) "
                "on conflict (k) do update set v = excluded.v",
                (key, value),
            )

    def meta_get_many(self, keys: Sequence[str]) -> dict[str, str]:
        if not keys:
            return {}
        placeholders = ",".join("?" * len(keys))
        with self._cursor() as cur:
            cur.execute(
                f"select k, v from meta where k in ({placeholders})",
                tuple(keys),
            )
            return {row["k"]: row["v"] for row in cur.fetchall()}

    # ------------------------------------------------------------------
    # Outbox marks
    # ------------------------------------------------------------------

    def outbox_count(self) -> int:
        with self._cursor() as cur:
            cur.execute("select count(*) as n from outbox_marks")
            return int(cur.fetchone()["n"])

    def outbox_enqueue(
        self,
        snils_body: int,
        status: str,
        note: str | None = None,
        source: str | None = None,
        *,
        next_try: str | None = None,
    ) -> int | None:
        """
        Add a mark to the outbox.
        Returns the new row id, or None if the queue is full (caller should 503).
        """
        if not (0 <= snils_body <= 999_999_999):
            raise ValueError("snils_body out of range")
        status = (status or "")[:64]
        note = (note[:500] if note else None)
        source = (source[:64] if source else None)

        with self._cursor() as cur:
            cur.execute("select count(*) as n from outbox_marks")
            if int(cur.fetchone()["n"]) >= self.max_outbox:
                return None
            cur.execute(
                """
                insert into outbox_marks
                  (snils_body, status, note, source, next_try)
                values (?, ?, ?, ?, ?)
                """,
                (snils_body, status, note, source, next_try or _utc_now_str()),
            )
            return int(cur.lastrowid)

    def outbox_enqueue_many(
        self, items: Sequence[tuple[int, str, str | None, str | None]]
    ) -> tuple[int, int]:
        """Atomically queue as many (body, status, note, source) items as fit.

        Returns (queued, dropped). The first items win; order is kept.
        """
        for body, *_ in items:
            if not (0 <= body <= 999_999_999):
                raise ValueError("snils_body out of range")
        now = _utc_now_str()
        with self._cursor() as cur:
            cur.execute("begin immediate")
            try:
                cur.execute("select count(*) as n from outbox_marks")
                room = max(0, self.max_outbox - int(cur.fetchone()["n"]))
                take = list(items[:room])
                cur.executemany(
                    "insert into outbox_marks (snils_body, status, note, source, next_try) "
                    "values (?, ?, ?, ?, ?)",
                    [
                        (b, (s or "")[:64], (n[:500] if n else None), (src[:64] if src else None), now)
                        for b, s, n, src in take
                    ],
                )
                cur.execute("commit")
            except BaseException:
                cur.execute("rollback")
                raise
        return len(take), len(items) - len(take)

    def outbox_fetch_ready(self, limit: int = 100) -> list[OutboxMark]:
        """Marks whose next_try <= now, strictly by id.

        A mark is NOT returned while an earlier mark of the same code is still
        waiting for a later retry, so marks of one code are never reordered.
        """
        now = _utc_now_str()
        with self._cursor() as cur:
            cur.execute(
                """
                select o.id, o.snils_body, o.status, o.note, o.source,
                       o.attempts, o.next_try, o.created_at
                  from outbox_marks o
                 where (o.next_try is null or o.next_try <= ?)
                   and not exists (
                         select 1 from outbox_marks p
                          where p.snils_body = o.snils_body
                            and p.id < o.id
                            and p.next_try > ?)
                 order by o.id
                 limit ?
                """,
                (now, now, limit),
            )
            return [
                OutboxMark(
                    id=row["id"],
                    snils_body=row["snils_body"],
                    status=row["status"],
                    note=row["note"],
                    source=row["source"],
                    attempts=row["attempts"],
                    next_try=row["next_try"],
                    created_at=row["created_at"],
                )
                for row in cur.fetchall()
            ]

    def outbox_delete(self, ids: Sequence[int]) -> int:
        if not ids:
            return 0
        placeholders = ",".join("?" * len(ids))
        with self._cursor() as cur:
            cur.execute(
                f"delete from outbox_marks where id in ({placeholders})",
                tuple(ids),
            )
            return cur.rowcount

    def outbox_reschedule(
        self,
        id: int,
        *,
        attempts: int,
        next_try: str,
    ) -> None:
        with self._cursor() as cur:
            cur.execute(
                """
                update outbox_marks
                   set attempts = ?, next_try = ?
                 where id = ?
                """,
                (attempts, next_try, id),
            )

    # ------------------------------------------------------------------
    # Dead letters (marks Postgres refused for good)
    # ------------------------------------------------------------------

    DEAD_MAX = 1000

    def outbox_move_to_dead(self, outbox_id: int, reason: str) -> bool:
        """Atomically remove the mark from the outbox and keep it in outbox_dead.

        `reason` must be a short label (sqlstate / error code), never a value.
        Keeps at most DEAD_MAX rows (oldest dropped); the running total in meta
        `outbox_dead_total` is not reduced by that.
        """
        reason = (reason or "rejected")[:200]
        with self._cursor() as cur:
            cur.execute("begin immediate")
            try:
                cur.execute(
                    "select snils_body, status, created_at from outbox_marks where id = ?",
                    (outbox_id,),
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute("commit")
                    return False
                cur.execute(
                    "insert into outbox_dead (snils_body, status, reason, created_at) values (?, ?, ?, ?)",
                    (row["snils_body"], row["status"], reason, row["created_at"]),
                )
                cur.execute("delete from outbox_marks where id = ?", (outbox_id,))
                cur.execute(
                    "delete from outbox_dead where id <= "
                    "(select max(id) from outbox_dead) - ?",
                    (self.DEAD_MAX,),
                )
                cur.execute(
                    "insert into meta (k, v) values ('outbox_dead_total', '1') "
                    "on conflict (k) do update set v = cast(v as integer) + 1"
                )
                cur.execute("commit")
                return True
            except BaseException:
                cur.execute("rollback")
                raise

    def outbox_dead_count(self) -> int:
        with self._cursor() as cur:
            cur.execute("select count(*) as n from outbox_dead")
            return int(cur.fetchone()["n"])

    def outbox_dead_total(self) -> int:
        return int(self.meta_get("outbox_dead_total", "0") or 0)

    def outbox_dead_list(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._cursor() as cur:
            cur.execute(
                "select id, snils_body, status, reason, created_at "
                "from outbox_dead order by id desc limit ?",
                (limit,),
            )
            return [dict(r) for r in cur.fetchall()]

    # ------------------------------------------------------------------
    # Local leases
    # ------------------------------------------------------------------

    def lease_upsert(
        self,
        lease_id: int,
        kind: str,
        start_idx: int,
        end_idx: int,
        issued_upto: int,
        synced_upto: int | None = None,
        closed: bool = False,
    ) -> None:
        """Insert or update a lease record. issued_upto is monotonic (DB trigger)."""
        if kind not in ("work", "reserve"):
            raise ValueError("kind must be 'work' or 'reserve'")
        if synced_upto is None:
            synced_upto = start_idx
        with self._cursor() as cur:
            cur.execute(
                """
                insert into local_leases
                  (lease_id, kind, start_idx, end_idx,
                   issued_upto, synced_upto, closed)
                values (?, ?, ?, ?, ?, ?, ?)
                on conflict (lease_id) do update set
                  issued_upto = max(local_leases.issued_upto, excluded.issued_upto),
                  synced_upto = max(local_leases.synced_upto, excluded.synced_upto),
                  closed      = max(local_leases.closed, excluded.closed)
                """,
                (
                    lease_id,
                    kind,
                    start_idx,
                    end_idx,
                    issued_upto,
                    synced_upto,
                    1 if closed else 0,
                ),
            )

    def lease_advance(self, lease_id: int, issued_upto: int) -> None:
        """Monotonically raise issued_upto (trigger enforces)."""
        with self._cursor() as cur:
            cur.execute(
                """
                update local_leases
                   set issued_upto = max(issued_upto, ?)
                 where lease_id = ?
                """,
                (issued_upto, lease_id),
            )

    def lease_mark_synced(self, lease_id: int, synced_upto: int) -> None:
        with self._cursor() as cur:
            cur.execute(
                """
                update local_leases
                   set synced_upto = max(synced_upto, ?)
                 where lease_id = ?
                """,
                (synced_upto, lease_id),
            )

    def lease_close(self, lease_id: int) -> None:
        with self._cursor() as cur:
            cur.execute(
                "update local_leases set closed = 1 where lease_id = ?",
                (lease_id,),
            )

    def lease_prune(self) -> int:
        """Delete leases that are closed AND fully synced to Postgres (nothing left
        to report, never restored at startup). Returns the number of rows removed."""
        with self._cursor() as cur:
            cur.execute(
                "delete from local_leases where closed = 1 and synced_upto >= end_idx"
            )
            return cur.rowcount

    def lease_get(self, lease_id: int) -> LocalLease | None:
        with self._cursor() as cur:
            cur.execute(
                "select * from local_leases where lease_id = ?",
                (lease_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return LocalLease(
                lease_id=row["lease_id"],
                kind=row["kind"],
                start_idx=row["start_idx"],
                end_idx=row["end_idx"],
                issued_upto=row["issued_upto"],
                synced_upto=row["synced_upto"],
                closed=bool(row["closed"]),
            )

    def leases_open(self, kind: str | None = None) -> list[LocalLease]:
        """Return non-closed leases, optionally filtered by kind."""
        with self._cursor() as cur:
            if kind:
                cur.execute(
                    "select * from local_leases where closed = 0 and kind = ? order by lease_id",
                    (kind,),
                )
            else:
                cur.execute(
                    "select * from local_leases where closed = 0 order by lease_id"
                )
            return [
                LocalLease(
                    lease_id=row["lease_id"],
                    kind=row["kind"],
                    start_idx=row["start_idx"],
                    end_idx=row["end_idx"],
                    issued_upto=row["issued_upto"],
                    synced_upto=row["synced_upto"],
                    closed=bool(row["closed"]),
                )
                for row in cur.fetchall()
            ]

    def leases_needing_sync(self) -> list[LocalLease]:
        """Leases where issued_upto > synced_upto (progress not yet flushed)."""
        with self._cursor() as cur:
            cur.execute(
                """
                select * from local_leases
                 where issued_upto > synced_upto
                 order by lease_id
                """
            )
            return [
                LocalLease(
                    lease_id=row["lease_id"],
                    kind=row["kind"],
                    start_idx=row["start_idx"],
                    end_idx=row["end_idx"],
                    issued_upto=row["issued_upto"],
                    synced_upto=row["synced_upto"],
                    closed=bool(row["closed"]),
                )
                for row in cur.fetchall()
            ]

    # ------------------------------------------------------------------
    # Housekeeping
    # ------------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        with self._cursor() as cur:
            cur.execute("select count(*) as n from outbox_marks")
            outbox = int(cur.fetchone()["n"])
            cur.execute("select count(*) as n from local_leases where closed = 0")
            open_leases = int(cur.fetchone()["n"])
            cur.execute(
                "select count(*) as n from local_leases where issued_upto > synced_upto"
            )
            pending_sync = int(cur.fetchone()["n"])
        return {
            "outbox_marks": outbox,
            "outbox_dead": self.outbox_dead_count(),
            "outbox_dead_total": self.outbox_dead_total(),
            "open_leases": open_leases,
            "pending_sync": pending_sync,
            "path": str(self.path),
        }
