"""
Postgres access layer.

Rules:
- Application role (snils_app) has only SELECT on tables + EXECUTE on functions.
- All writes go through SECURITY DEFINER functions (snils.*).
- Never issue INSERT/UPDATE/DELETE against tables directly.
- Connection via Supabase pooler (session mode, port 5432, sslmode=require).
- _execute makes exactly ONE attempt and never sleeps. A connection error marks
  the database DEGRADED and raises DbUnavailable; SQL-level errors (RAISE
  EXCEPTION, DataError, ...) propagate unchanged and do NOT change the state.
- The retry ladder (1..180 s + jitter) lives in recover(), called only from the
  background syncer thread. After exhaustion: OFFLINE, one probe per minute.
"""

from __future__ import annotations

import logging
import random
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Iterator, Sequence

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.config import Settings

log = logging.getLogger(__name__)

# Retry ladder (seconds) from the project decisions
_RETRY_DELAYS: tuple[float, ...] = (1, 2, 5, 15, 30, 60, 120, 180, 180)
_JITTER = 0.15  # ±15 %


class DbState(str, Enum):
    ONLINE = "online"
    DEGRADED = "degraded"   # connection problem seen, recover() ladder pending/running
    OFFLINE = "offline"     # ladder exhausted, one probe per minute


class DbUnavailable(RuntimeError):
    """Connection-level failure (or database is OFFLINE). Callers fall back to
    local buffers / reserve. Messages never contain DSN or host names."""


@dataclass(frozen=True, slots=True)
class LeaseResult:
    lease_id: int
    start: int
    end: int
    domain_size: int
    domain_offset: int


@dataclass(frozen=True, slots=True)
class GeneratorState:
    next_index: int
    domain_size: int
    domain_offset: int
    seed_fp: str
    feistel_rounds: int


class Database:
    """
    Thin, retrying façade over the snils.* functions.
    Thread-safe. One pool per process.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._pool: ConnectionPool | None = None
        self._state = DbState.ONLINE
        self._state_lock = threading.Lock()
        self._recover_lock = threading.Lock()
        self._last_probe = float("-inf")
        self._probe_interval = 60.0  # seconds
        self._sleep = time.sleep      # replaced in tests

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def open(self) -> None:
        """Never blocks longer than ~connect timeout and never raises on
        connection problems: on failure the state becomes OFFLINE."""
        if self._pool is not None:
            return
        st = self._settings
        # Small pool: the role allows 5 connections, two instances overlap on deploy
        self._pool = ConnectionPool(
            conninfo=st.database_url_str,
            min_size=1,
            max_size=getattr(st, "db_pool_max", 2),
            timeout=5,
            kwargs={
                "row_factory": dict_row,
                "autocommit": True,          # functions are self-contained
                "prepare_threshold": 5,
                "connect_timeout": getattr(st, "db_connect_timeout", 5),
            },
            check=ConnectionPool.check_connection,
            open=False,
        )
        self._pool.open(wait=False)
        if self._probe():
            log.info("db pool opened")
        else:
            self._last_probe = time.monotonic()
            self._set_state(DbState.OFFLINE)
            log.warning("db not reachable at startup — OFFLINE, will probe every %ds",
                        int(self._probe_interval))

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None
            log.info("db pool closed")

    @property
    def state(self) -> DbState:
        with self._state_lock:
            return self._state

    def _set_state(self, new: DbState) -> None:
        with self._state_lock:
            if self._state != new:
                log.warning("db state %s → %s", self._state.value, new.value)
                self._state = new

    # ------------------------------------------------------------------
    # Low-level execute: ONE attempt, no sleeping
    # ------------------------------------------------------------------

    @staticmethod
    def _is_transient_sql(exc: BaseException) -> bool:
        """Server is alive but this statement was cancelled / lock busy."""
        return isinstance(exc, (psycopg.errors.QueryCanceled,
                                psycopg.errors.LockNotAvailable))

    @classmethod
    def _is_connection_error(cls, exc: BaseException) -> bool:
        if cls._is_transient_sql(exc):
            return False
        # psycopg_pool's own errors (PoolTimeout, PoolClosed, TooManyRequests) are
        # subclasses of psycopg.OperationalError; psycopg_pool has no "PoolError".
        return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError))

    def _delay(self, attempt: int) -> float:
        base = _RETRY_DELAYS[min(attempt, len(_RETRY_DELAYS) - 1)]
        jitter = base * _JITTER * (2 * random.random() - 1)
        return max(0.1, base + jitter)

    @contextmanager
    def _connection(self) -> Iterator[psycopg.Connection]:
        if self._pool is None:
            raise DbUnavailable("database pool is not open")
        with self._pool.connection() as conn:
            yield conn

    def _run(self, sql: str, params: Sequence[Any] | None, fetch: str) -> Any:
        """One raw attempt, no state handling."""
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                if fetch == "one":
                    return cur.fetchone()
                if fetch == "all":
                    return cur.fetchall()
                if fetch == "val":
                    r = cur.fetchone()
                    return next(iter(r.values())) if r else None
                return None

    def _execute(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        fetch: str = "none",  # none | one | all | val
    ) -> Any:
        """
        One attempt. Connection error: ONLINE -> DEGRADED + DbUnavailable.
        SQL-level error: re-raised as is, state unchanged.
        OFFLINE: DbUnavailable immediately, no SQL is sent.
        QueryCanceled / LockNotAvailable: a single retry after 1-2 s.
        """
        if self.state is DbState.OFFLINE:
            raise DbUnavailable("database is OFFLINE")
        retried = False
        while True:
            try:
                row = self._run(sql, params, fetch)
            except Exception as exc:
                if self._is_transient_sql(exc) and not retried:
                    retried = True
                    self._sleep(1.0 + random.random())
                    continue
                if self._is_connection_error(exc) or isinstance(exc, DbUnavailable):
                    if self.state is DbState.ONLINE:
                        self._set_state(DbState.DEGRADED)
                    log.warning("db connection error: %s", type(exc).__name__)
                    if isinstance(exc, DbUnavailable):
                        raise
                    raise DbUnavailable(f"database unavailable ({type(exc).__name__})") from exc
                raise  # SQL-level error: the database itself is fine
            if self.state is DbState.DEGRADED:
                self._set_state(DbState.ONLINE)
            return row

    # ------------------------------------------------------------------
    # Recovery (called from the background thread only)
    # ------------------------------------------------------------------

    def _probe(self) -> bool:
        try:
            self._run("SELECT 1", None, "val")
            return True
        except Exception as exc:
            log.warning("db probe failed: %s", type(exc).__name__)
            return False

    def probe_if_due(self) -> bool:
        """Single probe, at most once per probe interval. True when ONLINE."""
        if self.state is DbState.ONLINE:
            return True
        now = time.monotonic()
        if now - self._last_probe < self._probe_interval:
            return False
        self._last_probe = now
        if self._probe():
            self._set_state(DbState.ONLINE)
            return True
        return False

    def recover(self, stop: threading.Event | None = None) -> bool:
        """
        ONLINE: True. OFFLINE: one probe per minute (probe_if_due).
        DEGRADED: ladder of probes with delays 1,2,5,15,30,60,120,180,180 s
        (jitter ±15%): success on any step -> ONLINE, exhausted -> OFFLINE.
        Blocks for up to ~10 minutes: call from a dedicated thread only.
        """
        state = self.state
        if state is DbState.ONLINE:
            return True
        if state is DbState.OFFLINE:
            return self.probe_if_due()
        if not self._recover_lock.acquire(blocking=False):
            return False  # another thread is already running the ladder
        try:
            for attempt in range(len(_RETRY_DELAYS) + 1):
                if self._probe():
                    self._set_state(DbState.ONLINE)
                    return True
                if attempt >= len(_RETRY_DELAYS):
                    break
                delay = self._delay(attempt)
                log.warning("db recover attempt %d/%d failed, next in %.1fs",
                            attempt + 1, len(_RETRY_DELAYS) + 1, delay)
                if stop is not None:
                    if stop.wait(delay):
                        return False
                else:
                    self._sleep(delay)
            self._set_state(DbState.OFFLINE)
            self._last_probe = time.monotonic()
            return False
        finally:
            self._recover_lock.release()

    def ensure_online(self) -> bool:
        """Compatibility alias (removed in block 6): never blocks on a ladder,
        makes at most one probe per interval."""
        return self.probe_if_due()

    # ------------------------------------------------------------------
    # High-level wrappers (only snils.* functions)
    # ------------------------------------------------------------------

    def init_state(
        self,
        domain_size: int,
        domain_offset: int,
        seed_fp: str,
        rounds: int,
    ) -> GeneratorState:
        row = self._execute(
            "select * from snils.init_state(%s, %s, %s, %s)",
            (domain_size, domain_offset, seed_fp, rounds),
            fetch="one",
        )
        if not row:
            raise RuntimeError("init_state returned no row")
        return GeneratorState(
            next_index=row["o_next"],
            domain_size=row["o_size"],
            domain_offset=row["o_offset"],
            seed_fp=row["o_seed_fp"],
            feistel_rounds=row["o_rounds"],
        )

    def get_generator_state(self) -> GeneratorState | None:
        """Read current generator_state (SELECT is allowed)."""
        row = self._execute(
            """
            select next_index, domain_size, domain_offset, seed_fp, feistel_rounds
              from snils.generator_state where id = 1
            """,
            fetch="one",
        )
        if not row:
            return None
        return GeneratorState(
            next_index=row["next_index"],
            domain_size=row["domain_size"],
            domain_offset=row["domain_offset"],
            seed_fp=row["seed_fp"],
            feistel_rounds=row["feistel_rounds"],
        )

    def lease_block(
        self,
        instance_id: str,
        size: int,
        kind: str = "work",
    ) -> LeaseResult | None:
        """
        Returns None when the domain is exhausted (function returns 0 rows).
        """
        row = self._execute(
            "select * from snils.lease_block(%s, %s, %s)",
            (instance_id, size, kind),
            fetch="one",
        )
        if not row:
            return None
        return LeaseResult(
            lease_id=row["o_lease_id"],
            start=row["o_start"],
            end=row["o_end"],
            domain_size=row["o_domain_size"],
            domain_offset=row["o_domain_offset"],
        )

    def lease_progress(
        self,
        lease_ids: Sequence[int],
        uptos: Sequence[int],
        do_close: Sequence[bool],
    ) -> int:
        if not (len(lease_ids) == len(uptos) == len(do_close)):
            raise ValueError("lease_progress argument length mismatch")
        if len(lease_ids) > 500:
            raise ValueError("too many leases in one progress call")
        n = self._execute(
            "select snils.lease_progress(%s::bigint[], %s::bigint[], %s::boolean[])",
            (list(lease_ids), list(uptos), list(do_close)),
            fetch="val",
        )
        return int(n or 0)

    def create_job(
        self,
        job_id: uuid.UUID,
        kind: str,
        params: dict[str, Any],
        requested: int,
        idempotency_key: str | None = None,
        request_hash: str | None = None,
    ) -> dict[str, Any]:
        import json
        row = self._execute(
            "select snils.create_job(%s, %s, %s::jsonb, %s, %s, %s) as r",
            (
                str(job_id),
                kind,
                json.dumps(params),
                requested,
                idempotency_key,
                request_hash,
            ),
            fetch="one",
        )
        return row["r"] if row else {}

    def job_update(
        self,
        job_id: uuid.UUID,
        status: str,
        generated: int | None = None,
        lease_ids: Sequence[int] | None = None,
        error: str | None = None,
    ) -> bool:
        ok = self._execute(
            "select snils.job_update(%s, %s, %s, %s::bigint[], %s)",
            (
                str(job_id),
                status,
                generated,
                list(lease_ids) if lease_ids is not None else None,
                error,
            ),
            fetch="val",
        )
        return bool(ok)

    def add_mark(
        self,
        body: int,
        status: str,
        note: str | None = None,
        source: str | None = None,
    ) -> dict[str, Any]:
        row = self._execute(
            "select snils.add_mark(%s, %s, %s, %s) as r",
            (body, status, note, source),
            fetch="one",
        )
        return row["r"] if row else {}

    def add_marks_batch(self, items: list[dict[str, Any]]) -> dict[str, Any]:
        import json
        row = self._execute(
            "select snils.add_marks_batch(%s::jsonb) as r",
            (json.dumps(items),),
            fetch="one",
        )
        out: dict[str, Any] = row["r"] if row else {}
        # items: one entry per input element {i, result, status, normalized, error}
        out.setdefault("items", [])
        return out

    def upsert_status(
        self,
        status: str,
        description: str,
        excludes: bool = False,
        requires_note: bool = False,
        active: bool = True,
    ) -> None:
        self._execute(
            "select snils.upsert_status(%s, %s, %s, %s, %s)",
            (status, description, excludes, requires_note, active),
        )

    def exclusion_codes(self) -> list[int]:
        rows = self._execute(
            "select e as snils_body from snils.exclusion_codes() as e",   # setof integer: the column is named after the alias
            fetch="all",
        )
        return [r["snils_body"] for r in (rows or [])]

    def index_state(self, idx: int) -> str | None:
        val = self._execute(
            "select snils.index_state(%s) as s",
            (idx,),
            fetch="val",
        )
        return None if val is None else str(val)

    def mark_stats(self) -> dict[str, Any]:
        row = self._execute("select snils.mark_stats() as r", fetch="one")
        return row["r"] if row else {}

    def claim_codes(self, codes: Sequence[int]) -> list[int]:
        rows = self._execute(
            "select snils.claim_codes(%s::int[]) as r",
            (list(codes),),
            fetch="val",
        )
        return list(rows or [])

    def audit(self) -> dict[str, Any]:
        row = self._execute("select snils.audit() as r", fetch="one")
        return row["r"] if row else {}

    def janitor(
        self,
        stale: str = "30 minutes",
        jobs_keep: str = "30 days",
        codes_keep: str | None = None,
    ) -> dict[str, Any]:
        """Server-side lower bounds: stale >= 5 min, jobs_keep >= 1 day,
        codes_keep NULL or >= 7 days (otherwise Postgres raises)."""
        row = self._execute(
            "select snils.janitor(%s::interval, %s::interval, %s::interval) as r",
            (stale, jobs_keep, codes_keep),
            fetch="one",
        )
        return row["r"] if row else {}

    # ------------------------------------------------------------------
    # Convenience reads (SELECT only)
    # ------------------------------------------------------------------

    def get_job(self, job_id: uuid.UUID) -> dict[str, Any] | None:
        return self._execute(
            """
            select job_id, kind, params, status, requested, generated,
                   lease_ids, idempotency_key, error, created_at, finished_at
              from snils.jobs where job_id = %s
            """,
            (str(job_id),),
            fetch="one",
        )

    def list_status_dict(self) -> list[dict[str, Any]]:
        rows = self._execute(
            """
            select status, description, excludes_generation,
                   requires_note, is_active
              from snils.code_status_dict
             where is_active
             order by status
            """,
            fetch="all",
        )
        return list(rows or [])

    def code_current(self, body: int) -> dict[str, Any] | None:
        """Current (latest) mark of a code, or None."""
        return self._execute(
            """
            select status, note, source, created_at
              from snils.code_status_current
             where snils_body = %s
            """,
            (body,),
            fetch="one",
        )

    def code_history(self, body: int, limit: int = 200) -> list[dict[str, Any]]:
        rows = self._execute(
            """
            select mark_id, status, note, source, created_at
              from snils.code_marks
             where snils_body = %s
             order by mark_id
             limit %s
            """,
            (body, max(1, min(int(limit), 1000))),
            fetch="all",
        )
        return list(rows or [])

    def list_marks(
        self,
        status: str | None = None,
        since: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Current marks, newest first. `since` is a datetime (parsed by the caller),
        never a raw string: a bad value can no longer reach Postgres."""
        rows = self._execute(
            """
            select snils_body, status, note, source, created_at
              from snils.code_status_current
             where (%s::text is null or status = %s::text)
               and (%s::timestamptz is null or created_at >= %s::timestamptz)
             order by created_at desc
             limit %s
            """,
            (status, status, since, since, max(1, min(int(limit), 1000))),
            fetch="all",
        )
        return list(rows or [])
