"""
Job manager: batch and timed 'run' jobs.

- `max_concurrent` worker threads (one job per worker); leases never overlap.
- Queue is bounded (`max_queued`): QueueFull when it is full.
- rate for 'run': None/'max', N codes per second, or 'every_N' (one code per N s).
- Pause: set_pause_check(callable). While paused no codes are issued; the run
  deadline is NOT shifted; stop is still honoured.
- stop_reason: 'user' | 'ram_pressure' | 'shutdown'; PG error = 'stopped: <reason>'.
- Idempotency: local map key -> (hash, job_id, created_at), TTL 1 h. When the
  database is down the map is used; a replay that is not in memory needs the real
  status from PG (DbUnavailable when PG cannot answer, never a made-up DONE).
- sweep(): finished results expire after 600 s (EXPIRED, codes dropped, PG
  'expired'); the in-memory stub lives one more hour.
- Codes of SNILS never go to logs or error texts.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable

from app.allocator import Allocator, IssueResult
from app.db import Database, DbUnavailable
from app.security import safe_exc_summary
from app.utils import new_job_id

log = logging.getLogger(__name__)

RESULT_TTL_SEC = 600.0       # finished job -> EXPIRED
STUB_TTL_SEC = 3600.0        # EXPIRED stub stays in memory this long
IDEM_TTL_SEC = 3600.0        # local idempotency map
PAUSE_POLL_SEC = 0.5

STOP_USER = "user"
STOP_RAM = "ram_pressure"
STOP_SHUTDOWN = "shutdown"


class QueueFull(RuntimeError):
    """Too many queued jobs (API: 429 queue_full)."""


class JobKind(str, Enum):
    BATCH = "batch"
    RUN = "run"


class JobStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    STOPPED = "stopped"
    FAILED = "failed"
    EXPIRED = "expired"


TERMINAL = frozenset(
    {JobStatus.DONE, JobStatus.STOPPED, JobStatus.FAILED, JobStatus.EXPIRED}
)
_FINISHED = frozenset({JobStatus.DONE, JobStatus.STOPPED, JobStatus.FAILED})

_EVERY_RE = re.compile(r"every_([0-9]{1,4})", re.ASCII)


def parse_rate(rate: Any) -> float:
    """
    Validate `rate` and return the minimum interval between codes in seconds
    (0.0 = as fast as possible). Raises ValueError for anything else.
    """
    if rate is None:
        return 0.0
    if isinstance(rate, bool):
        raise ValueError("invalid rate")
    if isinstance(rate, (int, float)):
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError("rate must be positive")
        return 1.0 / float(rate)
    if isinstance(rate, str):
        if rate == "max":
            return 0.0
        m = _EVERY_RE.fullmatch(rate)
        if m:
            n = int(m.group(1))
            if 1 <= n <= 3600:
                return float(n)
    raise ValueError("rate must be 'max', a positive number or 'every_N' (N 1..3600)")


@dataclass
class Job:
    job_id: uuid.UUID
    kind: JobKind
    params: dict[str, Any]
    status: JobStatus = JobStatus.QUEUED
    requested: int = 0
    generated: int = 0
    lease_ids: list[int] = field(default_factory=list)
    idempotency_key: str | None = None
    request_hash: str | None = None
    error: str | None = None
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    expired_at: float | None = None
    pg_expired: bool = False
    # Ring of the most recent codes (bodies)
    recent_codes: deque = field(default_factory=lambda: deque(maxlen=500))
    stop_requested: bool = False
    stop_reason: str | None = None

    def codes_snapshot(self) -> list[int]:
        for _ in range(5):
            try:
                return list(self.recent_codes)
            except RuntimeError:        # deque mutated during iteration
                continue
        return []

    def timing(self, now: float) -> tuple[float | None, float | None]:
        """(elapsed_sec, speed_per_sec). Elapsed runs from the start of work to the finish
        (or `now` while running); (None, None) for a job that never started."""
        if self.started_at is None:
            return None, None
        end = self.finished_at if self.finished_at is not None else now
        elapsed = max(0.0, end - self.started_at)
        speed = round(self.generated / elapsed, 2) if elapsed > 0 else None
        return round(elapsed, 3), speed

    def to_public_dict(
        self, *, include_codes: bool = True, offset: int = 0, limit: int = 100,
        now: float | None = None,
    ) -> dict:
        elapsed, speed = self.timing(time.time() if now is None else now)
        d: dict[str, Any] = {
            "job_id": str(self.job_id),
            "kind": self.kind.value,
            "status": self.status.value,
            "requested": self.requested,
            "generated": self.generated,
            "params": self.params,
            "error": self.error,
            "stop_reason": self.stop_reason,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed_sec": elapsed,
            "speed_per_sec": speed,
        }
        if include_codes:
            codes = self.codes_snapshot()[offset : offset + limit]
            d["codes"] = codes
            d["codes_offset"] = offset
            d["codes_count"] = len(codes)
        return d


def _ts(value: Any) -> float | None:
    if isinstance(value, datetime):
        return value.timestamp()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


class JobManager:
    """Lifecycle of generation jobs. Thread-safe."""

    def __init__(
        self,
        db: Database,
        allocator: Allocator,
        *,
        max_concurrent: int = 2,
        max_run_sec: int = 900,
        max_queued: int = 20,
        recent_codes_limit: int = 500,
        on_code: Callable[[IssueResult], None] | None = None,
        clock: Callable[[], float] = time.time,
        result_ttl_sec: float = RESULT_TTL_SEC,
        stub_ttl_sec: float = STUB_TTL_SEC,
        idem_ttl_sec: float = IDEM_TTL_SEC,
    ) -> None:
        self._db = db
        self._alloc = allocator
        self._max_concurrent = max(1, int(max_concurrent))
        self._max_run_sec = max_run_sec
        self._max_queued = max(1, int(max_queued))
        self._recent_limit = recent_codes_limit
        self._on_code = on_code
        self._clock = clock
        self._result_ttl = result_ttl_sec
        self._stub_ttl = stub_ttl_sec
        self._idem_ttl = idem_ttl_sec

        self._lock = threading.RLock()
        self._cv = threading.Condition(self._lock)
        self._jobs: dict[uuid.UUID, Job] = {}
        self._idem: dict[str, tuple[str, uuid.UUID, float]] = {}
        self._pending = 0                      # creates that passed the queue check
        self._workers: list[threading.Thread] = []
        self._stop_worker = threading.Event()
        self._pause_check: Callable[[], bool] | None = None

    # ------------------------------------------------------------------
    # Lifecycle of the workers
    # ------------------------------------------------------------------

    def set_pause_check(self, fn: Callable[[], bool] | None) -> None:
        self._pause_check = fn

    def _is_paused(self) -> bool:
        fn = self._pause_check
        if fn is None:
            return False
        try:
            return bool(fn())
        except Exception:
            return False

    def start(self) -> None:
        if any(w.is_alive() for w in self._workers):
            return
        self._stop_worker.clear()
        self._workers = []
        for i in range(self._max_concurrent):
            t = threading.Thread(target=self._worker_loop, name=f"job-worker-{i}", daemon=True)
            t.start()
            self._workers.append(t)
        log.info("job workers started: %d", len(self._workers))

    def stop(self) -> None:
        """Stop workers; running and queued jobs become STOPPED (shutdown) and are written to PG."""
        self._stop_worker.set()
        with self._cv:
            self._cv.notify_all()
        deadline = time.monotonic() + 10.0
        for w in self._workers:
            w.join(timeout=max(0.0, deadline - time.monotonic()))
        self._workers = []

        left: list[Job] = []
        with self._lock:
            for j in self._jobs.values():
                if j.status in (JobStatus.QUEUED, JobStatus.RUNNING):
                    if j.stop_reason is None:
                        j.stop_reason = STOP_SHUTDOWN
                    if self._finish_state(j, JobStatus.STOPPED):
                        left.append(j)
        for j in left:
            try:
                self._finish_pg(j)
            except DbUnavailable:
                log.warning("shutdown: database unavailable, job results not written")
                break
            except Exception as exc:
                log.warning("shutdown: job_update failed: %s", type(exc).__name__)
        log.info("job workers stopped")

    def _worker_loop(self) -> None:
        while not self._stop_worker.is_set():
            with self._cv:
                job = self._pick_next()
                if job is None:
                    self._cv.wait(timeout=1.0)
                    continue
            try:
                self._run_job(job)
            except Exception as exc:
                log.error("job %s crashed: %s", job.job_id, safe_exc_summary(exc))
                self._finish(job, JobStatus.FAILED, error=f"internal error: {type(exc).__name__}")

    def _pick_next(self) -> Job | None:
        """Atomically move the oldest QUEUED job to RUNNING."""
        with self._lock:
            running = sum(1 for j in self._jobs.values() if j.status is JobStatus.RUNNING)
            if running >= self._max_concurrent:
                return None
            for j in self._jobs.values():
                if j.status is JobStatus.QUEUED:
                    j.status = JobStatus.RUNNING
                    j.started_at = self._clock()
                    return j
        return None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def create(
        self,
        kind: JobKind,
        params: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> tuple[Job, str]:
        """
        Create (or replay) a job. Returns (job, 'created' | 'replayed').
        Raises ValueError (bad params / idempotency conflict), QueueFull,
        DbUnavailable (replay that needs PG while PG is down).
        """
        if kind is JobKind.BATCH:
            count = int(params.get("count", 0))
            if count <= 0 or count > 1_000_000:
                raise ValueError("invalid_count")
            requested = count
            params = {"count": count}
        elif kind is JobKind.RUN:
            duration = int(params.get("duration_sec", 0))
            if duration <= 0 or duration > self._max_run_sec:
                raise ValueError("invalid_duration")
            rate = params.get("rate")
            try:
                parse_rate(rate)
            except ValueError:
                raise ValueError("invalid_rate") from None
            requested = 0
            params = {"duration_sec": duration, "rate": rate}
        else:
            raise ValueError("invalid_kind")

        request_hash = hashlib.sha256(
            json.dumps({"kind": kind.value, "params": params}, sort_keys=True).encode()
        ).hexdigest()[:32]

        # 1. local idempotency map (works while PG is down)
        gone_id: uuid.UUID | None = None
        with self._lock:
            now = self._clock()
            self._purge_idem(now)
            if idempotency_key:
                ent = self._idem.get(idempotency_key)
                if ent:
                    h, jid, _ = ent
                    if h != request_hash:
                        raise ValueError("idempotency_conflict")
                    job = self._jobs.get(jid)
                    if job is not None:
                        return job, "replayed"
                    gone_id = jid
        if gone_id is not None:
            return self._replay_from_pg(gone_id, kind, params, requested, idempotency_key, request_hash), "replayed"

        # 2. bounded queue (reserve a slot before touching PG: no orphan rows)
        with self._lock:
            queued = sum(1 for j in self._jobs.values() if j.status is JobStatus.QUEUED)
            if queued + self._pending >= self._max_queued:
                raise QueueFull("queue is full")
            self._pending += 1
        try:
            job_id = new_job_id()
            try:
                pg_result = self._db.create_job(
                    job_id, kind.value, params, requested, idempotency_key, request_hash
                )
            except Exception as exc:
                log.warning("create_job PG failed (%s), proceeding locally", type(exc).__name__)
                pg_result = {"result": "created", "job_id": str(job_id)}

            result = (pg_result or {}).get("result", "created")
            if result == "conflict":
                raise ValueError("idempotency_conflict")
            if result == "replayed":
                existing_id = uuid.UUID(str(pg_result["job_id"]))
                job = self._replay_from_pg(
                    existing_id, kind, params, requested, idempotency_key, request_hash
                )
                return job, "replayed"

            job = Job(
                job_id=job_id,
                kind=kind,
                params=params,
                requested=requested,
                idempotency_key=idempotency_key,
                request_hash=request_hash,
                created_at=self._clock(),
                recent_codes=deque(maxlen=self._recent_limit),
            )
            with self._cv:
                self._jobs[job_id] = job
                if idempotency_key:
                    self._idem[idempotency_key] = (request_hash, job_id, self._clock())
                self._cv.notify()
            return job, "created"
        finally:
            with self._lock:
                self._pending -= 1

    def _replay_from_pg(
        self,
        existing_id: uuid.UUID,
        kind: JobKind,
        params: dict[str, Any],
        requested: int,
        key: str | None,
        request_hash: str,
    ) -> Job:
        """Job of a replayed request: in memory, else its real status from PG."""
        with self._lock:
            job = self._jobs.get(existing_id)
            if job is not None:
                if key:
                    self._idem[key] = (request_hash, existing_id, self._clock())
                return job
        try:
            row = self._db.get_job(existing_id)
        except Exception as exc:
            raise DbUnavailable("job status unavailable") from None
        if not row:
            status, error = JobStatus.FAILED, "job record not found"
            row = {}
        else:
            try:
                status, error = JobStatus(str(row.get("status"))), row.get("error")
            except ValueError:
                raise DbUnavailable("job status unavailable") from None
        stub = Job(
            job_id=existing_id,
            kind=kind,
            params=row.get("params") or params,
            status=status,
            requested=int(row.get("requested") or requested),
            generated=int(row.get("generated") or 0),
            idempotency_key=key,
            request_hash=request_hash,
            error=error,
            created_at=_ts(row.get("created_at")) or self._clock(),
            finished_at=_ts(row.get("finished_at")),
            recent_codes=deque(maxlen=1),
        )
        if key:
            with self._lock:
                self._idem[key] = (request_hash, existing_id, self._clock())
        return stub

    def _purge_idem(self, now: float) -> None:
        dead = [k for k, (_, _, ts) in self._idem.items() if now - ts > self._idem_ttl]
        for k in dead:
            del self._idem[k]

    def public_dict(self, job: Job, *, offset: int = 0, limit: int = 100) -> dict:
        """Public view of a job, timed by the manager's clock."""
        return job.to_public_dict(offset=offset, limit=limit, now=self._clock())

    def get(self, job_id: uuid.UUID) -> Job | None:
        with self._lock:
            return self._jobs.get(job_id)

    def request_stop(self, job: Job, reason: str = STOP_USER) -> None:
        """Ask a job to stop. The first reason wins. Queued jobs stop at once."""
        finished = False
        with self._lock:
            if job.status in TERMINAL:
                return
            if job.stop_reason is None:
                job.stop_reason = reason
            job.stop_requested = True
            if job.status is JobStatus.QUEUED:
                finished = self._finish_state(job, JobStatus.STOPPED)
        if finished:
            self._finish_pg_safe(job)

    def stop_job(self, job_id: uuid.UUID, reason: str = STOP_USER) -> bool:
        with self._lock:
            job = self._jobs.get(job_id)
        if job is None:
            return False
        self.request_stop(job, reason)
        return True

    def list_active(self) -> list[Job]:
        with self._lock:
            return [
                j for j in self._jobs.values()
                if j.status in (JobStatus.QUEUED, JobStatus.RUNNING)
            ]

    def purge_finished(self, max_age_sec: float = 600) -> int:
        """Remove finished jobs older than max_age_sec from memory."""
        now = self._clock()
        with self._lock:
            dead = [
                jid for jid, j in self._jobs.items()
                if j.finished_at and (now - j.finished_at) > max_age_sec
            ]
            for jid in dead:
                del self._jobs[jid]
            return len(dead)

    def sweep(self) -> dict[str, int]:
        """
        Expire old results. Finished job -> EXPIRED after `result_ttl` (codes dropped,
        PG 'expired'); the in-memory stub is deleted `stub_ttl` after that.
        """
        now = self._clock()
        to_pg: list[Job] = []
        expired = removed = 0
        with self._lock:
            for jid, j in list(self._jobs.items()):
                if j.status is JobStatus.EXPIRED:
                    if j.expired_at is not None and now - j.expired_at > self._stub_ttl:
                        del self._jobs[jid]
                        removed += 1
                    elif not j.pg_expired:
                        to_pg.append(j)             # retry the PG write
                elif j.status in _FINISHED and j.finished_at is not None \
                        and now - j.finished_at >= self._result_ttl:
                    j.status = JobStatus.EXPIRED
                    j.expired_at = now
                    j.recent_codes.clear()
                    expired += 1
                    to_pg.append(j)
            self._purge_idem(now)
        for j in to_pg:
            try:
                self._db.job_update(j.job_id, JobStatus.EXPIRED.value)
                j.pg_expired = True
            except DbUnavailable:
                break                               # retry on the next sweep
            except Exception as exc:
                log.warning("job_update(expired) failed: %s", type(exc).__name__)
        return {"expired": expired, "removed": removed}

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def _run_job(self, job: Job) -> None:
        log.info("job %s started (%s)", job.job_id, job.kind.value)
        try:
            self._db.job_update(job.job_id, "running")
        except Exception as exc:
            log.warning("job_update(running) failed: %s", type(exc).__name__)

        if job.kind is JobKind.BATCH:
            self._run_batch(job)
        else:
            self._run_timed(job)

    def _emit(self, job: Job, result: IssueResult) -> None:
        job.generated += 1
        job.recent_codes.append(result.body)
        if result.lease_id not in job.lease_ids:
            job.lease_ids.append(result.lease_id)
        if self._on_code:
            self._on_code(result)

    def _stop_reason(self, job: Job) -> str | None:
        if job.stop_requested:
            return job.stop_reason or STOP_USER
        if self._stop_worker.is_set():
            return STOP_SHUTDOWN
        return None

    def _stop_now(self, job: Job, reason: str) -> None:
        if job.stop_reason is None:
            job.stop_reason = reason
        self._finish(job, JobStatus.STOPPED)

    def _run_batch(self, job: Job) -> None:
        target = job.requested
        while job.generated < target:
            reason = self._stop_reason(job)
            if reason:
                self._stop_now(job, reason)
                return
            if self._is_paused():
                self._stop_worker.wait(PAUSE_POLL_SEC)
                continue
            batch = min(64, target - job.generated)
            results = self._alloc.issue_many(batch)
            if not results:
                self._finish(job, JobStatus.FAILED, error="no codes available")
                return
            for r in results:
                self._emit(job, r)
        self._finish(job, JobStatus.DONE)

    def _run_timed(self, job: Job) -> None:
        duration = int(job.params["duration_sec"])
        interval = parse_rate(job.params.get("rate"))
        mono = time.monotonic
        deadline = mono() + duration
        next_due = mono()

        while True:
            now = mono()
            if now >= deadline:
                break
            reason = self._stop_reason(job)
            if reason:
                self._stop_now(job, reason)
                return
            if self._is_paused():
                # the deadline keeps running; no burst of catch-up codes afterwards
                self._stop_worker.wait(min(PAUSE_POLL_SEC, max(0.0, deadline - now)))
                next_due = max(next_due, mono())
                continue
            if interval > 0 and now < next_due:
                self._stop_worker.wait(min(next_due - now, PAUSE_POLL_SEC, deadline - now))
                continue
            r = self._alloc.issue_one()
            if r is None:
                self._finish(job, JobStatus.FAILED, error="no codes available")
                return
            self._emit(job, r)
            if interval > 0:
                next_due += interval            # accumulating schedule, no drift
                t = mono()
                if next_due < t - 1.0:          # long stall: do not burst
                    next_due = t
        self._finish(job, JobStatus.DONE)

    # ------------------------------------------------------------------
    # Finishing
    # ------------------------------------------------------------------

    def _finish_state(self, job: Job, status: JobStatus, error: str | None = None) -> bool:
        """Move to a final status once. Keeps an existing error. Returns True if changed."""
        with self._lock:
            if job.status in TERMINAL:
                return False
            if error is None and status is JobStatus.STOPPED and job.error is None:
                job.stop_reason = job.stop_reason or STOP_USER
                error = f"stopped: {job.stop_reason}"
            if error is not None:
                job.error = error
            job.status = status
            job.finished_at = self._clock()
            return True

    def _finish_pg(self, job: Job) -> None:
        self._db.job_update(
            job.job_id,
            job.status.value,
            generated=job.generated,
            lease_ids=job.lease_ids,
            error=job.error,
        )

    def _finish_pg_safe(self, job: Job) -> None:
        try:
            self._finish_pg(job)
        except Exception as exc:
            log.warning("job_update failed for %s: %s", job.job_id, type(exc).__name__)

    def _finish(self, job: Job, status: JobStatus, error: str | None = None) -> None:
        if not self._finish_state(job, status, error):
            return
        self._finish_pg_safe(job)
        log.info("job %s finished status=%s generated=%d", job.job_id, job.status.value, job.generated)
