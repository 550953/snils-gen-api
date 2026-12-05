"""
Background synchroniser.

Responsibilities (run periodically / on demand):
1. Flush local lease progress → snils.lease_progress
2. Drain outbox_marks → snils.add_mark / add_marks_batch
3. Refresh exclusion_codes into Allocator
4. Run snils.audit() and snils.janitor() on a slower cadence
5. Pre-lease a reserve block while DB is healthy

Designed to be driven by a simple loop or asyncio task in main.py.
All methods are safe to call from a single background thread.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from app.allocator import Allocator
from app.db import Database, DbState, DbUnavailable
from app.store import LocalStore

log = logging.getLogger(__name__)

# Retry ladder for outbox items (minutes) — mirrors the global retry spirit
_OUTBOX_BACKOFF_MIN = [1, 2, 5, 15, 30, 60]

_DRAIN_BUDGET_SEC = 10.0
_OUTBOX_MAX_ATTEMPTS = 10
_PERMANENT_SQLSTATE_PREFIXES = ("P0001", "22", "23", "42")   # raise / data / integrity / syntax

_SWEEP_EVERY_SEC = 60.0
_VERIFY_RETRY_SEC = 60.0


def _err_name(exc: BaseException) -> str:
    """Short error label for status/log. Never the message (may hold values)."""
    return "db_unavailable" if isinstance(exc, DbUnavailable) else type(exc).__name__


def _is_permanent(exc: BaseException) -> bool:
    """SQL-level refusal of this very mark (not a connection or timing problem)."""
    state = getattr(exc, "sqlstate", None)
    return isinstance(state, str) and state.startswith(_PERMANENT_SQLSTATE_PREFIXES)


def _dead_reason(raw: Any) -> str:
    """Short label for outbox_dead.reason: keeps our own error codes, drops anything else.

    SQL error texts for our own P0001 errors may carry the status text; only a
    slug-like token or an 'invalid item (sqlstate XXXXX)' label is kept.
    """
    text = str(raw or "rejected").strip()
    if re.fullmatch(r"[A-Za-z0-9_]{1,64}", text):
        return text
    for needle, label in (
        ("requires a note", "note_required"),
        ("status or note is required", "status_or_note_required"),
        ("code out of range", "code_out_of_range"),
    ):
        if needle in text:
            return label
    m = re.search(r"sqlstate ([0-9A-Z]{5})", text)
    if m:
        return f"sqlstate {m.group(1)}"
    return "rejected"


def _due(last: float | None, now: float, interval: float) -> bool:
    return last is None or now - last >= interval


class Syncer:
    def __init__(
        self,
        db: Database,
        store: LocalStore,
        allocator: Allocator,
        *,
        flush_interval_sec: int = 300,
        exclusions_interval_sec: int = 600,
        janitor_interval_sec: int = 600,
        verifier: Callable[[], bool] | None = None,
    ) -> None:
        self._db = db
        self._store = store
        self._alloc = allocator
        self._flush_interval = flush_interval_sec
        self._excl_interval = exclusions_interval_sec
        self._janitor_interval = janitor_interval_sec

        self._verifier = verifier
        self._jobs: Any = None                  # attach_jobs(): sweep() is called from tick
        self._statuses: Any = None              # attach_statuses(): StatusCache
        self._last_status_refresh: float | None = None

        self._last_flush: float | None = None
        self._last_excl: float | None = None
        self._last_janitor: float | None = None
        self._last_sweep: float | None = None
        self._last_verify_try: float | None = None
        self._last_audit_ok: dict[str, Any] | None = None

        # flush and outbox drain never run concurrently (tick, governor, admin, shutdown)
        self._io_lock = threading.RLock()
        self._last_flush_at: str | None = None
        self._last_flush_ok: bool | None = None
        self._last_flush_error: str | None = None
        self._next_index: int | None = None
        self._next_index_at: str | None = None

    def attach_jobs(self, jobs: Any) -> None:
        """JobManager whose sweep() is called from tick() at least once a minute."""
        self._jobs = jobs

    def attach_statuses(self, cache: Any) -> None:
        """StatusCache refreshed together with the exclusions and on demand."""
        self._statuses = cache

    def refresh_statuses(self) -> int:
        """Reload the status dictionary into the cache. 0 on any failure (cache kept)."""
        if self._statuses is None:
            return 0
        try:
            n = self._statuses.update(self._db.list_status_dict())
        except Exception as exc:
            log.warning("status dictionary refresh failed: %s", _err_name(exc))
            return 0
        self._last_status_refresh = time.monotonic()
        return n

    # ------------------------------------------------------------------
    # Getters for /v1/status (no values, no database access)
    # ------------------------------------------------------------------

    @property
    def last_flush_at(self) -> str | None:
        return self._last_flush_at

    @property
    def last_flush_ok(self) -> bool | None:
        return self._last_flush_ok

    @property
    def last_flush_error(self) -> str | None:
        return self._last_flush_error

    @property
    def next_index(self) -> int | None:
        """generator_state.next_index seen at the last successful progress flush."""
        return self._next_index

    @property
    def next_index_at(self) -> str | None:
        return self._next_index_at

    # ------------------------------------------------------------------
    # Public entry points
    # ------------------------------------------------------------------

    def tick(self, stop: threading.Event | None = None) -> None:
        """
        One iteration of the background loop (called every few seconds).

        Order: jobs sweep -> bring the database back (recover, may block this
        thread up to ~10 min; `stop` aborts it) -> while the database is not
        ONLINE nothing else happens (no flush, drain, janitor) -> flush/drain,
        janitor -> verify generator_state once (gate for new leases) ->
        exclusions -> reserve lease.
        """
        self._maybe_sweep()

        if self._db.state is not DbState.ONLINE:
            try:
                self._db.recover(stop)
            except Exception as exc:
                log.warning("db recover failed: %s", _err_name(exc))
        if self._db.state is not DbState.ONLINE:
            log.debug("syncer: DB %s, skipping flush/outbox/janitor", self._db.state.value)
            return

        now = time.monotonic()
        if _due(self._last_flush, now, self._flush_interval):
            self._flush_all()
            self._last_flush = now

        if _due(self._last_janitor, now, self._janitor_interval):
            self.run_janitor_and_audit()
            self._last_janitor = now

        if _due(self._last_status_refresh, now, self._excl_interval):
            if self.refresh_statuses() == 0:
                self._last_status_refresh = now          # retry after the interval, not every tick
        if not self._alloc.verified and not self._try_verify(now):
            return                              # gate closed: no exclusions, no new leases

        if _due(self._last_excl, now, self._excl_interval):
            self.refresh_exclusions()
            self._last_excl = now

        self._alloc.ensure_reserve_lease()

    def _maybe_sweep(self) -> None:
        if self._jobs is None:
            return
        now = time.monotonic()
        if not _due(self._last_sweep, now, _SWEEP_EVERY_SEC):
            return
        self._last_sweep = now
        try:
            self._jobs.sweep()
        except Exception as exc:
            log.warning("jobs sweep failed: %s", _err_name(exc))

    def _try_verify(self, now: float) -> bool:
        """Late verification of generator_state (database was down at startup)."""
        if self._verifier is None:
            return False
        if not _due(self._last_verify_try, now, _VERIFY_RETRY_SEC):
            return False
        self._last_verify_try = now
        try:
            ok = bool(self._verifier())
        except Exception as exc:               # mismatch or I/O: stay closed
            log.error("generator_state verification failed: %s", _err_name(exc))
            return False
        if ok:
            self._alloc.set_verified(True)
            self._last_excl = None              # refresh exclusions right away
            log.info("generator_state verified after reconnect")
        return ok

    def force_flush(self) -> dict[str, Any]:
        """Called by /v1/admin/flush and by the governor."""
        return self._flush_all()

    def final_flush(self, budget_sec: float = 10.0) -> dict[str, Any]:
        """
        Last flush at shutdown. Never takes longer than `budget_sec`, even when
        the database does not answer (the attempt runs in a helper thread).
        """
        if self._db.state is DbState.OFFLINE:
            self._record_flush(False, "db_unavailable")
            return {"skipped": "db_offline"}
        result: dict[str, Any] = {}
        done = threading.Event()

        def _run() -> None:
            try:
                result.update(self._flush_all())
            except Exception as exc:
                result["error"] = _err_name(exc)
            finally:
                done.set()

        threading.Thread(target=_run, name="final-flush", daemon=True).start()
        if not done.wait(max(0.0, budget_sec)):
            self._record_flush(False, "timeout")
            return {"timeout": True, "budget_sec": budget_sec}
        return result

    def _flush_all(self) -> dict[str, Any]:
        """Progress flush + outbox drain under one lock; records the outcome."""
        with self._io_lock:
            progress = self.flush_progress()
            if not progress.get("error"):
                self._remember_next_index()
            if progress.get("error") == "db_unavailable":
                outbox: dict[str, Any] = {"sent": 0, "failed": 0, "skipped": "db_unavailable"}
            else:
                outbox = self.drain_outbox()
            err = progress.get("error") or outbox.get("error")
            self._record_flush(err is None, err)
            return {"progress": progress, "outbox": outbox}

    def _remember_next_index(self) -> None:
        """Read generator_state once per flush; on any failure keep the last known value."""
        try:
            state = self._db.get_generator_state()
        except Exception as exc:
            log.warning("generator_state read failed: %s", _err_name(exc))
            return
        if state is None:
            return
        self._next_index = int(state.next_index)
        self._next_index_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    def _record_flush(self, ok: bool, error: str | None) -> None:
        self._last_flush_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self._last_flush_ok = ok
        self._last_flush_error = None if ok else (error or "error")

    # ------------------------------------------------------------------
    # Progress flush
    # ------------------------------------------------------------------

    def flush_progress(self) -> dict[str, Any]:
        """
        Push issued_upto for all leases that have unsynced progress.
        """
        pending = self._store.leases_needing_sync()
        if not pending:
            # still drop closed leases that are fully synced (e.g. closed after last flush)
            return {"flushed": 0, "pruned": self._store.lease_prune()}

        ids = [le.lease_id for le in pending]
        uptos = [le.issued_upto for le in pending]
        # Close only if the lease is fully consumed and marked closed locally
        do_close = [le.closed and le.issued_upto >= le.end_idx for le in pending]

        try:
            n = self._db.lease_progress(ids, uptos, do_close)
        except Exception as exc:
            log.warning("lease_progress failed: %s", _err_name(exc))
            return {"flushed": 0, "error": _err_name(exc)}

        for le, upto in zip(pending, uptos):
            self._store.lease_mark_synced(le.lease_id, upto)

        pruned = self._store.lease_prune()   # closed + fully synced: nothing left to do
        log.info("flushed progress for %d leases, pruned %d", n, pruned)
        return {"flushed": n, "pruned": pruned}

    # ------------------------------------------------------------------
    # Outbox drain
    # ------------------------------------------------------------------

    def drain_outbox(self, batch_limit: int = 200, budget_sec: float | None = None) -> dict[str, Any]:
        """
        Send ready outbox marks to Postgres, packet after packet until the outbox
        has nothing ready or the time budget (10 s per call by default) is used.

        Per item of a batch answer: created/unchanged -> deleted; failed -> moved
        to outbox_dead with a reason label. DbUnavailable: stop, delete nothing,
        count no attempt (result key error="db_unavailable" is relied on by
        _flush_all / final_flush). Nothing here logs codes or exception text.
        """
        budget = _DRAIN_BUDGET_SEC if budget_sec is None else budget_sec
        started = time.monotonic()
        total: dict[str, Any] = {"sent": 0, "failed": 0, "dead": 0}
        while True:
            if time.monotonic() - started >= budget:
                total["budget_exhausted"] = True
                break
            ready = self._store.outbox_fetch_ready(limit=batch_limit)
            if not ready:
                break
            part = self._drain_packet(ready)
            progressed = part.pop("progressed", 0)
            for k in ("sent", "failed", "dead"):
                total[k] += part.get(k, 0)
            if "error" in part:
                total["error"] = part["error"]
                break
            if not progressed:
                break                      # nothing left the outbox: avoid spinning
        return total

    def _drain_packet(self, ready) -> dict[str, Any]:
        items = [
            {"code": m.snils_body, "status": m.status, "note": m.note, "source": m.source}
            for m in ready
        ]
        try:
            result = self._db.add_marks_batch(items)
        except DbUnavailable:
            # connection problem: keep everything, no fallback to single calls
            return {"sent": 0, "failed": 0, "dead": 0, "error": "db_unavailable"}
        except Exception as exc:
            log.warning("add_marks_batch failed, falling back to singles: %s", _err_name(exc))
            return self._drain_singles(ready)

        answers = result.get("items")
        if answers is None:
            # old-style answer without per-item results: the batch was processed
            deleted = self._store.outbox_delete([m.id for m in ready])
            log.info("outbox batch: deleted_local=%d", deleted)
            return {"sent": deleted, "failed": int(result.get("failed", 0) or 0), "dead": 0,
                    "progressed": deleted}

        by_pos = {int(a.get("i", 0)): a for a in answers if isinstance(a, dict)}
        done: list[int] = []
        sent = dead = 0
        for pos, m in enumerate(ready, start=1):
            a = by_pos.get(pos)
            if a is None:
                continue                   # no verdict: stays in the outbox for the next pass
            r = a.get("result")
            if r in ("created", "unchanged"):
                done.append(m.id)
                sent += 1
            elif r == "failed":
                if self._store.outbox_move_to_dead(m.id, _dead_reason(a.get("error"))):
                    dead += 1
        if done:
            self._store.outbox_delete(done)
        log.info("outbox batch: sent=%d dead=%d of %d", sent, dead, len(ready))
        return {"sent": sent, "failed": dead, "dead": dead, "progressed": sent + dead}

    def _drain_singles(self, ready) -> dict[str, Any]:
        """One call per mark, strictly by id. A temporary error on a mark postpones
        it AND every later mark of the same code until the next tick."""
        sent = failed = dead = 0
        postponed_codes: set[int] = set()
        for m in ready:
            if m.snils_body in postponed_codes:
                continue
            try:
                self._db.add_mark(m.snils_body, m.status, m.note, m.source)
            except DbUnavailable:
                # not the mark's fault: no attempt counted, stop for this tick
                return {"sent": sent, "failed": failed, "dead": dead, "error": "db_unavailable",
                        "progressed": sent + dead}
            except Exception as exc:
                failed += 1
                attempts = m.attempts + 1
                if _is_permanent(exc) or attempts >= _OUTBOX_MAX_ATTEMPTS:
                    reason = _dead_reason(getattr(exc, "sqlstate", None) or type(exc).__name__)
                    if self._store.outbox_move_to_dead(m.id, reason):
                        dead += 1
                    continue
                postponed_codes.add(m.snils_body)
                delay_min = _OUTBOX_BACKOFF_MIN[min(attempts - 1, len(_OUTBOX_BACKOFF_MIN) - 1)]
                next_try = (
                    datetime.now(timezone.utc) + timedelta(minutes=delay_min)
                ).strftime("%Y-%m-%d %H:%M:%S")
                self._store.outbox_reschedule(m.id, attempts=attempts, next_try=next_try)
                log.warning(
                    "outbox mark %d rescheduled (attempt %d, +%d min): %s",
                    m.id, attempts, delay_min, type(exc).__name__,
                )
                continue
            self._store.outbox_delete([m.id])
            sent += 1
        return {"sent": sent, "failed": failed, "dead": dead,
                "progressed": sent + failed}   # rescheduled ones leave the ready set too

    # ------------------------------------------------------------------
    # Exclusions + housekeeping
    # ------------------------------------------------------------------

    def refresh_exclusions(self) -> int:
        try:
            codes = self._db.exclusion_codes()
        except Exception as exc:
            log.warning("exclusion_codes failed: %s", _err_name(exc))
            return 0
        self._alloc.set_exclusions(codes)
        return len(codes)

    def run_janitor_and_audit(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        try:
            out["janitor"] = self._db.janitor()
        except Exception as exc:
            log.warning("janitor failed: %s", _err_name(exc))
            out["janitor_error"] = _err_name(exc)
        try:
            audit = self._db.audit()
            self._last_audit_ok = audit
            out["audit"] = audit
            if not audit.get("ok"):
                log.error("audit reported problems: %s", audit)
        except Exception as exc:
            log.warning("audit failed: %s", _err_name(exc))
            out["audit_error"] = _err_name(exc)
        return out

    @property
    def last_audit(self) -> dict[str, Any] | None:
        return self._last_audit_ok
