"""
Index / code allocator.

Responsibilities:
- Keep one work lease and one reserve lease in memory + LocalStore.
- Issue successive indices from the work lease (or the reserve when no work block
  can be had). Never re-issue indices; progress only moves forward.
- Translate index -> SNILS body via Permutation; skip (and count) excluded bodies.
- Close exhausted leases locally (the syncer sends do_close and prunes them).

Locking (block 4):
- `_lock`        guards in-memory state only. It is NEVER held during a network call,
                 so issuing and status() do not wait for the database.
- `_lease_lock`  serialises lease_block calls. A second thread that needs a lease waits
                 for the first one (bounded) instead of burning the reserve.
- A DB failure sends issuing to the reserve immediately (no waiting).
- New leases are not taken until the generator state is verified (`verified` /
  `verifier`); leases restored from SQLite stay usable.

The allocator does NOT flush progress to Postgres: that is the syncer's job.
"""

from __future__ import annotations

import array
import logging
import threading
import time
from dataclasses import dataclass
from typing import Callable

from app.db import Database, DbState, LeaseResult
from app.permutation import Permutation
from app.store import LocalStore

log = logging.getLogger(__name__)


@dataclass(slots=True)
class ActiveLease:
    lease_id: int
    kind: str                 # 'work' | 'reserve'
    start: int
    end: int                  # exclusive
    next_idx: int             # next index to issue (in [start, end])
    domain_offset: int = 1_001_999

    @property
    def remaining(self) -> int:
        return max(0, self.end - self.next_idx)

    @property
    def exhausted(self) -> bool:
        return self.next_idx >= self.end


@dataclass
class IssueResult:
    body: int                 # 9-digit SNILS body
    index: int                # absolute index that produced it
    lease_id: int
    skipped: int = 0          # excluded indices skipped right before this code

    @property
    def skipped_excluded(self) -> bool:   # backward compatible flag
        return self.skipped > 0


class Allocator:
    """
    Thread-safe source of unique SNILS bodies.
    """

    def __init__(
        self,
        db: Database,
        store: LocalStore,
        perm: Permutation,
        *,
        instance_id: str,
        work_size: int = 30_000,
        reserve_size: int = 20_000,
        verified: bool = True,
        verifier: Callable[[], bool] | None = None,
        lease_wait_sec: float = 8.0,
        lease_retry_sec: float = 5.0,
        exhausted_retry_sec: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._db = db
        self._store = store
        self._perm = perm
        self._instance_id = instance_id
        self._work_size = work_size
        self._reserve_size = reserve_size

        self._lock = threading.RLock()          # in-memory state only
        self._lease_lock = threading.Lock()     # one lease_block at a time
        self._work: ActiveLease | None = None
        self._reserve: ActiveLease | None = None

        self._verified = verified
        self._verifier = verifier
        self._lease_wait = lease_wait_sec
        self._lease_retry = lease_retry_sec
        self._exhausted_retry = exhausted_retry_sec
        self._clock = clock
        self._retry_after = 0.0                 # no lease attempts before this time
        self.skipped_excluded_total = 0
        self.leases_closed_total = 0

        # Sorted array of excluded bodies (from snils.exclusion_codes)
        self._excluded: array.array = array.array("I")  # unsigned 32-bit

    # ------------------------------------------------------------------
    # Exclusion set
    # ------------------------------------------------------------------

    def set_exclusions(self, codes: list[int] | array.array) -> None:
        """Replace the in-memory exclusion set (called by syncer)."""
        with self._lock:
            if isinstance(codes, array.array):
                self._excluded = codes
            else:
                self._excluded = array.array("I", sorted(set(codes)))
            log.info("exclusions loaded: %d codes", len(self._excluded))

    def _is_excluded(self, body: int) -> bool:
        # binary search on sorted array
        lo, hi = 0, len(self._excluded)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._excluded[mid] < body:
                lo = mid + 1
            else:
                hi = mid
        return lo < len(self._excluded) and self._excluded[lo] == body

    # ------------------------------------------------------------------
    # Lease management
    # ------------------------------------------------------------------

    def _lease_to_active(self, lr: LeaseResult, kind: str) -> ActiveLease:
        return ActiveLease(
            lease_id=lr.lease_id,
            kind=kind,
            start=lr.start,
            end=lr.end,
            next_idx=lr.start,
            domain_offset=lr.domain_offset,
        )

    def _persist_lease(self, al: ActiveLease) -> None:
        self._store.lease_upsert(
            lease_id=al.lease_id,
            kind=al.kind,
            start_idx=al.start,
            end_idx=al.end,
            issued_upto=al.next_idx,
            synced_upto=al.start,  # will be advanced by syncer
            closed=False,
        )

    # --- gate -----------------------------------------------------------

    def set_verified(self, value: bool = True) -> None:
        with self._lock:
            self._verified = value

    @property
    def verified(self) -> bool:
        return self._verified

    def _gate_ok(self) -> bool:
        """New leases only after generator_state was verified against the config."""
        if self._verified:
            return True
        if self._verifier is None or self._db.state is not DbState.ONLINE:
            return False
        try:
            ok = bool(self._verifier())
        except Exception as exc:  # mismatch or I/O: stay closed, never lease
            log.error("generator state verification failed: %s", type(exc).__name__)
            return False
        if ok:
            self.set_verified(True)
        return ok

    # --- leases ---------------------------------------------------------

    def _usable(self, kind: str) -> bool:
        with self._lock:
            al = self._work if kind == "work" else self._reserve
            return al is not None and not al.exhausted

    def _new_lease(self, kind: str, size: int) -> bool:
        """
        Try to obtain a block of `kind`. Never holds `_lock` while talking to the DB.
        Returns True when a usable lease of that kind exists afterwards.
        """
        if self._usable(kind):
            return True
        if not self._gate_ok():
            return False
        if not self._lease_lock.acquire(timeout=self._lease_wait):
            return self._usable(kind)           # another thread is still leasing
        try:
            if self._usable(kind):              # the other thread succeeded meanwhile
                return True
            if self._clock() < self._retry_after:
                return False
            if self._db.state is not DbState.ONLINE:
                return False
            try:
                lr = self._db.lease_block(self._instance_id, size, kind)
            except Exception as exc:            # DbUnavailable or SQL error
                self._retry_after = self._clock() + self._lease_retry
                log.warning("lease_block(%s) failed: %s", kind, type(exc).__name__)
                return False
            if lr is None:
                self._retry_after = self._clock() + self._exhausted_retry
                log.warning("domain exhausted — no more %s leases", kind)
                return False
            al = self._lease_to_active(lr, kind)
            self._persist_lease(al)             # on disk BEFORE it is usable
            with self._lock:
                if kind == "work":
                    self._work = al
                else:
                    self._reserve = al
            log.info("new %s lease %d [%d, %d)", kind, al.lease_id, al.start, al.end)
            return True
        finally:
            self._lease_lock.release()

    def ensure_work_lease(self) -> bool:
        """True when a non-exhausted work lease is available (after trying)."""
        return self._new_lease("work", self._work_size)

    def ensure_reserve_lease(self) -> bool:
        """Pre-lease a reserve block while the DB is alive."""
        return self._new_lease("reserve", self._reserve_size)

    def restore_from_store(self) -> None:
        """On startup: reload open leases from LocalStore into memory."""
        with self._lock:
            for le in self._store.leases_open():
                if le.issued_upto >= le.end_idx:
                    self._store.lease_close(le.lease_id)   # fully issued earlier
                    continue
                al = ActiveLease(
                    lease_id=le.lease_id,
                    kind=le.kind,
                    start=le.start_idx,
                    end=le.end_idx,
                    next_idx=le.issued_upto,
                    domain_offset=self._perm.domain_offset,
                )
                if le.kind == "work":
                    self._work = al
                else:
                    self._reserve = al
                log.info("restored %s lease %d at idx %d", le.kind, le.lease_id, le.issued_upto)

    # ------------------------------------------------------------------
    # Issuing codes
    # ------------------------------------------------------------------

    def _next_from(self, al: ActiveLease) -> IssueResult | None:
        """Advance from the given lease, skipping (and counting) exclusions.
        Must be called with `_lock` held. Closes the lease when it is used up."""
        skipped = 0
        while not al.exhausted:
            idx = al.next_idx
            al.next_idx += 1
            body = self._perm.domain_offset + self._perm.permute(idx)
            if self._is_excluded(body):
                skipped += 1                    # index is consumed, code is not issued
                continue
            self.skipped_excluded_total += skipped
            self._store.lease_advance(al.lease_id, al.next_idx)   # before returning the code
            if al.exhausted:
                self._close_local(al)
            return IssueResult(body=body, index=idx, lease_id=al.lease_id, skipped=skipped)
        self.skipped_excluded_total += skipped
        if skipped:
            self._store.lease_advance(al.lease_id, al.next_idx)
        self._close_local(al)
        return None

    def _close_local(self, al: ActiveLease) -> None:
        """Mark a fully used lease closed in SQLite (syncer sends do_close, then prunes)."""
        try:
            self._store.lease_close(al.lease_id)
            self.leases_closed_total += 1
        except Exception as exc:
            log.warning("lease_close(%d) failed: %s", al.lease_id, type(exc).__name__)

    def _from_kind(self, kind: str) -> IssueResult | None:
        with self._lock:
            al = self._work if kind == "work" else self._reserve
            if al is not None and not al.exhausted:
                return self._next_from(al)
            return None

    def issue_one(self) -> IssueResult | None:
        """
        Next available SNILS body, or None (domain exhausted / DB down and the
        reserve is empty). Order: work lease -> new work lease -> reserve.
        """
        r = self._from_kind("work")
        if r is not None:
            return r
        if self._new_lease("work", self._work_size):
            r = self._from_kind("work")
            if r is not None:
                return r
        return self._from_kind("reserve")

    def issue_many(self, n: int) -> list[IssueResult]:
        """Issue up to n codes. May return fewer if the pool runs dry."""
        out: list[IssueResult] = []
        for _ in range(n):
            r = self.issue_one()
            if r is None:
                break
            out.append(r)
        return out

    # ------------------------------------------------------------------
    # Status helpers (for /v1/status and governor)
    # ------------------------------------------------------------------

    def status(self) -> dict:
        with self._lock:
            def _info(al: ActiveLease | None) -> dict | None:
                if al is None:
                    return None
                return {
                    "lease_id": al.lease_id,
                    "kind": al.kind,
                    "start": al.start,
                    "end": al.end,
                    "next_idx": al.next_idx,
                    "remaining": al.remaining,
                }

            return {
                "work": _info(self._work),
                "reserve": _info(self._reserve),
                "excluded_count": len(self._excluded),
                "skipped_excluded_total": self.skipped_excluded_total,
                "leases_closed_total": self.leases_closed_total,
                "verified": self._verified,
                "db_state": self._db.state.value,
            }
