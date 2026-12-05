"""
RAM / resource governor.

Thresholds (percent of configured ceiling, default 512 MB):
  50 %  → flush + drop expired job results
  75 %  → pause generator (no new codes), evict codes of finished jobs, flush
  85 %  → stop the oldest running job with reason 'ram_pressure', then as 75 %

Order of actions at 75 % and 85 %: stop (85 % only), pause, evict, flush.
Flush runs at most once per `flush_min_interval_sec` (60 s) and never walks the
database recovery ladder. check() is called only by the governor's own thread.

CPU is throttled via the rate parameter of 'run' jobs, not by measuring psutil.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from app.jobs import JobManager, JobStatus
from app.security import safe_exc_summary
from app.syncer import Syncer

log = logging.getLogger(__name__)


def _rss_mb() -> float:
    """Current process RSS in megabytes (Linux)."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    # value is in kB
                    kb = int(line.split()[1])
                    return kb / 1024.0
    except Exception:
        pass
    # Fallback: rough estimate via resource module
    try:
        import resource
        # ru_maxrss is kB on Linux
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    except Exception:
        return 0.0


@dataclass
class GovernorStatus:
    rss_mb: float
    ceiling_mb: float
    pct: float
    level: str          # ok | flush | pause | stop
    actions: list[str]


class Governor:
    def __init__(
        self,
        jobs: JobManager,
        syncer: Syncer,
        *,
        ceiling_mb: int = 512,
        flush_pct: int = 50,
        pause_pct: int = 75,
        stop_pct: int = 85,
        check_interval_sec: float = 5.0,
        flush_min_interval_sec: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._jobs = jobs
        self._syncer = syncer
        self._ceiling = float(ceiling_mb)
        self._flush_pct = flush_pct
        self._pause_pct = pause_pct
        self._stop_pct = stop_pct
        self._interval = check_interval_sec
        self._flush_min = flush_min_interval_sec
        self._clock = clock
        self._last_flush_at: float | None = None

        self._lock = threading.Lock()
        self._paused = False
        self._last_status: GovernorStatus | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="governor", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
            self._thread = None

    @property
    def paused(self) -> bool:
        with self._lock:
            return self._paused

    def is_paused(self) -> bool:
        """Pause check for JobManager.set_pause_check()."""
        return self.paused

    def status(self) -> dict[str, Any]:
        with self._lock:
            s = self._last_status
        if s is None:
            return {"rss_mb": _rss_mb(), "level": "unknown"}
        return {
            "rss_mb": round(s.rss_mb, 1),
            "ceiling_mb": s.ceiling_mb,
            "pct": round(s.pct, 1),
            "level": s.level,
            "paused": self.paused,
            "actions": s.actions,
        }

    # ------------------------------------------------------------------
    # Core logic
    # ------------------------------------------------------------------

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.check()
            except Exception as exc:
                log.error("governor check failed: %s", safe_exc_summary(exc))
            self._stop.wait(self._interval)

    def check(self) -> GovernorStatus:
        rss = _rss_mb()
        pct = (rss / self._ceiling) * 100.0 if self._ceiling > 0 else 0.0
        actions: list[str] = []
        level = "ok"

        if pct >= self._stop_pct:
            level = "stop"
            actions += self._action_stop()
            actions += self._action_pause(True)
            actions += self._action_evict_codes()
            actions += self._action_flush()
        elif pct >= self._pause_pct:
            level = "pause"
            actions += self._action_pause(True)
            actions += self._action_evict_codes()
            actions += self._action_flush()
        elif pct >= self._flush_pct:
            level = "flush"
            actions += self._action_pause(False)
            actions += self._action_flush()
            actions += self._action_purge_jobs()
        else:
            actions += self._action_pause(False)

        st = GovernorStatus(
            rss_mb=rss,
            ceiling_mb=self._ceiling,
            pct=pct,
            level=level,
            actions=actions,
        )
        with self._lock:
            self._last_status = st
        if actions:
            log.info("governor %s (%.0f%% RSS) actions=%s", level, pct, actions)
        return st

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------

    def _action_flush(self) -> list[str]:
        """Flush at most once per flush_min_interval_sec (no recovery ladder)."""
        now = self._clock()
        if self._last_flush_at is not None and now - self._last_flush_at < self._flush_min:
            return []
        self._last_flush_at = now
        try:
            self._syncer.force_flush()
            return ["flush"]
        except Exception as exc:
            log.warning("governor flush failed: %s", type(exc).__name__)
            return ["flush_error"]

    def _action_purge_jobs(self) -> list[str]:
        n = self._jobs.purge_finished(max_age_sec=600)
        return [f"purge_jobs:{n}"] if n else []

    def _action_evict_codes(self) -> list[str]:
        """Drop recent_codes from finished jobs to free RAM."""
        n = 0
        for j in list(self._jobs._jobs.values()):  # noqa: SLF001 — intentional
            if j.status in (JobStatus.DONE, JobStatus.STOPPED, JobStatus.FAILED, JobStatus.EXPIRED):
                if j.recent_codes:
                    j.recent_codes.clear()
                    n += 1
        return [f"evict_codes:{n}"] if n else []

    def _action_pause(self, pause: bool) -> list[str]:
        with self._lock:
            was = self._paused
            self._paused = pause
        if pause and not was:
            return ["pause"]
        if not pause and was:
            return ["resume"]
        return []

    def _action_stop(self) -> list[str]:
        """Stop the oldest running job."""
        active = self._jobs.list_active()
        running = [j for j in active if j.status is JobStatus.RUNNING]
        if not running:
            return []
        # oldest first
        running.sort(key=lambda j: j.created_at)
        victim = running[0]
        self._jobs.request_stop(victim, "ram_pressure")
        return [f"stop_job:{victim.job_id}"]
