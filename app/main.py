"""
Application entrypoint: FastAPI app + lifespan wiring.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, ORJSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import __version__
from app.allocator import Allocator
from app.api import admin_router, client_router, health_router
from app.config import Settings, get_settings
from app.db import Database
from app.governor import Governor
from app.jobs import JobManager
from app.permutation import Permutation, compute_seed_fp
from app.security import (
    BodyLimitMiddleware,
    safe_exc_summary,
    sanitize_http_error,
    sanitize_validation_errors,
)
from app.statuses import StatusCache
from app.store import LocalStore
from app.syncer import Syncer
from app.utils import new_request_id
from app.verify import StateMismatch, verify_generator_state

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

def _setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stdout,
    )
    # Quiet noisy libraries
    logging.getLogger("psycopg").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)


log = logging.getLogger("app.main")

# ---------------------------------------------------------------------------
# Background tick loop
# ---------------------------------------------------------------------------

class _Background:
    """Syncer tick loop. The governor has its own thread (never called from here)."""

    def __init__(self, syncer: Syncer, interval: float = 3.0) -> None:
        self._syncer = syncer
        self._interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="bg-tick", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10)
            self._thread = None

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._syncer.tick(self._stop)   # recover() aborts when _stop is set
            except Exception as exc:
                log.error("syncer.tick failed: %s", safe_exc_summary(exc))
            self._stop.wait(self._interval)


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    _setup_logging(settings.log_level)

    # --- Instance id -------------------------------------------------------
    instance_id = settings.instance_id or f"rnd-{uuid.uuid4().hex[:12]}"
    app.state.instance_id = instance_id
    log.info("starting snils-generator %s instance=%s", __version__, instance_id)

    # --- Local store -------------------------------------------------------
    store = LocalStore(settings.sqlite_path, max_outbox=settings.outbox_max_size)
    store.meta_set("instance_id", instance_id)
    app.state.store = store

    # --- Permutation -------------------------------------------------------
    seed_fp = compute_seed_fp(settings.seed_secret_str)
    stored_fp = store.meta_get("seed_fp")
    if stored_fp and stored_fp != seed_fp:
        log.error(
            "SEED_SECRET fingerprint mismatch: store=%s current=%s",
            stored_fp[:16],
            seed_fp[:16],
        )
        raise RuntimeError("SEED_SECRET does not match previously used fingerprint")
    store.meta_set("seed_fp", seed_fp)

    perm = Permutation(
        seed=settings.seed_secret_str,
        domain_size=settings.domain_size,
        domain_offset=settings.domain_offset,
        rounds=settings.feistel_rounds,
    )
    app.state.permutation = perm
    log.info("permutation ready seed_fp=%s… domain=%d", seed_fp[:16], perm.domain_size)

    # --- Database ----------------------------------------------------------
    db = Database(settings)
    try:
        db.open()  # never blocks > ~10 s; on failure db.state becomes OFFLINE
    except Exception as exc:
        log.error("unexpected error opening database pool: %s", safe_exc_summary(exc))
    if db.state.value != "online":
        log.warning("database not reachable — starting in %s mode", db.state.value.upper())
    app.state.db = db

    # Verify / initialise generator_state.
    # Only DB I/O errors are tolerated here (verification is then deferred and
    # app.state.verified stays False). A MISMATCH is fatal and is NOT caught.
    app.state.verified = False
    if db.state.value == "online":
        gs = None
        try:
            gs = db.get_generator_state()
            if gs is None:
                log.info("generator_state empty — calling init_state")
                gs = db.init_state(
                    settings.domain_size,
                    settings.domain_offset,
                    seed_fp,
                    settings.feistel_rounds,
                )
        except Exception as exc:
            log.error("generator_state read failed — verification deferred: %s", safe_exc_summary(exc))
        if gs is not None:
            verify_generator_state(
                gs,
                domain_size=settings.domain_size,
                domain_offset=settings.domain_offset,
                rounds=settings.feistel_rounds,
                seed_fp=seed_fp,
            )  # raises StateMismatch -> service refuses to start
            app.state.verified = True
            log.info(
                "generator_state ok next_index=%d domain=%d offset=%d",
                gs.next_index,
                gs.domain_size,
                gs.domain_offset,
            )

    # --- Allocator + restore -----------------------------------------------
    def _verify_now() -> bool:
        """Late verification (DB was down at startup). Used as the lease gate:
        no new blocks are leased until the frozen parameters match the config."""
        gs_now = db.get_generator_state()
        if gs_now is None:
            return False
        try:
            verify_generator_state(
                gs_now,
                domain_size=settings.domain_size,
                domain_offset=settings.domain_offset,
                rounds=settings.feistel_rounds,
                seed_fp=seed_fp,
            )
        except StateMismatch as exc:
            log.error("%s", exc)   # message carries no secrets (fingerprint prefixes only)
            raise
        app.state.verified = True
        return True

    allocator = Allocator(
        db,
        store,
        perm,
        instance_id=instance_id,
        work_size=settings.lease_block_size,
        reserve_size=settings.reserve_block_size,
        verified=app.state.verified,
        verifier=_verify_now,
    )
    allocator.restore_from_store()
    app.state.allocator = allocator

    # --- Syncer ------------------------------------------------------------
    syncer = Syncer(
        db,
        store,
        allocator,
        flush_interval_sec=settings.flush_interval_sec,
        verifier=_verify_now,
    )
    app.state.syncer = syncer
    statuses = StatusCache()
    syncer.attach_statuses(statuses)
    app.state.statuses = statuses
    app.state.shutting_down = False

    # Load exclusions once at startup
    if db.state.value == "online":
        try:
            syncer.refresh_statuses()
            n = syncer.refresh_exclusions()
            log.info("loaded %d exclusion codes", n)
            syncer.run_janitor_and_audit()
        except Exception as exc:
            log.error("startup exclusions/audit failed: %s", safe_exc_summary(exc))

    # Pre-lease reserve while online
    if db.state.value == "online":
        allocator.ensure_reserve_lease()
        allocator.ensure_work_lease()

    # --- Jobs --------------------------------------------------------------
    jobs = JobManager(
        db,
        allocator,
        max_concurrent=settings.max_concurrent_jobs,
        max_run_sec=settings.max_run_sec,
        max_queued=settings.max_queued_jobs,
    )
    jobs.start()
    app.state.jobs = jobs
    syncer.attach_jobs(jobs)                # tick() calls jobs.sweep() every minute

    # --- Governor ----------------------------------------------------------
    governor = Governor(
        jobs,
        syncer,
        ceiling_mb=settings.ram_ceiling_mb,
        flush_pct=settings.ram_flush_pct,
        pause_pct=settings.ram_pause_pct,
        stop_pct=settings.ram_stop_pct,
    )
    jobs.set_pause_check(governor.is_paused)
    governor.start()
    app.state.governor = governor

    # --- Background tick ---------------------------------------------------
    bg = _Background(syncer, interval=3.0)
    bg.start()
    app.state.background = bg

    log.info("startup complete")

    try:
        yield
    finally:
        log.info("shutdown started")
        # 1. Stop accepting new work (POST /v1/jobs answers 503 shutting_down)
        app.state.shutting_down = True
        governor.stop()
        jobs.stop()                      # running/queued jobs -> STOPPED (shutdown)
        bg.stop()
        # 2. One final flush, never longer than ~10 s even with a dead database
        try:
            result = syncer.final_flush(budget_sec=10.0)
            log.info("final flush: %s", result)
        except Exception as exc:
            log.error("final flush failed: %s", safe_exc_summary(exc))
        # 3. Close resources
        db.close()
        store.close()
        log.info("shutdown complete")


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------

def create_app(settings: Settings | None = None) -> FastAPI:
    if settings is None:
        settings = get_settings()
    settings.assert_keys_distinct()          # a client key must not open the admin endpoints

    app = FastAPI(
        title="SNILS Generator",
        version=__version__,
        default_response_class=ORJSONResponse,
        docs_url="/docs" if settings.enable_docs else None,
        redoc_url="/redoc" if settings.enable_docs else None,
        openapi_url="/openapi.json" if settings.enable_docs else None,
        lifespan=lifespan,
    )
    app.state.settings = settings

    # Routers
    app.include_router(health_router)
    app.include_router(client_router)
    app.include_router(admin_router)

    # Minimal CORS (not really needed for curl/API-key clients)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[],
        allow_methods=["GET", "POST"],
        allow_headers=["X-API-Key", "Idempotency-Key", "Content-Type"],
    )
    # Added last = outermost: oversized bodies are refused before anything else runs.
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.request_body_max_bytes)

    # ---- Exception handlers (never leak internals or user input) -----------

    @app.exception_handler(StarletteHTTPException)
    async def http_handler(request: Request, exc: StarletteHTTPException):
        headers = {
            k: v
            for k, v in (getattr(exc, "headers", None) or {}).items()
            if k.lower() in ("retry-after", "www-authenticate")
        }
        return JSONResponse(
            status_code=exc.status_code,
            content=sanitize_http_error(exc.status_code, exc.detail),
            headers=headers or None,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request: Request, exc: RequestValidationError):
        # No `input`, `ctx`, `url` or `msg`: only where and what kind of error.
        return JSONResponse(
            status_code=422,
            content={
                "error": "validation_error",
                "request_id": new_request_id(),
                "detail": sanitize_validation_errors(exc.errors()),
            },
        )

    @app.exception_handler(Exception)
    async def generic_handler(request: Request, exc: Exception):
        rid = new_request_id()
        # Class and location only: the message may hold a DSN, a key or a code.
        log.error("unhandled error request_id=%s: %s", rid, safe_exc_summary(exc))
        return JSONResponse(
            status_code=500,
            content={"error": "internal", "request_id": rid},
        )

    return app


# Module-level app for uvicorn
app = create_app()
