"""
FastAPI routers — all public and admin endpoints.
"""

from __future__ import annotations

import time
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.auth import client_ip, require_admin, require_client
from app.db import DbUnavailable
from app.jobs import JobKind, JobManager, QueueFull
from app.statuses import MarkValidationError, clean_source
from app.utils import (
    ChecksumError,
    parse_code_checked,
    format_snils,
    new_request_id,
    parse_snils,
)

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Pydantic models (extra=forbid everywhere)
# ---------------------------------------------------------------------------

class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CreateJobBody(StrictModel):
    kind: Literal["batch", "run"]
    count: int | None = Field(default=None, ge=1, le=1_000_000)
    duration_sec: int | None = Field(default=None, ge=1, le=3600)
    rate: int | str | None = Field(default=None)  # int codes/sec or "max"

    @field_validator("rate")
    @classmethod
    def rate_ok(cls, v):
        if v is None or v == "max":
            return v
        if isinstance(v, str) and v.startswith("every_"):
            return v
        if isinstance(v, (int, float)) and v > 0:
            return int(v)
        raise ValueError("rate must be positive int, 'max', or 'every_N'")


class MarkBody(StrictModel):
    code: str | int
    status: str = Field(..., min_length=1, max_length=64)
    note: str | None = Field(default=None, max_length=500)
    source: str | None = Field(default=None, max_length=64)


class MarksBatchBody(StrictModel):
    items: list[MarkBody] = Field(..., min_length=1, max_length=1000)


class CheckBody(StrictModel):
    code: str | int


class StatusUpsertBody(StrictModel):
    status: str = Field(..., min_length=2, max_length=32)
    description: str = Field(..., min_length=1, max_length=200)
    excludes_generation: bool = False
    requires_note: bool = False
    is_active: bool = True


# ---------------------------------------------------------------------------
# Helpers to access app state
# ---------------------------------------------------------------------------

def _state(request: Request):
    return request.app.state


def _jobs(request: Request) -> JobManager:
    return request.app.state.jobs


def _db(request: Request):
    return request.app.state.db


def _statuses(request: Request):
    return request.app.state.statuses


def _store(request: Request):
    return request.app.state.store


def _alloc(request: Request):
    return request.app.state.allocator


def _syncer(request: Request):
    return request.app.state.syncer


def _gov(request: Request):
    return request.app.state.governor


def _error(code: str, status_code: int = 400, **extra: Any) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail={"error": code, "request_id": new_request_id(), **extra},
    )


def _db_call(fn, *args, **kwargs):
    """Run a database read/write: DbUnavailable -> 503, anything else -> 500.

    Exception text never reaches the answer or the log (class name only).
    """
    try:
        return fn(*args, **kwargs)
    except DbUnavailable:
        raise _error("db_unavailable", status_code=503) from None
    except HTTPException:
        raise
    except Exception as exc:
        log.error("database call failed: %s", type(exc).__name__)
        raise _error("internal", status_code=500) from None


def _db_online(db) -> bool:
    return db.state.value == "online"


_IDEM_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}", re.ASCII)
_STATUS_RE = re.compile(r"[a-z][a-z0-9_]{1,31}", re.ASCII)
_JOB_ERRORS = frozenset(
    {"invalid_count", "invalid_duration", "invalid_rate", "invalid_kind", "idempotency_conflict"}
)
_PERMANENT_SQLSTATE = ("P0001", "22", "23")


# ---------------------------------------------------------------------------
# Routers
# ---------------------------------------------------------------------------

health_router = APIRouter(tags=["health"])
client_router = APIRouter(tags=["client"], dependencies=[Depends(require_client)])
admin_router = APIRouter(tags=["admin"], dependencies=[Depends(require_admin)])


@health_router.get("/healthz")
def healthz():
    return {"ok": True}


# ---- Jobs -----------------------------------------------------------------

@client_router.post("/v1/jobs", status_code=status.HTTP_202_ACCEPTED)
def create_job(
    body: CreateJobBody,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    if getattr(request.app.state, "shutting_down", False):
        raise _error("shutting_down", status_code=503)
    if idempotency_key is not None and not _IDEM_RE.fullmatch(idempotency_key):
        raise _error("bad_idempotency_key", status_code=422)

    jobs = _jobs(request)
    kind = JobKind(body.kind)
    params: dict[str, Any] = {}
    if kind is JobKind.BATCH:
        if body.count is None:
            raise _error("count_required")
        params["count"] = body.count
    else:
        if body.duration_sec is None:
            raise _error("duration_sec_required")
        params["duration_sec"] = body.duration_sec
        params["rate"] = body.rate

    try:
        job, result = jobs.create(kind, params, idempotency_key=idempotency_key)
    except QueueFull:
        raise _error("queue_full", status_code=429) from None
    except DbUnavailable:
        raise _error("db_unavailable", status_code=503) from None
    except ValueError as exc:
        code = str(exc) if str(exc) in _JOB_ERRORS else "invalid_request"
        raise _error(code, status_code=409 if code == "idempotency_conflict" else 400) from None

    return {
        "result": result,
        "job_id": str(job.job_id),
        "status": job.status.value,
    }


@client_router.get("/v1/jobs/{job_id}")
def get_job(
    job_id: uuid.UUID,
    request: Request,
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
):
    jobs = _jobs(request)
    job = jobs.get(job_id)
    if job is not None:
        return jobs.public_dict(job, offset=offset, limit=limit)

    row = _db_call(_db(request).get_job, job_id)
    if row is None:
        raise _error("job_not_found", status_code=404)
    return {
        "job_id": str(row["job_id"]),
        "kind": row["kind"],
        "status": row["status"],
        "requested": row["requested"],
        "generated": row["generated"],
        "params": row["params"],
        "error": row["error"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "started_at": None,
        "finished_at": row["finished_at"].isoformat() if row["finished_at"] else None,
        "elapsed_sec": None,
        "speed_per_sec": None,
        "codes": [],
        "source": "postgres",
    }


@client_router.post("/v1/jobs/{job_id}/stop")
def stop_job(job_id: uuid.UUID, request: Request):
    ok = _jobs(request).stop_job(job_id)
    if not ok:
        raise _error("job_not_found", status_code=404)
    return {"ok": True, "job_id": str(job_id)}


# ---- Status / check -------------------------------------------------------

@client_router.get("/v1/status")
def status_endpoint(request: Request):
    """Memory and SQLite only: never touches Postgres."""
    syncer = _syncer(request)
    alloc_st = _alloc(request).status()
    store_st = {k: v for k, v in _store(request).stats().items() if k != "path"}
    return {
        "db_state": alloc_st.get("db_state"),
        "verified": bool(getattr(_state(request), "verified", alloc_st.get("verified"))),
        "allocator": alloc_st,
        "governor": _gov(request).status(),
        "store": store_st,
        "outbox": {
            "count": store_st.get("outbox_marks"),
            "dead_total": store_st.get("outbox_dead_total"),
        },
        "last_flush": {
            "at": syncer.last_flush_at,
            "ok": syncer.last_flush_ok,
            "error": syncer.last_flush_error,
        },
        "next_index": syncer.next_index,
        "next_index_at": syncer.next_index_at,
        "client_ip": client_ip(request),       # the caller's own address as this service sees it
        "active_jobs": len(_jobs(request).list_active()),
        "last_audit": syncer.last_audit,
    }


def _issued_state(request: Request, body: int) -> tuple[str | None, bool]:
    """(issued_state, db_available). issued_state: issued | leased | never |
    outside_domain, or None when Postgres cannot answer."""
    perm = request.app.state.permutation
    rel = body - perm.domain_offset
    db = _db(request)
    online = _db_online(db)
    if not 0 <= rel < perm.domain_size:
        return "outside_domain", online                  # no database round trip
    if not online:
        return None, False
    try:
        return _db_call(db.index_state, perm.invert(rel)), True
    except HTTPException as exc:
        if exc.status_code == 503:
            return None, False
        raise


CHECK_SLOW_FIRST_READ_S = 2.0


@client_router.post("/v1/check")
def check_code(body: CheckBody, request: Request):
    parsed = _parse_code(body.code)
    started = time.monotonic()
    issued, available = _issued_state(request, parsed.body)
    slow = time.monotonic() - started > CHECK_SLOW_FIRST_READ_S

    current = None
    if available and slow:
        available = False       # DB is struggling: skip the second read, answer within ~one timeout
    elif available:
        try:
            current = _db_call(_db(request).code_current, parsed.body)
        except HTTPException as exc:
            if exc.status_code != 503:
                raise
            available = False
    return {
        "body": parsed.body,
        "formatted": format_snils(parsed.body),
        "checksum": "valid" if parsed.has_checksum else "absent",
        "issued_state": issued,
        "current_status": current,
        "db_available": available,
    }


@client_router.get("/v1/statuses")
def list_statuses(request: Request):
    return {"statuses": _db_call(_db(request).list_status_dict)}


# ---- Marks ----------------------------------------------------------------

def _parse_code(value: Any):
    """Code -> ParsedSnils, or HTTPException (400 invalid_format / 422 bad_checksum)."""
    try:
        return parse_code_checked(value)
    except ChecksumError as exc:
        raise _error("bad_checksum", status_code=422, expected=exc.expected)
    except ValueError:
        raise _error("invalid_format")


def _item_error(value: Any) -> str | None:
    try:
        parse_code_checked(value)
    except ChecksumError:
        return "bad_checksum"
    except ValueError:
        return "invalid_format"
    return None


@client_router.post("/v1/marks")
def add_mark(body: MarkBody, request: Request):
    parsed = _parse_code(body.code)
    try:
        status_, note, normalized = _statuses(request).normalize(body.status, body.note)
    except MarkValidationError as exc:
        raise _error(exc.code, status_code=422)
    source = clean_source(body.source)

    db = _db(request)
    store = _store(request)

    if _db_online(db):
        try:
            res = db.add_mark(parsed.body, status_, note, source)
            if normalized and isinstance(res, dict):
                res = {**res, "normalized": True}      # SQL only sees the already-normalized 'other'
            return res
        except DbUnavailable:
            pass                                  # queue below
        except Exception as exc:
            log.error("add_mark failed: %s", type(exc).__name__)
            raise _error("internal", status_code=500)

    mid = store.outbox_enqueue(parsed.body, status_, note, source)
    if mid is None:
        raise _error("outbox_full", status_code=503)
    return {"result": "queued", "outbox_id": mid, "status": status_, "normalized": normalized}


@client_router.post("/v1/marks/batch")
def add_marks_batch(body: MarksBatchBody, request: Request):
    cache = _statuses(request)
    accepted: list[dict[str, Any]] = []
    origin: list[int] = []                         # position in the request of each accepted item
    meta: list[tuple[str, bool]] = []
    rejected: list[dict[str, Any]] = []
    for idx, it in enumerate(body.items):
        err = _item_error(it.code)
        if err is None:
            try:
                status_, note, normalized = cache.normalize(it.status, it.note)
            except MarkValidationError as exc:
                err = exc.code
        if err is not None:
            rejected.append({"index": idx, "error": err})
            continue
        accepted.append({
            "code": parse_snils(it.code).body,
            "status": status_,
            "note": note,
            "source": clean_source(it.source),
        })
        origin.append(idx)
        meta.append((status_, normalized))

    if not accepted:
        # HTTPException bodies are whitelisted (no lists), so answer directly.
        return JSONResponse(
            status_code=422,
            content={"error": "no_valid_items", "request_id": new_request_id(),
                     "accepted": 0, "rejected": rejected},
        )

    db = _db(request)
    if _db_online(db):
        try:
            res = db.add_marks_batch(accepted)
        except DbUnavailable:
            res = None
        except Exception as exc:
            log.error("add_marks_batch failed: %s", type(exc).__name__)
            raise _error("internal", status_code=500)
        if res is not None:
            items = []
            for it in res.get("items") or []:
                pos = int(it.get("i", 0)) - 1
                if 0 <= pos < len(origin):
                    item = {**it, "index": origin[pos]}
                    if meta[pos][1]:
                        item["normalized"] = True      # same reason as in add_mark
                    items.append(item)
            return {
                "accepted": len(accepted),
                "rejected": rejected,
                "created": res.get("created", 0),
                "unchanged": res.get("unchanged", 0),
                "failed": res.get("failed", 0),
                "items": items,
            }

    queued, dropped = _store(request).outbox_enqueue_many(
        [(a["code"], a["status"], a["note"], a["source"]) for a in accepted]
    )
    if queued == 0:
        raise _error("outbox_full", status_code=503)
    return {
        "result": "queued",
        "accepted": len(accepted),
        "rejected": rejected,
        "queued": queued,
        "dropped": dropped,
    }


@client_router.post("/v1/marks/lookup")
def marks_lookup(body: CheckBody, request: Request):
    parsed = _parse_code(body.code)
    db = _db(request)
    if not _db_online(db):
        # the mark history lives only in Postgres; an empty list would mislead
        raise _error("db_unavailable", status_code=503)
    current = _db_call(db.code_current, parsed.body)
    history = _db_call(db.code_history, parsed.body)
    issued, _ = _issued_state(request, parsed.body)
    return {
        "body": parsed.body,
        "formatted": format_snils(parsed.body),
        "checksum": "valid" if parsed.has_checksum else "absent",
        "issued_state": issued,
        "current": current,
        "history": history or [],
    }


def _parse_since(value: str) -> datetime:
    try:
        dt = datetime.fromisoformat(value.strip())
    except (ValueError, AttributeError):
        raise _error("bad_since", status_code=422) from None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


@client_router.get("/v1/marks")
def list_marks(
    request: Request,
    status_filter: str | None = Query(default=None, alias="status"),
    since: str | None = None,
    limit: int = Query(100, ge=1, le=1000),
):
    # validate everything before the database is touched
    if status_filter is not None and not _STATUS_RE.fullmatch(status_filter):
        raise _error("bad_status", status_code=422)
    since_dt = _parse_since(since) if since else None
    rows = _db_call(_db(request).list_marks, status_filter, since_dt, limit)
    return {"marks": rows or []}


@client_router.get("/v1/stats/marks")
def marks_stats(request: Request):
    return _db_call(_db(request).mark_stats)


# ---- Admin ----------------------------------------------------------------

@admin_router.post("/v1/admin/flush")
def admin_flush(request: Request):
    syncer = _syncer(request)
    result = syncer.force_flush()
    result["exclusions"] = syncer.refresh_exclusions()   # new exists_external marks apply now, not in <=10 min
    return {"ok": True, **result}


@admin_router.post("/v1/admin/statuses")
def admin_upsert_status(body: StatusUpsertBody, request: Request):
    try:
        _db(request).upsert_status(
            body.status,
            body.description,
            body.excludes_generation,
            body.requires_note,
            body.is_active,
        )
    except DbUnavailable:
        raise _error("db_unavailable", status_code=503) from None
    except Exception as exc:
        sqlstate = str(getattr(exc, "sqlstate", None) or "")
        if sqlstate.startswith(_PERMANENT_SQLSTATE):
            raise _error("status_rejected", status_code=400) from None
        log.error("upsert_status failed: %s", type(exc).__name__)
        raise _error("internal", status_code=500) from None
    _syncer(request).refresh_statuses()            # new/changed status is known at once
    return {"ok": True, "status": body.status}


@admin_router.get("/v1/admin/openapi.json")
def admin_openapi(request: Request):
    return request.app.openapi()
