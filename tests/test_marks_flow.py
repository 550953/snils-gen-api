"""Marks end to end at handler level: normalisation -> API answer -> outbox -> drain.

app.api is imported through tests/fastapi_stub.py when fastapi is not installed;
with real fastapi the handlers are called the same way (plain functions).
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.allocator import Allocator
from app.db import Database, DbState, DbUnavailable
from app.permutation import Permutation
from app.statuses import StatusCache
from app.store import LocalStore
from app.syncer import Syncer
from app.utils import format_snils, snils_checksum
from tests.fastapi_stub import load_api
from tests.resp import payload

api = load_api()

GOOD = format_snils(123456789)                       # '123-456-789 NN' with a right control number
BAD = GOOD[:-2] + f"{(snils_checksum(123456789) + 1) % 100:02d}"


@pytest.fixture
def env(tmp_path: Path):
    store = LocalStore(tmp_path / "m.db", max_outbox=5)
    db = MagicMock(spec=Database)
    db.state = DbState.ONLINE
    db.add_mark.side_effect = lambda b, s, n, src: {"result": "created", "status": s, "normalized": False}
    cache = StatusCache()
    req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(db=db, store=store, statuses=cache)))
    yield req, db, store, cache
    store.close()


def _offline(db):
    db.state = DbState.DEGRADED


def _err(exc_info):
    return exc_info.value.status_code, exc_info.value.detail["error"]


# ---- single mark ------------------------------------------------------------


def test_online_mark_is_normalised_before_the_database(env):
    req, db, store, _ = env
    r = api.add_mark(api.MarkBody(code=GOOD, status=" Accepted ", note="  ok\n", source="s\n1"), req)
    db.add_mark.assert_called_once_with(123456789, "accepted", "ok", "s 1")
    assert r["result"] == "created"


def test_other_without_note_is_422_and_not_queued(env):
    req, db, store, _ = env
    _offline(db)
    with pytest.raises(Exception) as e:
        api.add_mark(api.MarkBody(code=GOOD, status="other"), req)
    assert _err(e) == (422, "note_required")
    assert store.outbox_count() == 0


def test_offline_unknown_status_is_queued_normalised(env):
    req, db, store, _ = env
    _offline(db)
    r = api.add_mark(api.MarkBody(code=GOOD, status="Mystery", note="why"), req)
    assert r["result"] == "queued" and r["normalized"] is True and r["status"] == "other"
    m = store.outbox_fetch_ready(5)[0]
    assert (m.snils_body, m.status, m.note) == (123456789, "other", "status=mystery | why")
    db.add_mark.assert_not_called()


def test_wrong_checksum_422_and_bad_format_400(env):
    req, *_ = env
    with pytest.raises(Exception) as e:
        api.add_mark(api.MarkBody(code=BAD, status="accepted"), req)
    assert _err(e) == (422, "bad_checksum") and e.value.detail["expected"] == snils_checksum(123456789)
    with pytest.raises(Exception) as e:
        api.add_mark(api.MarkBody(code="12-3", status="accepted"), req)
    assert _err(e) == (400, "invalid_format")


def test_database_unavailable_midway_queues(env):
    req, db, store, _ = env
    db.add_mark.side_effect = DbUnavailable("down")
    r = api.add_mark(api.MarkBody(code=GOOD, status="accepted"), req)
    assert r["result"] == "queued" and store.outbox_count() == 1


def test_other_database_error_is_500_and_not_queued(env):
    req, db, store, _ = env
    db.add_mark.side_effect = RuntimeError("secret 123456789")
    with pytest.raises(Exception) as e:
        api.add_mark(api.MarkBody(code=GOOD, status="accepted"), req)
    assert _err(e) == (500, "internal")
    assert "123456789" not in str(e.value.detail)
    assert store.outbox_count() == 0


def test_queue_full_is_503(env):
    req, db, store, _ = env
    _offline(db)
    for i in range(5):
        store.outbox_enqueue(i, "accepted")
    with pytest.raises(Exception) as e:
        api.add_mark(api.MarkBody(code=GOOD, status="accepted"), req)
    assert _err(e) == (503, "outbox_full")


# ---- batch -------------------------------------------------------------------


def _batch(*pairs):
    return api.MarksBatchBody(items=[api.MarkBody(code=c, status=s, note=n) for c, s, n in pairs])


def test_batch_rejects_bad_items_and_reports_indices(env):
    req, db, store, _ = env
    _offline(db)
    r = api.add_marks_batch(
        _batch((GOOD, "accepted", None), (BAD, "accepted", None), ("zz", "accepted", None), (GOOD, "other", None)),
        req,
    )
    assert r["accepted"] == 1 and r["queued"] == 1 and r["dropped"] == 0
    assert r["rejected"] == [
        {"index": 1, "error": "bad_checksum"},
        {"index": 2, "error": "invalid_format"},
        {"index": 3, "error": "note_required"},
    ]


def test_batch_with_nothing_accepted_is_422_with_rejected_list(env):
    req, db, store, _ = env
    r = api.add_marks_batch(_batch((BAD, "accepted", None), (GOOD, "other", None)), req)
    assert r.status_code == 422
    assert payload(r)["error"] == "no_valid_items" and payload(r)["accepted"] == 0
    assert [x["index"] for x in payload(r)["rejected"]] == [0, 1]
    assert store.outbox_count() == 0 and not db.add_marks_batch.called


def test_batch_online_maps_item_indices_back_to_the_request(env):
    req, db, store, _ = env
    db.add_marks_batch.return_value = {
        "created": 1, "unchanged": 1, "failed": 0, "errors": [],
        "items": [{"i": 1, "result": "created", "status": "accepted", "normalized": False, "error": None},
                  {"i": 2, "result": "unchanged", "status": "other", "normalized": True, "error": None}],
    }
    r = api.add_marks_batch(_batch(("zz", "accepted", None), (GOOD, "accepted", None), (GOOD, "weird", "n")), req)
    sent = db.add_marks_batch.call_args[0][0]
    assert [(s["status"], s["note"]) for s in sent] == [("accepted", None), ("other", "status=weird | n")]
    assert [i["index"] for i in r["items"]] == [1, 2]
    assert r["rejected"] == [{"index": 0, "error": "invalid_format"}]


def test_batch_overflow_reports_queued_and_dropped_and_503_only_if_none_fit(env):
    req, db, store, _ = env                           # max_outbox = 5
    _offline(db)
    r = api.add_marks_batch(_batch(*[(GOOD, "accepted", None)] * 7), req)
    assert (r["queued"], r["dropped"], r["accepted"]) == (5, 2, 7)
    with pytest.raises(Exception) as e:
        api.add_marks_batch(_batch((GOOD, "accepted", None)), req)
    assert _err(e) == (503, "outbox_full")


def test_batch_database_unavailable_midway_queues(env):
    req, db, store, _ = env
    db.add_marks_batch.side_effect = DbUnavailable("down")
    r = api.add_marks_batch(_batch((GOOD, "accepted", None)), req)
    assert r["result"] == "queued" and store.outbox_count() == 1


# ---- outage -> recovery ------------------------------------------------------


def test_offline_marks_are_replayed_in_order_after_recovery(env, tmp_path):
    req, db, store, cache = env
    _offline(db)
    for st, note in (("accepted", None), ("Odd", "n1"), ("exists_external", None)):
        api.add_mark(api.MarkBody(code=GOOD, status=st, note=note), req)
    assert store.outbox_count() == 3

    db.state = DbState.ONLINE
    seen = []
    db.add_marks_batch.side_effect = lambda items: (
        seen.extend(items)
        or {"created": 3, "unchanged": 0, "failed": 0, "errors": [],
            "items": [{"i": i, "result": "created"} for i in range(1, len(items) + 1)]}
    )
    sy = Syncer(db, store, Allocator(db, store, Permutation(b"s", domain_size=1000, rounds=4), instance_id="t"))
    r = sy.drain_outbox()
    assert r["sent"] == 3 and store.outbox_count() == 0
    assert [s["status"] for s in seen] == ["accepted", "other", "exists_external"]
    assert seen[1]["note"] == "status=odd | n1"


def test_unknown_status_keeps_normalized_flag_when_db_answers(env):
    req, db, store, _ = env
    db.add_mark.return_value = {"result": "created", "status": "other", "normalized": False}
    r = api.add_mark(api.MarkBody(code=GOOD, status="totally-unknown-status"), req)
    assert r["normalized"] is True
