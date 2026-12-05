"""
Status dictionary cache + normalisation of marks.

`normalize` repeats what SQL `snils.add_mark` does, so a mark that is queued
offline already has the final status/note and the later replay in Postgres
cannot change its meaning:

  - status: lower + trim spaces; unknown (or inactive) -> 'other' with
    note "status=<text> | <note>"
  - note: control characters -> space, trim, empty -> None, max 500
  - requires_note statuses need a note
  - empty status needs a note (becomes 'other')

No database access happens here; the Syncer refreshes the cache.
"""

from __future__ import annotations

import re
import threading
from typing import Any, Iterable

# Used until the first successful load and when the dictionary is unreachable.
# name -> (excludes_generation, requires_note)
BUILTIN: dict[str, tuple[bool, bool]] = {
    "accepted": (False, False),
    "exists_external": (True, False),
    "invalid_external": (True, False),
    "other": (False, True),
}

_CNTRL = re.compile(r"[\x00-\x1f\x7f-\x9f]+")
MAX_STATUS = 64
MAX_NOTE = 500
MAX_SOURCE = 64


class MarkValidationError(ValueError):
    """`code` is the machine code for the API: note_required | status_or_note_required."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _clean(text: str | None) -> str | None:
    """control chars -> space, trim spaces (as SQL btrim), empty -> None."""
    if text is None:
        return None
    out = _CNTRL.sub(" ", text).strip(" ")
    return out or None


def clean_source(source: str | None) -> str | None:
    c = _clean(source)
    return c[:MAX_SOURCE] if c else None


class StatusCache:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._d: dict[str, tuple[bool, bool]] = dict(BUILTIN)
        self.loaded = False

    def snapshot(self) -> dict[str, tuple[bool, bool]]:
        with self._lock:
            return dict(self._d)

    def update(self, rows: Iterable[dict[str, Any]]) -> int:
        """Replace the cache from `list_status_dict()` rows. Returns the status count."""
        new: dict[str, tuple[bool, bool]] = {}
        for r in rows:
            if not r.get("is_active", True):
                continue
            name = str(r.get("status", "")).strip().lower()
            if not name:
                continue
            new[name] = (bool(r.get("excludes_generation")), bool(r.get("requires_note")))
        if not new:
            new = dict(BUILTIN)
        new.setdefault("other", BUILTIN["other"])
        with self._lock:
            self._d = new
            self.loaded = True
        return len(new)

    def normalize(self, status: str | None, note: str | None) -> tuple[str, str | None, bool]:
        """-> (status, note, normalized). Raises MarkValidationError."""
        v_in = (status or "").strip(" ").lower()
        v_note = _clean(note)

        entry = None
        if v_in:
            with self._lock:
                entry = self._d.get(v_in)

        if entry is None:
            if not v_in and v_note is None:
                raise MarkValidationError("status_or_note_required")
            normalized = bool(v_in)
            if v_in:
                tag = "status=" + _CNTRL.sub(" ", v_in)[:MAX_STATUS]
                v_note = f"{tag} | {v_note}" if v_note else tag
            v_status = "other"
            requires = True
        else:
            v_status = v_in
            requires = entry[1]
            normalized = False

        if v_note is not None:
            v_note = v_note[:MAX_NOTE]
        if requires and v_note is None:
            raise MarkValidationError("note_required")
        return v_status, v_note, normalized
