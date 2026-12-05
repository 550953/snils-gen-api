"""app.statuses: must behave like SQL snils.add_mark normalisation."""

from __future__ import annotations

import pytest

from app.statuses import BUILTIN, MarkValidationError, StatusCache, clean_source


@pytest.fixture
def cache() -> StatusCache:
    return StatusCache()


def test_builtin_minimum_is_there_before_any_load(cache):
    assert set(cache.snapshot()) == set(BUILTIN)
    assert not cache.loaded


def test_known_status_is_lowercased_and_trimmed(cache):
    assert cache.normalize("  Accepted ", None) == ("accepted", None, False)


def test_known_status_keeps_cleaned_note(cache):
    assert cache.normalize("accepted", "  ok\r\nfine\x00 ") == ("accepted", "ok fine", False)


def test_empty_note_becomes_none(cache):
    assert cache.normalize("accepted", "   \n ")[1] is None


def test_unknown_status_becomes_other_with_original_text(cache):
    st, note, norm = cache.normalize("Weird Status", "n1")
    assert (st, note, norm) == ("other", "status=weird status | n1", True)


def test_unknown_status_without_note_still_gets_the_tag(cache):
    assert cache.normalize("nope", None) == ("other", "status=nope", True)


def test_unknown_status_tag_cut_to_64_and_control_chars_replaced(cache):
    st, note, _ = cache.normalize("a" * 100 + "\n", None)
    assert note == "status=" + "a" * 64


def test_other_requires_a_note(cache):
    with pytest.raises(MarkValidationError) as e:
        cache.normalize("other", None)
    assert e.value.code == "note_required"
    assert cache.normalize("other", "text") == ("other", "text", False)


def test_empty_status_needs_a_note(cache):
    with pytest.raises(MarkValidationError) as e:
        cache.normalize("  ", None)
    assert e.value.code == "status_or_note_required"
    assert cache.normalize("", "just a note") == ("other", "just a note", False)


def test_note_cut_to_500(cache):
    assert len(cache.normalize("accepted", "x" * 900)[1]) == 500
    st, note, _ = cache.normalize("unknown_one", "y" * 900)
    assert len(note) == 500 and note.startswith("status=unknown_one | ")


def test_update_from_dictionary_rows(cache):
    n = cache.update([
        {"status": "accepted", "excludes_generation": False, "requires_note": False},
        {"status": "needs_review", "excludes_generation": False, "requires_note": True},
        {"status": "old", "is_active": False},
    ])
    assert n == 3 and cache.loaded                      # accepted, needs_review + implicit other
    with pytest.raises(MarkValidationError):
        cache.normalize("needs_review", None)
    assert cache.normalize("old", "x")[0] == "other"    # inactive == unknown
    assert cache.normalize("exists_external", "x")[0] == "other"   # not in the new dictionary


def test_update_with_empty_rows_falls_back_to_builtin(cache):
    cache.update([{"status": "x"}])
    cache.update([])
    assert set(cache.snapshot()) == set(BUILTIN)


def test_clean_source():
    assert clean_source("  a\nb ") == "a b"
    assert clean_source("   ") is None and clean_source(None) is None
    assert len(clean_source("s" * 100)) == 64
