"""Unit tests for app.utils (no external deps)."""

from __future__ import annotations

import pytest

from app.utils import (
    format_snils,
    parse_snils,
    snils_checksum,
    validate_snils_checksum,
)


def test_checksum_known_values():
    # Classic examples used in many Russian docs
    assert snils_checksum(112233445) == 95
    assert snils_checksum(1) == 1
    assert snils_checksum(0) == 0


def test_format_snils():
    assert format_snils(112233445) == "112-233-445 95"
    assert format_snils(112233445, with_checksum=False) == "112-233-445"
    assert format_snils(1) == "000-000-001 01"


def test_parse_body_only():
    p = parse_snils("112233445")
    assert p.body == 112233445
    assert p.checksum is None
    assert not p.has_checksum

    p = parse_snils(112233445)
    assert p.body == 112233445


def test_parse_with_separators_and_checksum():
    for raw in (
        "112-233-445 95",
        "112-233-445-95",
        "11223344595",
        "112 233 445 95",
    ):
        p = parse_snils(raw)
        assert p.body == 112233445
        assert p.checksum == 95
        assert p.has_checksum


def test_validate_checksum():
    assert validate_snils_checksum(112233445, 95)
    assert not validate_snils_checksum(112233445, 00)


def test_parse_invalid():
    with pytest.raises(ValueError):
        parse_snils("abc")
    with pytest.raises(ValueError):
        parse_snils("123")
    with pytest.raises(ValueError):
        parse_snils(10**10)


def test_parse_rejects_non_ascii_digits():
    with pytest.raises(ValueError):
        parse_snils("١٢٣٤٥٦٧٨٩")
    with pytest.raises(ValueError):
        parse_snils("١٢٣-٤٥٦-٧٨٩ ٠١")


def test_parse_rejects_newline_and_tab():
    for bad in ("123456789\n01", "123456789\t01", "123456789\n", "123\n456\n789"):
        with pytest.raises(ValueError):
            parse_snils(bad)


def test_parse_code_checked():
    from app.utils import ChecksumError, parse_code_checked

    assert parse_code_checked("112-233-445 95").body == 112233445
    assert parse_code_checked("112233445").checksum is None
    with pytest.raises(ChecksumError) as ei:
        parse_code_checked("112-233-445 00")
    assert ei.value.expected == 95
    assert isinstance(ei.value, ValueError)
    with pytest.raises(ValueError):
        parse_code_checked("abc")
