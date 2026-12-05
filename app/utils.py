"""Pure helpers: SNILS parsing/validation, request IDs, small utilities."""

from __future__ import annotations

import re
import uuid
from typing import NamedTuple


# ---------------------------------------------------------------------------
# SNILS control number (Russian standard)
# ---------------------------------------------------------------------------

def snils_checksum(body9: int) -> int:
    """
    Compute 2-digit control number for a 9-digit SNILS body.
    body9 is an integer 0 .. 999_999_999.
    Algorithm: weighted sum of digits (9..1), mod 101, special cases for 100/101.
    """
    if not (0 <= body9 <= 999_999_999):
        raise ValueError("body9 out of range")
    s = f"{body9:09d}"
    total = sum(int(d) * w for d, w in zip(s, range(9, 0, -1)))
    remainder = total % 101
    if remainder in (100, 101):
        return 0
    return remainder


def format_snils(body9: int, with_checksum: bool = True) -> str:
    """Return canonical string 'XXX-XXX-XXX YY' or 'XXX-XXX-XXX'."""
    s = f"{body9:09d}"
    base = f"{s[0:3]}-{s[3:6]}-{s[6:9]}"
    if with_checksum:
        return f"{base} {snils_checksum(body9):02d}"
    return base


class ParsedSnils(NamedTuple):
    body: int          # 0..999999999
    checksum: int | None
    raw: str
    has_checksum: bool


_SNILS_RE = re.compile(
    r"""
    ^[ ]*
    (\d{3})[ \-]?(\d{3})[ \-]?(\d{3})   # 9 digits, optional space/hyphen separators
    (?:[ \-]?(\d{2}))?                   # optional 2-digit checksum
    [ ]*\Z
    """,
    re.VERBOSE | re.ASCII,
)


def parse_snils(value: str | int) -> ParsedSnils:
    """
    Accept:
      - int 0..999999999 (body only)
      - '123456789'
      - '123-456-789'
      - '12345678901'
      - '123-456-789 01'
      - '123-456-789-01'
    Returns ParsedSnils. Raises ValueError on bad format.
    Does NOT validate checksum here (caller decides).
    """
    if isinstance(value, int):
        if not (0 <= value <= 999_999_999):
            raise ValueError("code out of range")
        return ParsedSnils(body=value, checksum=None, raw=str(value), has_checksum=False)

    text = str(value).strip(" ")
    m = _SNILS_RE.match(text)
    if not m:
        raise ValueError("invalid SNILS format")

    body = int(m.group(1) + m.group(2) + m.group(3))
    cs_raw = m.group(4)
    if cs_raw is not None:
        checksum = int(cs_raw)
        return ParsedSnils(body=body, checksum=checksum, raw=text, has_checksum=True)
    return ParsedSnils(body=body, checksum=None, raw=text, has_checksum=False)


def validate_snils_checksum(body: int, checksum: int) -> bool:
    """Return True if checksum matches the standard algorithm."""
    return snils_checksum(body) == checksum


class ChecksumError(ValueError):
    """11-digit code whose control number is wrong. `expected` is the right one."""

    def __init__(self, expected: int):
        super().__init__("bad checksum")
        self.expected = expected


def parse_code_checked(value: str | int) -> ParsedSnils:
    """
    parse_snils + checksum validation. The single entry point for endpoints.
    ValueError          -> bad format (HTTP 400 invalid_format)
    ChecksumError       -> wrong control number (HTTP 422 bad_checksum, .expected)
    """
    p = parse_snils(value)
    if p.has_checksum and not validate_snils_checksum(p.body, p.checksum):  # type: ignore[arg-type]
        raise ChecksumError(snils_checksum(p.body))
    return p


def normalize_status(status: str | None) -> str:
    """Lower + strip. Empty becomes ''."""
    if status is None:
        return ""
    return status.strip().lower()


# ---------------------------------------------------------------------------
# Request / correlation IDs
# ---------------------------------------------------------------------------

def new_request_id() -> str:
    """Short unique id for logs and error responses."""
    return uuid.uuid4().hex[:16]


def new_job_id() -> uuid.UUID:
    return uuid.uuid4()


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def clamp(value: int, lo: int, hi: int) -> int:
    return max(lo, min(hi, value))
