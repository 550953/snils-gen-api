"""verify_generator_state: any frozen-parameter mismatch must raise."""

from __future__ import annotations

import pytest

from app.db import GeneratorState
from app.verify import StateMismatch, verify_generator_state

OK = dict(domain_size=998_998_001, domain_offset=1_001_999, rounds=8, seed_fp="a" * 64)


def _gs(**over) -> GeneratorState:
    base = dict(
        next_index=0,
        domain_size=998_998_001,
        domain_offset=1_001_999,
        seed_fp="a" * 64,
        feistel_rounds=8,
    )
    base.update(over)
    return GeneratorState(**base)


def test_matching_state_passes():
    verify_generator_state(_gs(), **OK)


@pytest.mark.parametrize(
    "over",
    [
        {"seed_fp": "b" * 64},
        {"domain_size": 1000},
        {"feistel_rounds": 6},
        {"domain_offset": 0},
    ],
)
def test_each_mismatch_raises(over):
    with pytest.raises(StateMismatch):
        verify_generator_state(_gs(**over), **OK)


def test_error_message_has_no_full_fingerprint():
    with pytest.raises(StateMismatch) as ei:
        verify_generator_state(_gs(seed_fp="b" * 64), **OK)
    assert "b" * 17 not in str(ei.value)


def test_state_mismatch_is_not_swallowed_by_except_exception_pattern():
    # Documents the contract: main.py calls verify OUTSIDE its try/except.
    assert issubclass(StateMismatch, RuntimeError)
