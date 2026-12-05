"""Startup verification of the frozen generator parameters (pure, no I/O)."""

from __future__ import annotations

from typing import Any


class StateMismatch(RuntimeError):
    """Config / SEED_SECRET differ from what generator_state in the DB froze.

    Must NOT be swallowed by startup code: continuing would produce a different
    permutation and therefore duplicate already issued codes.
    """


def verify_generator_state(
    gs: Any,
    *,
    domain_size: int,
    domain_offset: int,
    rounds: int,
    seed_fp: str,
) -> None:
    """Raise StateMismatch on ANY difference. Messages never contain secrets
    (only the first 16 chars of the fingerprints)."""
    problems: list[str] = []
    if gs.seed_fp != seed_fp:
        problems.append(f"seed_fp db={gs.seed_fp[:16]} local={seed_fp[:16]}")
    if gs.domain_size != domain_size:
        problems.append(f"domain_size db={gs.domain_size} cfg={domain_size}")
    if gs.feistel_rounds != rounds:
        problems.append(f"feistel_rounds db={gs.feistel_rounds} cfg={rounds}")
    if gs.domain_offset != domain_offset:
        problems.append(f"domain_offset db={gs.domain_offset} cfg={domain_offset}")
    if problems:
        raise StateMismatch(
            "generator_state mismatch, refusing to start: " + "; ".join(problems)
        )
