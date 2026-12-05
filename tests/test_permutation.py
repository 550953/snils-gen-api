"""Tests for the Feistel + cycle-walking permutation."""

from __future__ import annotations

import random

import pytest

from app.permutation import Permutation, compute_seed_fp


SEED = b"test-seed-for-unit-tests-do-not-use-in-prod"
SEED2 = b"another-completely-different-seed-value"


def test_seed_fp_stable_and_different():
    fp1 = compute_seed_fp(SEED)
    fp2 = compute_seed_fp(SEED)
    assert fp1 == fp2
    assert len(fp1) == 64  # hex sha256
    assert compute_seed_fp(SEED2) != fp1
    # string vs bytes
    assert compute_seed_fp(SEED.decode()) == fp1


def test_small_domain_is_bijection():
    """On a tiny domain every value appears exactly once."""
    N = 1000
    p = Permutation(SEED, domain_size=N, rounds=6)
    seen = [p.permute(i) for i in range(N)]
    assert sorted(seen) == list(range(N))
    # invert is true inverse
    for i in range(N):
        assert p.invert(p.permute(i)) == i
        assert p.permute(p.invert(i)) == i


def test_different_seeds_different_permutation():
    N = 500
    p1 = Permutation(SEED, domain_size=N, rounds=6)
    p2 = Permutation(SEED2, domain_size=N, rounds=6)
    # At least some positions must differ (extremely likely)
    diffs = sum(1 for i in range(N) if p1.permute(i) != p2.permute(i))
    assert diffs > N // 4


def test_round_trip_medium_domain():
    """Random sample on a medium domain — invert must recover index."""
    N = 50_000
    p = Permutation(SEED, domain_size=N, rounds=8)
    rng = random.Random(42)
    for _ in range(2000):
        i = rng.randrange(N)
        c = p.permute(i)
        assert 0 <= c < N
        assert p.invert(c) == i


def test_default_domain_sample():
    """Default production-size domain — just sample a few points."""
    p = Permutation(SEED)  # N ≈ 999M
    assert p.domain_size == 998_998_001
    for i in (0, 1, 100, 10_000, 1_000_000, p.domain_size - 1):
        c = p.permute(i)
        assert 0 <= c < p.domain_size
        assert p.invert(c) == i


def test_to_body_with_offset():
    p = Permutation(SEED, domain_size=1000, domain_offset=100_000, rounds=6)
    for i in range(100):
        body = p.to_body(i)
        assert 100_000 <= body < 101_000
        # relative value is still a permutation of 0..999
        assert p.permute(i) == body - 100_000


def test_out_of_range_raises():
    p = Permutation(SEED, domain_size=100, rounds=4)
    with pytest.raises(ValueError):
        p.permute(-1)
    with pytest.raises(ValueError):
        p.permute(100)
    with pytest.raises(ValueError):
        p.invert(100)


def test_invalid_constructor_args():
    with pytest.raises(ValueError):
        Permutation(SEED, domain_size=0)
    with pytest.raises(ValueError):
        Permutation(SEED, rounds=3)
    with pytest.raises(ValueError):
        Permutation(SEED, rounds=17)
    with pytest.raises(ValueError):
        Permutation(SEED, domain_size=500_000_001, domain_offset=500_000_000)


def test_repr_contains_fp():
    p = Permutation(SEED, domain_size=100)
    r = repr(p)
    assert "domain_size=100" in r
    assert "seed_fp=" in r


def test_default_domain_codes_above_special_range():
    """With the planned offset every code lies in (1_001_998, 10^9)."""
    from app.allocator import ActiveLease

    off = ActiveLease.__dataclass_fields__["domain_offset"].default
    assert off == 1_001_999
    p = Permutation(SEED, domain_size=998_998_001, domain_offset=off, rounds=8)
    n = p.domain_size
    for i in list(range(300_000)) + [n - 2, n - 1]:
        body = p.to_body(i)
        assert 1_001_998 < body < 1_000_000_000
        assert p.invert(body - off) == i if i % 50_000 == 0 or i >= n - 2 else True
    assert off + n == 1_000_000_000
