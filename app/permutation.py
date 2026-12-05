"""
Secret permutation over a domain [0 .. N) using a Feistel network + cycle-walking.

Design goals (from project decisions):
- Different indices must produce different codes (bijection).
- The mapping is secret (depends on SEED_SECRET).
- Domain size N and rounds are frozen in Postgres (generator_state).
- seed_fp = HMAC-SHA256(seed, "snils-generator-v1") so the service can refuse
  to start if the secret does not match what was used at init_state.

Default domain: N = 998_998_001  (covers numbers whose 9-digit body
needs a real control number; bodies 000-000-000 .. 001-001-998 are
historically special / unchecked in some systems).

The permutation is used as:  code_body = permute(index)
"""

from __future__ import annotations

import hashlib
import hmac
import struct
from typing import Final

# Fixed personalization string — part of the fingerprint contract.
_FP_PERSONALIZATION: Final[bytes] = b"snils-generator-v1"


def compute_seed_fp(seed: str | bytes) -> str:
    """
    Stable fingerprint of the seed (HMAC-SHA256).
    Stored in generator_state.seed_fp. Service must refuse to start
    if the current SEED_SECRET produces a different fingerprint.
    """
    if isinstance(seed, str):
        seed = seed.encode("utf-8")
    dig = hmac.new(seed, _FP_PERSONALIZATION, hashlib.sha256).hexdigest()
    return dig


class Permutation:
    """
    Bijection  index  <->  code_body   over domain [0, domain_size).

    Construction:
    1. Balanced Feistel network on a power-of-two block that is >= domain_size.
    2. Cycle-walking: if the result falls outside the domain, encrypt again
       until it lands inside. Because the Feistel is itself a permutation of
       the larger power-of-two space, repeated application still yields a
       permutation of the subdomain.
    """

    __slots__ = (
        "domain_size",
        "domain_offset",
        "rounds",
        "_seed",
        "_half_bits",
        "_half_mask",
        "_block_mask",
        "_round_keys",
    )

    def __init__(
        self,
        seed: str | bytes,
        domain_size: int = 998_998_001,
        domain_offset: int = 0,
        rounds: int = 8,
    ) -> None:
        if domain_size <= 0:
            raise ValueError("domain_size must be positive")
        if domain_offset < 0:
            raise ValueError("domain_offset must be >= 0")
        if domain_offset + domain_size > 1_000_000_000:
            raise ValueError("domain_offset + domain_size exceeds 10^9")
        if not (4 <= rounds <= 16):
            raise ValueError("rounds must be in 4..16")

        self.domain_size = domain_size
        self.domain_offset = domain_offset
        self.rounds = rounds

        if isinstance(seed, str):
            seed = seed.encode("utf-8")
        self._seed = seed

        # Choose the smallest power-of-two block that can hold the domain.
        # We need at least domain_size distinct values.
        bits = max(domain_size - 1, 1).bit_length()
        # Make the total bits even so left/right halves are equal.
        if bits % 2:
            bits += 1
        # Minimum practical size
        bits = max(bits, 8)

        self._half_bits = bits // 2
        self._half_mask = (1 << self._half_bits) - 1
        self._block_mask = (1 << bits) - 1

        # Derive one 64-bit round key per round from the seed.
        self._round_keys = self._derive_round_keys(rounds)

    # ------------------------------------------------------------------
    # Key schedule
    # ------------------------------------------------------------------

    def _derive_round_keys(self, n_rounds: int) -> tuple[int, ...]:
        keys: list[int] = []
        # HKDF-like expansion using HMAC-SHA256
        prev = b""
        for i in range(n_rounds):
            msg = prev + _FP_PERSONALIZATION + bytes([i])
            prev = hmac.new(self._seed, msg, hashlib.sha256).digest()
            # Take first 8 bytes as uint64
            k = struct.unpack(">Q", prev[:8])[0]
            keys.append(k)
        return tuple(keys)

    # ------------------------------------------------------------------
    # Feistel round function
    # ------------------------------------------------------------------

    def _F(self, right: int, round_key: int) -> int:
        """
        Pseudo-random function: mix right half with round key.
        Output is masked to half_bits.
        """
        # Simple but avalanche-friendly mix (no external crypto dependency).
        x = right ^ round_key
        x = (x * 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF  # golden-ratio multiplier
        x ^= x >> 30
        x = (x * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        x ^= x >> 27
        x = (x * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        x ^= x >> 31
        return x & self._half_mask

    def _feistel_encrypt(self, x: int) -> int:
        """One full Feistel encryption on the power-of-two block."""
        x &= self._block_mask
        left = (x >> self._half_bits) & self._half_mask
        right = x & self._half_mask
        for rk in self._round_keys:
            left, right = right, left ^ self._F(right, rk)
        # Final swap is conventional for balanced Feistel
        return ((right << self._half_bits) | left) & self._block_mask

    def _feistel_decrypt(self, x: int) -> int:
        """Inverse Feistel (keys in reverse order, same structure)."""
        x &= self._block_mask
        # Because of the final swap in encrypt, we start with swapped halves
        left = (x >> self._half_bits) & self._half_mask
        right = x & self._half_mask
        for rk in reversed(self._round_keys):
            left, right = right, left ^ self._F(right, rk)
        return ((right << self._half_bits) | left) & self._block_mask

    # ------------------------------------------------------------------
    # Public API: cycle-walking permutation of the domain
    # ------------------------------------------------------------------

    def permute(self, index: int) -> int:
        """
        Map index ∈ [0, domain_size)  →  code_body ∈ [0, domain_size).
        The returned value is the 9-digit body (0..999999999) relative to
        domain_offset; callers usually do  body = domain_offset + permute(i)
        only when domain_offset != 0. In the default configuration
        domain_offset=0, so the result is already the body.
        """
        if not (0 <= index < self.domain_size):
            raise ValueError(f"index {index} out of domain [0, {self.domain_size})")

        x = index
        # Cycle-walk until we land inside the domain.
        # Because Feistel is a permutation of the larger space, this
        # induces a permutation on the subdomain.
        while True:
            x = self._feistel_encrypt(x)
            if x < self.domain_size:
                return x

    def invert(self, code_body: int) -> int:
        """
        Inverse map: code_body → index.
        Useful for tests and for debugging.
        """
        if not (0 <= code_body < self.domain_size):
            raise ValueError(f"code_body {code_body} out of domain")

        x = code_body
        while True:
            x = self._feistel_decrypt(x)
            if x < self.domain_size:
                return x

    def to_body(self, index: int) -> int:
        """Convenience: absolute 9-digit body = domain_offset + permute(index)."""
        return self.domain_offset + self.permute(index)

    # ------------------------------------------------------------------
    # Fingerprint helper
    # ------------------------------------------------------------------

    def seed_fp(self) -> str:
        return compute_seed_fp(self._seed)

    def __repr__(self) -> str:
        return (
            f"Permutation(domain_size={self.domain_size}, "
            f"domain_offset={self.domain_offset}, rounds={self.rounds}, "
            f"seed_fp={self.seed_fp()[:16]}…)"
        )
