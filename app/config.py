"""Application configuration via environment variables (pydantic-settings)."""

from __future__ import annotations

from enum import Enum
from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


# Secrets are the only protection against brute force on a public URL, so a short
# value is refused at startup. The value itself is never put into the message.
MIN_SECRET_LEN = 32


def check_secret_strength(name: str, value: str) -> str:
    if len(value) < MIN_SECRET_LEN:
        raise ValueError(f"{name} must be at least {MIN_SECRET_LEN} characters")
    return value


def check_distinct_keys(client: list[str], admin: list[str]) -> None:
    """No client key (current or previous) may also open the admin endpoints."""
    if set(client) & set(admin):
        raise ValueError("client and admin API keys must be different")


class StoreCodesMode(str, Enum):
    OFF = "off"          # only ranges (default, free-tier friendly)
    AUDIT = "audit"      # write codes via claim_codes (best-effort)
    STRICT = "strict"    # claim_codes + fail if conflict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        # A rejected value (e.g. a 31-char API key) must not be printed into the startup
        # log by pydantic's "input_value=..." line.
        hide_input_in_errors=True,
    )

    # --- API keys (required in production) ---------------------------------
    api_key_client: SecretStr = Field(..., description="X-API-Key for client endpoints")
    api_key_admin: SecretStr = Field(..., description="X-API-Key for admin endpoints")
    # Optional previous keys for zero-downtime rotation
    api_key_client_prev: SecretStr | None = None
    api_key_admin_prev: SecretStr | None = None

    # --- Database ----------------------------------------------------------
    database_url: SecretStr = Field(
        ...,
        description="Supabase pooler URL, user=snils_app.<project-ref>, sslmode=require, port 5432",
    )

    # --- Generator seed (immutable after init_state) -----------------------
    seed_secret: SecretStr = Field(
        ...,
        description="Secret for Feistel permutation. Store in password manager. NEVER change after init.",
    )
    # Domain parameters (must match what was written by init_state)
    domain_size: int = Field(default=998_998_001, ge=1, le=1_000_000_000)
    domain_offset: int = Field(default=1_001_999, ge=0)
    feistel_rounds: int = Field(default=8, ge=4, le=16)

    db_connect_timeout: int = Field(default=5, ge=1, le=30)
    db_pool_max: int = Field(default=2, ge=1, le=4)

    # --- Runtime behaviour -------------------------------------------------
    store_codes: StoreCodesMode = StoreCodesMode.OFF
    flush_interval_sec: int = Field(default=300, ge=30, le=1800)
    max_run_sec: int = Field(default=900, ge=10, le=3600)
    max_concurrent_jobs: int = Field(default=2, ge=1, le=4)
    max_queued_jobs: int = Field(default=20, ge=1, le=100)
    # snils.lease_block allows at most 200 leases per 10 minutes for the whole service, and one
    # batch job may ask for 1 000 000 codes: with blocks < 10 000 a big batch would run out of
    # leases ("no codes available") although the domain is nearly empty.
    lease_block_size: int = Field(default=30_000, ge=10_000, le=200_000)
    reserve_block_size: int = Field(default=20_000, ge=1_000, le=200_000)

    # RAM governor thresholds (percent of process RSS vs 512 MB ceiling)
    ram_ceiling_mb: int = Field(default=512, ge=200, le=512)
    ram_flush_pct: int = Field(default=50, ge=30, le=70)
    ram_pause_pct: int = Field(default=75, ge=60, le=85)
    ram_stop_pct: int = Field(default=85, ge=75, le=95)

    # Outbox / offline
    outbox_max_size: int = Field(default=10_000, ge=100, le=50_000)
    sqlite_path: str = Field(default="/tmp/snils_local.db")

    # HTTP / security
    enable_docs: bool = Field(default=False)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    request_body_max_bytes: int = Field(default=256 * 1024, ge=16_384, le=1_048_576)
    rate_limit_per_minute: int = Field(default=120, ge=10, le=1000)
    # Which X-Forwarded-For entry is the client, counted from the RIGHT (the side the
    # proxies append to; the left side is client-controlled). 0 = keep uvicorn's choice
    # (leftmost with FORWARDED_ALLOW_IPS="*", spoofable). Verify the right value on the
    # live service with GET /v1/status -> "client_ip" before relying on it.
    client_ip_from_right: int = Field(default=0, ge=0, le=5)
    # Per-IP token bucket applied BEFORE the API key is checked (requests/second)
    pre_auth_rps: int = Field(default=20, ge=1, le=1000)

    # Instance identity (auto-generated if empty)
    instance_id: str = Field(default="", max_length=64)

    @field_validator(
        "api_key_client", "api_key_admin", "api_key_client_prev", "api_key_admin_prev", "seed_secret"
    )
    @classmethod
    def secrets_are_long_enough(cls, v, info):
        if v is not None:
            check_secret_strength(str(info.field_name).upper(), v.get_secret_value())
        return v

    @field_validator("store_codes")
    @classmethod
    def only_off_is_implemented(cls, v):
        if v is not StoreCodesMode.OFF:
            raise ValueError("STORE_CODES: only 'off' is implemented (audit/strict are not wired yet)")
        return v

    def assert_keys_distinct(self) -> None:
        check_distinct_keys(self.client_keys(), self.admin_keys())

    @field_validator("domain_offset")
    @classmethod
    def offset_plus_size_ok(cls, v: int, info) -> int:
        size = info.data.get("domain_size", 998_998_001)
        if v + size > 1_000_000_000:
            raise ValueError("domain_offset + domain_size must be <= 1_000_000_000")
        return v

    @property
    def database_url_str(self) -> str:
        return self.database_url.get_secret_value()

    @property
    def seed_secret_str(self) -> str:
        return self.seed_secret.get_secret_value()

    def client_keys(self) -> list[str]:
        keys = [self.api_key_client.get_secret_value()]
        if self.api_key_client_prev is not None:
            keys.append(self.api_key_client_prev.get_secret_value())
        return keys

    def admin_keys(self) -> list[str]:
        keys = [self.api_key_admin.get_secret_value()]
        if self.api_key_admin_prev is not None:
            keys.append(self.api_key_admin_prev.get_secret_value())
        return keys


@lru_cache
def get_settings() -> Settings:
    """Cached settings instance. Call get_settings.cache_clear() in tests."""
    return Settings()  # type: ignore[call-arg]
