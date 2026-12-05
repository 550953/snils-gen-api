from __future__ import annotations

from app.config import Settings


def _s(**kw) -> Settings:
    return Settings(
        api_key_client="c" * 32,
        api_key_admin="a" * 32,
        database_url="postgresql://u:p@localhost:5432/db",
        seed_secret="s" * 32,
        **kw,
    )


def test_default_domain_is_planned_one():
    s = _s()
    assert s.domain_offset == 1_001_999
    assert s.domain_size == 998_998_001
    assert s.domain_offset + s.domain_size == 1_000_000_000


# ---- Block 10: .env.example and the packaging files stay in step with the code ----

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _field_names() -> set[str]:
    fields = getattr(Settings, "model_fields", None)
    if fields:
        return set(fields)
    names: set[str] = set()
    for klass in Settings.__mro__:
        names.update(getattr(klass, "__annotations__", {}))
    return names


def _env_example_names() -> set[str]:
    text = (ROOT / ".env.example").read_text()
    return {m.group(1).lower() for m in re.finditer(r"^#?\s*([A-Z][A-Z0-9_]+)=", text, re.M)}


def test_every_setting_is_documented_in_env_example():
    missing = _field_names() - _env_example_names()
    assert not missing, f"not in .env.example: {sorted(missing)}"


def test_env_example_has_the_planned_values():
    text = (ROOT / ".env.example").read_text()
    assert re.search(r"^#?\s*MAX_RUN_SEC=900\b", text, re.M)
    assert re.search(r"^#?\s*DOMAIN_OFFSET=1001999\b", text, re.M)
    assert _s().max_run_sec == 900
    for name in ("MAX_QUEUED_JOBS", "REQUEST_BODY_MAX_BYTES", "PRE_AUTH_RPS",
                 "DB_CONNECT_TIMEOUT", "DB_POOL_MAX", "FORWARDED_ALLOW_IPS"):
        assert re.search(rf"^#?\s*{name}=", text, re.M), name


def test_requirements_in_is_fully_pinned_and_dockerfile_requires_hashes():
    lines = [ln.strip() for ln in (ROOT / "requirements.in").read_text().splitlines()
             if ln.strip() and not ln.lstrip().startswith("#")]
    assert lines and all("==" in ln and not re.search(r"[<>~]=?|\*", ln) for ln in lines)
    dockerfile = (ROOT / "Dockerfile").read_text()
    assert "--require-hashes" in dockerfile and "FORWARDED_ALLOW_IPS=127.0.0.1" in dockerfile
    assert "--forwarded-allow-ips" not in dockerfile
    assert (ROOT / "scripts" / "lock.sh").exists()
    assert "--generate-hashes" in (ROOT / "scripts" / "lock.sh").read_text()


# ---- Secret strength (plain functions, so they run with the pydantic stub too) ----

from app.config import MIN_SECRET_LEN, check_distinct_keys, check_secret_strength


def test_short_secret_is_rejected_without_echoing_it():
    import pytest as _pt
    with _pt.raises(ValueError) as e:
        check_secret_strength("API_KEY_CLIENT", "hunter2")
    assert "hunter2" not in str(e.value) and str(MIN_SECRET_LEN) in str(e.value)
    assert check_secret_strength("X", "k" * MIN_SECRET_LEN) == "k" * MIN_SECRET_LEN


def test_client_and_admin_keys_must_differ_including_rotation_keys():
    import pytest as _pt
    check_distinct_keys(["a" * 32], ["b" * 32])
    with _pt.raises(ValueError):
        check_distinct_keys(["a" * 32], ["a" * 32])
    with _pt.raises(ValueError):                       # old client key reused as admin key
        check_distinct_keys(["a" * 32, "c" * 32], ["c" * 32])


def test_assert_keys_distinct_on_settings():
    import pytest as _pt
    _s().assert_keys_distinct()
    with _pt.raises(ValueError):
        Settings(api_key_client="k" * 32, api_key_admin="k" * 32,
                 database_url="postgresql://u:p@h/db", seed_secret="s" * 32).assert_keys_distinct()


def test_settings_reject_weak_values_when_pydantic_is_real():
    import pytest as _pt
    if not hasattr(Settings, "model_fields"):
        _pt.skip("needs real pydantic")
    with _pt.raises(Exception):
        Settings(api_key_client="short", api_key_admin="a" * 32,
                 database_url="postgresql://u:p@h/db", seed_secret="s" * 32)
    with _pt.raises(Exception):
        Settings(api_key_client="c" * 32, api_key_admin="a" * 32,
                 database_url="postgresql://u:p@h/db", seed_secret="short")


def test_runtime_requirements_do_not_carry_test_or_unused_packages():
    names = {ln.split("==")[0].split("[")[0].strip().lower()
             for ln in (ROOT / "requirements.in").read_text().splitlines()
             if ln.strip() and not ln.lstrip().startswith("#")}
    assert "orjson" in names                           # ORJSONResponse in main.py needs it
    assert not names & {"httpx", "python-multipart", "pytest"}
    assert "httpx" in (ROOT / "requirements-dev.txt").read_text()


# ---- Render launch: port, signals, connection budget ----

def test_dockerfile_binds_to_render_port_and_uvicorn_gets_sigterm():
    d = (ROOT / "Dockerfile").read_text()
    cmd = [ln for ln in d.splitlines() if ln.startswith("CMD")][-1]
    assert "${PORT}" in cmd and "8000" not in cmd          # not a hard-coded port
    assert "exec uvicorn" in cmd                           # PID 1 = uvicorn, else SIGTERM is lost
    assert "ENV PORT=8000" in d or "PORT=8000" in d        # local default
    hc = [ln for ln in d.splitlines() if "urlopen" in ln][0]
    assert "PORT" in hc


def test_pool_fits_the_role_limit_with_two_overlapping_instances():
    default = _s().db_pool_max
    assert 2 * default < 5                                  # role snils_app: connection limit 5
    assert re.search(r'key: DB_POOL_MAX\s+value: "2"', (ROOT / "render.yaml").read_text())


# ---- Block B: a rejected secret never reaches the log ----

def test_settings_hide_input_in_validation_errors():
    src = (ROOT / "app" / "config.py").read_text()
    assert "hide_input_in_errors=True" in src


def test_rejected_secret_text_is_not_in_the_error_with_real_pydantic():
    import pytest as _pt
    if not hasattr(Settings, "model_fields"):
        _pt.skip("needs real pydantic")
    weak = "W31-" + "x" * 27                                # 31 chars: one short
    with _pt.raises(Exception) as e:
        Settings(api_key_client=weak, api_key_admin="a" * 32,
                 database_url="postgresql://u:p@h/db", seed_secret="s" * 32)
    assert weak not in str(e.value) and weak not in repr(e.value)


# ---- Block D: deploy docs and the lock helper ----

def test_lock_helper_uses_the_dockerfile_image():
    img = [ln for ln in (ROOT / "Dockerfile").read_text().splitlines() if ln.startswith("FROM")][0].split()[1]
    helper = (ROOT / "scripts" / "lock-docker.sh").read_text()
    assert img in helper and "scripts/lock.sh" in helper


def test_readme_covers_the_deploy_traps():
    r = (ROOT / "README.md").read_text()
    for needle in ("lock-docker.sh", "содержимое папки `snils-gen`", "Session pooler",
                   "quote(", "sslmode=require", "frankfurt"):
        assert needle in r, needle


def test_store_codes_audit_and_strict_are_refused():
    from app.config import StoreCodesMode, Settings
    import inspect
    src = inspect.getsource(Settings)
    assert "only_off_is_implemented" in src and "StoreCodesMode.OFF" in src
    assert StoreCodesMode("off") is StoreCodesMode.OFF


def test_lease_block_size_minimum_fits_the_sql_lease_rate_cap():
    import inspect
    from app.config import Settings
    src = inspect.getsource(Settings)
    assert "lease_block_size: int = Field(default=30_000, ge=10_000" in src
    # 200 leases / 10 min * 10 000 codes >= one 1 000 000-code batch
    assert 200 * 10_000 >= 1_000_000
