"""Stubs for optional third-party packages.

If psycopg / psycopg_pool / pydantic / pydantic_settings are NOT installed
(e.g. a free sandbox without network), minimal stand-ins are put into
sys.modules so the unit tests can still import app.db and app.config.
If the real packages exist, NOTHING is replaced.
"""

from __future__ import annotations

import os
import sys
import types

# `app.main` builds the module-level `app` at import time, which needs the four required
# settings. Dummy values (>= 32 chars, client != admin) so that the import works with the
# real pydantic-settings too; tests that need other values pass a Settings object explicitly.
os.environ.setdefault("API_KEY_CLIENT", "test-client-key-0123456789abcdef0123")
os.environ.setdefault("API_KEY_ADMIN", "test-admin-key-0123456789abcdef01234")
os.environ.setdefault("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
os.environ.setdefault("SEED_SECRET", "test-seed-secret-0123456789abcdef012")


def _missing(name: str) -> bool:
    try:
        __import__(name)
        return False
    except Exception:
        return True


def _install_psycopg() -> None:
    pg = types.ModuleType("psycopg")

    class Error(Exception):
        pass

    class OperationalError(Error):
        pass

    class InterfaceError(Error):
        pass

    class DatabaseError(Error):
        pass

    class QueryCanceled(OperationalError):
        pass

    class LockNotAvailable(OperationalError):
        pass

    pg.Error, pg.OperationalError = Error, OperationalError
    pg.InterfaceError, pg.DatabaseError = InterfaceError, DatabaseError
    pg.Connection = object

    errors = types.ModuleType("psycopg.errors")
    errors.QueryCanceled = QueryCanceled
    errors.LockNotAvailable = LockNotAvailable
    pg.errors = errors

    rows = types.ModuleType("psycopg.rows")
    rows.dict_row = None
    pg.rows = rows

    pool = types.ModuleType("psycopg_pool")

    class ConnectionPool:
        def __init__(self, *a, **k):
            pass

        @staticmethod
        def check_connection(conn):
            return None

    pool.ConnectionPool = ConnectionPool

    sys.modules.update(
        {
            "psycopg": pg,
            "psycopg.errors": errors,
            "psycopg.rows": rows,
            "psycopg_pool": pool,
        }
    )


def _install_pydantic() -> None:
    pyd = types.ModuleType("pydantic")

    class SecretStr:
        def __init__(self, v):
            self._v = v

        def get_secret_value(self):
            return self._v

        def __repr__(self):
            return "SecretStr('**********')"

    class _FieldInfo:
        def __init__(self, default=..., **kw):
            self.default = default

    def Field(default=..., **kw):
        return _FieldInfo(default, **kw)

    def field_validator(*a, **k):
        def deco(f):
            return f

        return deco

    class BaseSettings:
        """Applies defaults from Field(...) and wraps SecretStr; no validation."""

        def __init__(self, **kwargs):
            low = {k.lower(): v for k, v in kwargs.items()}
            ann: dict = {}
            for klass in reversed(type(self).__mro__):
                ann.update(getattr(klass, "__annotations__", {}))
            for name, tp in ann.items():
                if name in low:
                    val = low[name]
                else:
                    d = getattr(type(self), name, ...)
                    val = d.default if isinstance(d, _FieldInfo) else d
                    if val is ...:
                        raise TypeError(f"missing required setting: {name}")
                if "SecretStr" in str(tp) and val is not None:
                    val = SecretStr(val) if not isinstance(val, SecretStr) else val
                object.__setattr__(self, name, val)

    pyd.SecretStr, pyd.Field, pyd.field_validator = SecretStr, Field, field_validator
    pyd.BaseModel = BaseSettings

    ps = types.ModuleType("pydantic_settings")
    ps.BaseSettings = BaseSettings
    ps.SettingsConfigDict = dict
    sys.modules.update({"pydantic": pyd, "pydantic_settings": ps})


if _missing("psycopg") or _missing("psycopg_pool"):
    _install_psycopg()
if _missing("pydantic") or _missing("pydantic_settings"):
    _install_pydantic()
