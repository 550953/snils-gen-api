"""Import app.api WITHOUT fastapi, for handler-level tests.

Only the few names api.py/auth.py use are provided. The stub modules are put
into sys.modules just for the import and removed again, so
pytest.importorskip("fastapi") elsewhere still reports the truth.
"""

from __future__ import annotations

import importlib
import sys
import types


class _HTTPException(Exception):
    def __init__(self, status_code: int, detail=None, headers=None):
        super().__init__(status_code)
        self.status_code, self.detail, self.headers = status_code, detail, headers


class _JSONResponse:
    def __init__(self, content=None, status_code: int = 200, headers=None):
        self.status_code, self.content, self.headers = status_code, content, headers


class _Router:
    def __init__(self, *a, **kw):
        pass

    def _deco(self, *a, **kw):
        return lambda fn: fn

    get = post = put = delete = _deco


def load_api():
    try:
        import fastapi  # noqa: F401
        return importlib.import_module("app.api")
    except ModuleNotFoundError:
        pass
    fa = types.ModuleType("fastapi")
    fa.APIRouter = _Router
    fa.Depends = lambda x=None: x
    fa.Header = lambda default=None, **kw: default
    fa.Query = lambda default=None, **kw: default
    fa.Security = lambda x=None: x
    fa.HTTPException = _HTTPException
    fa.Request = object
    fa.status = types.SimpleNamespace(
        HTTP_202_ACCEPTED=202, HTTP_401_UNAUTHORIZED=401, HTTP_429_TOO_MANY_REQUESTS=429
    )
    resp = types.ModuleType("fastapi.responses")
    resp.JSONResponse = _JSONResponse
    sec = types.ModuleType("fastapi.security")
    sec.APIKeyHeader = lambda **kw: object()
    fa.responses, fa.security = resp, sec
    names = {"fastapi": fa, "fastapi.responses": resp, "fastapi.security": sec}
    sys.modules.update(names)
    # conftest may have replaced pydantic by a tiny settings stub; api.py needs the real
    # BaseModel/ConfigDict, so swap the real package in just for this import.
    stub_pyd = sys.modules.get("pydantic")
    swapped = stub_pyd is not None and not hasattr(stub_pyd, "ConfigDict")
    if swapped:
        del sys.modules["pydantic"]
    fake_pyd = False
    try:
        import pydantic  # noqa: F401
        if not hasattr(pydantic, "ConfigDict"):
            raise ImportError
    except ImportError:
        # No real pydantic: models become plain classes (no validation) for the import.
        sys.modules.pop("pydantic", None)
        pm = types.ModuleType("pydantic")
        def _init(self, **kw):
            for k, v in kw.items():
                setattr(self, k, v)
        pm.BaseModel = type("BaseModel", (), {"__init__": _init})
        pm.ConfigDict = lambda **kw: kw
        pm.Field = lambda default=None, **kw: default
        pm.field_validator = lambda *a, **kw: (lambda f: f)
        sys.modules["pydantic"] = pm
        fake_pyd = True
    try:
        for m in ("app.api", "app.auth"):
            sys.modules.pop(m, None)
        return importlib.import_module("app.api")
    finally:
        for n in names:
            sys.modules.pop(n, None)
        if fake_pyd:
            sys.modules.pop("pydantic", None)
            if stub_pyd is not None:
                sys.modules["pydantic"] = stub_pyd
        elif swapped:
            for n in [k for k in sys.modules if k == "pydantic" or k.startswith("pydantic.")]:
                del sys.modules[n]
            sys.modules["pydantic"] = stub_pyd
