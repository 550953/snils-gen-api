"""Minimal pytest-compatible runner for sandboxes WITHOUT pytest.

Usage:  python tools/run_tests.py [tests/test_x.py ...]
If real pytest is installed, prefer `pytest -q`. This runner supports only
what the project uses: plain test functions, @pytest.fixture (incl. yield),
tmp_path, pytest.raises, pytest.mark.parametrize, pytest.importorskip.
"""

from __future__ import annotations

import importlib.util
import inspect
import sys
import tempfile
import traceback
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


class _Skip(Exception):
    pass


def _install_pytest_shim() -> None:
    try:
        import pytest  # noqa: F401
        return
    except ImportError:
        pass
    m = types.ModuleType("pytest")

    class _Raises:
        def __init__(self, exc, match=None):
            self.exc, self.match = exc, match

        def __enter__(self):
            return self

        def __exit__(self, et, ev, tb):
            if et is None:
                raise AssertionError(f"DID NOT RAISE {self.exc}")
            if not issubclass(et, self.exc):
                return False
            if self.match:
                import re
                if not re.search(self.match, str(ev)):
                    raise AssertionError(f"{ev!r} does not match {self.match!r}")
            self.value = ev
            return True

    def fixture(fn=None, **kw):
        def deco(f):
            f._is_fixture = True
            return f
        return deco(fn) if fn else deco

    def parametrize(names, values):
        def deco(f):
            f._params = (names, list(values))
            return f
        return deco

    def importorskip(name):
        try:
            return __import__(name)
        except ImportError:
            raise _Skip(name)

    def skip(reason=""):
        raise _Skip(reason)

    m.skip = skip
    m.raises = lambda exc, match=None: _Raises(exc, match)
    m.fixture = fixture
    m.importorskip = importorskip
    m.mark = types.SimpleNamespace(parametrize=parametrize)
    sys.modules["pytest"] = m


def _load(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = mod
    spec.loader.exec_module(mod)
    return mod


def main(argv: list[str]) -> int:
    _install_pytest_shim()
    conf = ROOT / "tests" / "conftest.py"
    if conf.exists():
        _load(conf)
    files = [Path(a) for a in argv] or sorted((ROOT / "tests").glob("test_*.py"))
    passed = failed = skipped = 0
    for f in files:
        try:
            mod = _load(f.resolve())
        except _Skip as e:
            print(f"SKIP {f.name}: no {e}")
            skipped += 1
            continue
        fixtures = {n: o for n, o in vars(mod).items() if getattr(o, "_is_fixture", False)}
        for name, fn in sorted(vars(mod).items()):
            if not name.startswith("test_") or not callable(fn):
                continue
            cases = [{}]
            if hasattr(fn, "_params"):
                names, vals = fn._params
                names = [n.strip() for n in names.split(",")]
                cases = [dict(zip(names, v if len(names) > 1 else (v,))) for v in vals]
            for case in cases:
                gens = []
                try:
                    cache: dict = {}

                    def resolve(p):
                        if p in cache:
                            return cache[p]
                        if p == "tmp_path":
                            v = Path(tempfile.mkdtemp())
                        elif p in fixtures:
                            args = {q: resolve(q) for q in inspect.signature(fixtures[p]).parameters}
                            v = fixtures[p](**args)
                            if inspect.isgenerator(v):
                                gens.append(v)
                                v = next(v)
                        else:
                            raise TypeError(f"unknown fixture {p}")
                        cache[p] = v
                        return v

                    kwargs = dict(case)
                    for p in inspect.signature(fn).parameters:
                        if p not in kwargs:
                            kwargs[p] = resolve(p)
                    fn(**kwargs)
                    passed += 1
                except _Skip:
                    skipped += 1
                except Exception:
                    failed += 1
                    print(f"FAIL {f.name}::{name} {case or ''}")
                    traceback.print_exc()
                finally:
                    for g in gens:
                        try:
                            next(g)
                        except StopIteration:
                            pass
    print(f"\n{passed} passed, {failed} failed, {skipped} skipped")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
