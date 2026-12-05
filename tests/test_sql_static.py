"""Static checks of the SQL files (Postgres is NOT needed and NOT run here)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

SQL = Path(__file__).resolve().parent.parent / "sql"
PLAN = Path(__file__).resolve().parent.parent.parent / "plan" / "sql"
_ALIAS = {"int": "integer", "int4": "integer", "int8": "bigint", "bool": "boolean"}


def _norm(t: str) -> str:
    t = t.strip().lower()
    base, br = (t[:-2], "[]") if t.endswith("[]") else (t, "")
    return _ALIAS.get(base, base) + br


def _functions(text: str) -> dict[str, list[str]]:
    out = {}
    for m in re.finditer(r"create or replace function (snils\.\w+)\((.*?)\)\s*(?:returns|language)", text, re.S):
        args, depth, cur = [], 0, ""
        for ch in m.group(2):
            depth += ch == "("
            depth -= ch == ")"
            if ch == "," and depth == 0:
                args.append(cur)
                cur = ""
            else:
                cur += ch
        if cur.strip():
            args.append(cur)
        types = []
        for a in args:
            toks = re.split(r"\s+default\s+", a.strip(), flags=re.I)[0].split()
            types.append(_norm(toks[1]))
        out[m.group(1)] = types
    return out


def test_grants_match_function_signatures():
    funcs = _functions((SQL / "002_functions.sql").read_text(encoding="utf-8"))
    sec = (SQL / "003_security.sql").read_text(encoding="utf-8")
    block = sec[sec.index("grant execute on function"):]
    block = block[: block.index(" to snils_app")]
    granted = {}
    for m in re.finditer(r"(snils\.\w+)\(([^)]*)\)", block):
        granted[m.group(1)] = [_norm(x) for x in m.group(2).split(",") if x.strip()]
    for name, sig in granted.items():
        assert name in funcs, f"GRANT for unknown function {name}"
        assert funcs[name] == sig, f"{name}: function {funcs[name]} vs grant {sig}"
    # every app-callable function is granted (trigger helpers live in 003 itself)
    assert set(funcs) == set(granted), set(funcs) ^ set(granted)


def test_all_functions_are_security_definer_with_fixed_search_path():
    text = (SQL / "002_functions.sql").read_text(encoding="utf-8")
    n_funcs = len(re.findall(r"create or replace function snils\.", text))
    assert n_funcs == len(re.findall(r"security definer set search_path = snils, pg_temp", text))


def test_janitor_has_lower_bounds_and_process_lost():
    t = (SQL / "002_functions.sql").read_text(encoding="utf-8")
    for needle in ("p_stale must be >= 5 minutes", "p_jobs_keep must be >= 1 day",
                   "p_codes_keep must be NULL or >= 7 days", "process lost"):
        assert needle in t


def test_lease_progress_never_reopens():
    t = (SQL / "002_functions.sql").read_text(encoding="utf-8")
    assert "when l.status <> 'open' then l.status" in t


def test_batch_items_and_no_code_values_in_errors():
    t = (SQL / "002_functions.sql").read_text(encoding="utf-8")
    assert "'items', items" in t
    assert "invalid item (sqlstate" in t      # system errors: no sqlerrm (it may echo the input)
    assert "sqlstate = 'P0001'" in t


def test_balanced_parens_and_dollar_quotes():
    for f in ("002_functions.sql", "003_security.sql", "smoke_test.sql"):
        text = (SQL / f).read_text(encoding="utf-8")
        text = re.sub(r"--[^\n]*", "", text)
        text = re.sub(r"'(?:[^']|'')*'", "''", text)
        assert text.count("(") == text.count(")"), f
        assert text.count("$$") % 2 == 0, f
        assert text.count("$t$") % 2 == 0 and text.count("$f$") % 2 == 0, f


def test_smoke_test_is_rolled_back_and_covers_required_checks():
    t = (SQL / "smoke_test.sql").read_text(encoding="utf-8")
    assert t.rstrip().endswith("rollback;")
    for needle in ("не пересекаются", "next_index не уменьшается", "issued_upto не уменьшается",
                   "INSERT запрещён", "UPDATE запрещён", "DELETE запрещён", "p_stale", "closed не переоткрывается",
                   "items по каждому элементу"):
        assert needle in t, needle


def test_plan_copy_identical():
    if not PLAN.exists():
        pytest.skip("plan/sql not next to the project")
    for f in SQL.glob("*.sql"):
        assert (PLAN / f.name).read_bytes() == f.read_bytes(), f.name


def test_exclusion_codes_query_matches_setof_integer_function():
    """snils.exclusion_codes() returns `setof integer`: its column has no name of its own,
    so `select snils_body from snils.exclusion_codes()` fails with UndefinedColumn
    (and the exclusion list would silently stay empty). The query must alias it."""
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    sql = (root / "sql" / "002_functions.sql").read_text(encoding="utf-8")
    m = re.search(r"function snils\.exclusion_codes\(\)\s*returns\s+([^\n]+)", sql, re.I)
    assert m and "setof integer" in m.group(1).lower()
    py = (root / "app" / "db.py").read_text(encoding="utf-8")
    assert "select snils_body from snils.exclusion_codes()" not in py
    assert "as snils_body from snils.exclusion_codes() as e" in py


def test_init_state_rejects_different_parameters():
    sql = (Path(__file__).resolve().parent.parent / "sql" / "002_functions.sql").read_text(encoding="utf-8")
    body = sql.split("function snils.init_state", 1)[1].split("end $$;", 1)[0]
    assert "raise exception" in body and "is distinct from p_seed_fp" in body
