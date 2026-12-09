"""
sql_wrapper.py — exact analytics over the rows a VQL filter selects.

Index.sql(...) pulls the rows that satisfy a CONTAINS filter through POST /scan (the node checks every row),
loads them into an in-memory DuckDB table named `t`, and runs one read-only SELECT on it. The numbers
(COUNT, SUM, AVG, GROUP BY ...) are computed by DuckDB, not estimated from search results.

Needs the optional packages `duckdb` and `sqlglot` (pip install duckdb sqlglot).
"""
from __future__ import annotations

import datetime as _dt
import re
import time
from typing import Any, Dict, List, Optional, Sequence

_FORBIDDEN_FUNCS = re.compile(r"^(read_|glob$|getenv$|current_setting$|sniff_csv$|parquet_|query$|query_table$|"
                              r"duckdb_|pragma_|which_secret$|load_|install_)", re.I)
_NUM = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}")


class SQLError(ValueError):
    """The query was refused by the guard or DuckDB could not run it."""


def _need():
    try:
        import duckdb  # noqa: F401
        import sqlglot  # noqa: F401
    except ImportError as e:  # pragma: no cover
        raise ImportError("Index.sql needs duckdb and sqlglot: pip install duckdb sqlglot") from e


def guard_sql(sql: str, table: str = "t", tables: Optional[Sequence[str]] = None):
    """Refuse anything but a single read-only SELECT on `table` (or on the names in `tables`, for joins)."""
    allowed = {x.lower() for x in tables} if tables else {table}
    import sqlglot
    from sqlglot import exp
    forbidden = tuple(getattr(exp, n) for n in ("Insert", "Update", "Delete", "Create", "Drop", "Alter", "Command",
                                               "Copy", "Pragma", "Set", "Use", "Attach", "Detach", "Merge",
                                               "Transaction", "Commit", "Rollback", "Describe", "Install",
                                               "LoadData") if hasattr(exp, n))
    try:
        stmts = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except sqlglot.errors.SqlglotError as e:          # ParseError and TokenError (e.g. an unterminated string)
        raise SQLError(f"SQL does not parse: {(str(e).splitlines() or ['bad SQL'])[0][:300]}")
    if len(stmts) != 1:
        raise SQLError("send exactly one SQL statement")
    tree = stmts[0]
    if not isinstance(tree, (exp.Select, exp.Union, exp.Except, exp.Intersect)):
        raise SQLError("only a SELECT query is allowed")
    bad = next((n for n in tree.walk() if isinstance(n, forbidden)), None)
    if bad is not None:
        raise SQLError(f"{type(bad).__name__.upper()} is not allowed; only SELECT")
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for tbl in tree.find_all(exp.Table):
        if not isinstance(tbl.this, exp.Identifier):
            raise SQLError("table functions (read_csv, range, ...) are not allowed; the only table is " + table)
        name = tbl.name.lower()
        if name and name not in allowed and name not in ctes:
            raise SQLError(f"unknown table {tbl.name!r}: the tables are {', '.join(sorted(allowed))}")
        if tbl.args.get("db") or tbl.args.get("catalog"):
            raise SQLError(f"refer to the table as plain {table}")
    for n in tree.walk():
        if type(n).__name__.lower().startswith(("read", "scan")):
            raise SQLError(f"{type(n).__name__} is not allowed")
    for fn in tree.find_all(exp.Func):
        name = (fn.name or fn.sql_name() or "").lower()
        if _FORBIDDEN_FUNCS.match(name):
            raise SQLError(f"function {name}() is not allowed")
    return tree


def _col_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _kind(values: Sequence[Any]) -> str:
    vals = [str(v).strip() for v in values if v is not None and str(v).strip() != ""]
    if not vals:
        return "text"
    n = len(vals)
    if sum(1 for v in vals if _DATE.match(v)) >= 0.95 * n:
        return "date"
    if sum(1 for v in vals if _NUM.match(v.replace(",", ""))) >= 0.95 * n:
        # ids such as 007 stay text
        if not any(len(v.lstrip("+-")) > 1 and v.lstrip("+-")[0] == "0" and "." not in v for v in vals):
            return "num"
    return "text"


def load_rows(con, rows: List[dict], table: str = "t", columns: Optional[List[str]] = None) -> Dict[str, str]:
    """Create `table` from row dicts: numeric / date columns are typed, the rest stay text. Returns {col: kind}."""
    # DuckDB names are case-insensitive: rows of two files that spell one column differently (COMPST_KEY, compst_key) would make
    # CREATE TABLE fail with "Column with name ... already exists". The first spelling wins; values of the other spellings fill it.
    # A header with stray spaces ("PRODUCT ") is trimmed too, or `product` could never match it.
    canon: Dict[str, str] = {}
    cols: List[str] = []
    for c in (list(columns or []) if not rows else []):
        c = str(c).strip() or c
        if canon.setdefault(c.lower(), c) == c and c not in cols:
            cols.append(c)
    merged = []
    for r in rows:
        nr: Dict[str, Any] = {}
        for c, v in r.items():
            c = str(c).strip() or c
            k = canon.setdefault(c.lower(), c)
            if k not in cols:
                cols.append(k)
            if k not in nr or nr[k] is None or str(nr[k]).strip() == "":
                nr[k] = v
        merged.append(nr)
    rows = merged
    kinds = {c: _kind([r.get(c) for r in rows]) for c in cols}
    if "_sim" in kinds:                 # the node's cosine to the question: always a number, even when no row has one
        kinds["_sim"] = "num"
    ddl = ", ".join(f"{_col_ident(c)} {'DOUBLE' if kinds[c] == 'num' else 'DATE' if kinds[c] == 'date' else 'VARCHAR'}"
                    for c in cols)
    con.execute(f"CREATE TABLE {table} ({ddl or 'x VARCHAR'})")
    if rows and cols:
        def conv(c: str, v: Any):
            if v is None or str(v).strip() == "":
                return None
            if kinds[c] == "num":
                return float(str(v).replace(",", ""))
            if kinds[c] == "date":
                try:
                    return _dt.date.fromisoformat(str(v).strip()[:10])
                except ValueError:
                    return None
            return str(v)
        data = [[conv(c, r.get(c)) for c in cols] for r in rows]
        con.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(cols))})", data)
    return kinds


def _jsonable(v: Any) -> Any:
    if v is None or isinstance(v, (str, bool, int)):
        return v
    if isinstance(v, float):
        return None if v != v else round(v, 6)
    return str(v)


def _columns_hint(con, per_table: int = 40) -> str:
    """After a bad column or table name: what the loaded tables really have, so the SQL can be corrected."""
    try:
        got = con.execute("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'main' "
                          "ORDER BY table_name, ordinal_position").fetchall()
    except Exception:  # noqa: BLE001
        return ""
    by: dict = {}
    for t, c in got:
        by.setdefault(t, []).append(c)
    if not by:
        return ""
    parts = []
    for t, cs in by.items():
        shown = ", ".join(cs[:per_table]) + (f", ... ({len(cs)} in all)" if len(cs) > per_table else "")
        parts.append(f"{t}({shown})")
    return " | columns available: " + "; ".join(parts)


def run(rows: List[dict], sql: str, max_rows: int = 5000, timeout_s: float = 10.0,
        memory_limit: str = "2GB", tables: Optional[Dict[str, List[dict]]] = None,
        empty_columns: Optional[Dict[str, List[str]]] = None) -> Dict[str, Any]:
    """Guard `sql`, load `rows` as table t (or each of `tables` {name: rows}, for joins), run it.
    Returns {columns, rows, row_count, truncated, seconds, kinds}."""
    _need()
    import threading
    import duckdb
    guard_sql(sql, tables=list(tables) if tables else None)
    con = duckdb.connect(":memory:", config={"memory_limit": memory_limit})
    try:
        if tables:
            for name in tables:
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                    raise SQLError(f"bad table name {name!r}")
            kinds = {name: load_rows(con, rws, name, (empty_columns or {}).get(name)) for name, rws in tables.items()}
        else:
            kinds = load_rows(con, rows)
        t0 = time.time()
        cur = con.cursor()
        timer = threading.Timer(timeout_s, cur.interrupt)
        timer.start()
        try:
            rel = cur.execute(sql)
            cols = [d[0] for d in rel.description] if rel.description else []
            data = rel.fetchmany(max_rows + 1)
        except duckdb.InterruptException:
            raise SQLError(f"the query ran longer than {timeout_s:g}s and was stopped")
        except duckdb.Error as e:
            msg = str(e).splitlines()[0][:400]
            if isinstance(e, (duckdb.BinderException, duckdb.CatalogException)):
                msg += _columns_hint(con)
            raise SQLError(msg)
        finally:
            timer.cancel()
            cur.close()
    finally:
        con.close()
    return {"columns": cols, "rows": [[_jsonable(v) for v in r] for r in data[:max_rows]],
            "row_count": min(len(data), max_rows), "truncated": len(data) > max_rows,
            "seconds": round(time.time() - t0, 3), "kinds": kinds}
