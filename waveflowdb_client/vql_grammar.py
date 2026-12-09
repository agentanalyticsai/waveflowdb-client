"""
vql_grammar.py: the VQL grammar, in one place.

    SELECT [TOP k] [FROM a, b] [WHERE QUERY IS "question"] [CONTAINS {filter} AND {filter} ...]

The node owns this file (app/common/vql_grammar.py) and parses every search with it; the SDK carries an identical copy
(waveflowdb_client/vql_grammar.py), and a test fails when the two differ. Everything else (SDK vql.py, the analyst,
the controller, the VQL editor) uses the SDK's copy, so there is one grammar.

validate(text, profile) reads a query and returns VQL(where, files, question, top), or raises VQLSyntaxError with the
position and a hint. Profiles: "search" (what the node accepts for a search: TOP and WHERE QUERY IS required),
"hybrid" (search, plus FROM or CONTAINS required), "rows" (rows / count / sql: everything optional).
parse_atom(leaf) reads one {column:value} atom. File and column names follow names.py / sdk_names.py.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import List, Optional

try:                                                   # the SDK: waveflowdb_client/names.py
    from .names import FROM_NAME_RE as _FROM_NAME, COLUMN_NAME_RE as _COLUMN_NAME_RE, column_name as _column_name
except ImportError:                                    # the node: common/sdk_names.py
    from common.sdk_names import FROM_NAME_RE as _FROM_NAME, COLUMN_NAME_RE as _COLUMN_NAME_RE, \
        column_name as _column_name

_START = re.compile(r"^\s*SELECT\b", re.I)
# the question in "..." or '...'; inside it \" (or \') and \\ are escapes, as validate() and the node read them
_QUESTION = re.compile(r'\bWHERE\s+QUERY\s+IS\s+(?:"((?:\\.|[^"\\])*)"|\'((?:\\.|[^\'\\])*)\')', re.I | re.S)


def _unquote(m) -> str:
    q, body = ('"', m.group(1)) if m.group(1) is not None else ("'", m.group(2))
    return re.sub(r"\\([%s\\])" % re.escape(q), r"\1", body)




@dataclass
class VQL:
    where: str = ""                                 # the CONTAINS filter, "" when there is none
    files: List[str] = field(default_factory=list)  # the FROM names, [] for every file
    question: Optional[str] = None                  # WHERE QUERY IS "..."
    top: Optional[int] = None


class VQLSyntaxError(ValueError):
    """A VQL query that does not follow the grammar. A ValueError, so existing handlers keep working.
    ``.message`` says what is wrong, ``.pos`` where (0-based, or None), ``.hint`` how to fix it;
    ``str(e)`` / ``.pretty`` show the query with a caret under the position."""

    def __init__(self, message, text="", pos=None, hint=None):
        self.message, self.text, self.pos, self.hint = message, text, pos, hint
        super().__init__(self.pretty)

    @property
    def pretty(self):
        out = self.message + (f" (at position {self.pos})" if self.pos is not None else "")
        if self.text and self.pos is not None and "\n" not in self.text:
            out += "\n  " + self.text + "\n  " + " " * min(self.pos, len(self.text)) + "^"
        if self.hint:
            out += "\n  hint: " + self.hint
        return out

    def as_dict(self):
        return {"message": self.message, "pos": self.pos, "hint": self.hint, "pretty": self.pretty}


_KW = lambda w: re.compile(w + r"(?![A-Za-z0-9_])", re.I)
_LOGIC = re.compile(r"(AND|OR)(?![A-Za-z0-9_])", re.I)
_INT = re.compile(r"\d+(?![A-Za-z0-9_])")
_EXAMPLE = 'SELECT TOP 10 FROM notes WHERE QUERY IS "your question" CONTAINS {keyword}'


def validate(text, profile: str = "search") -> "VQL":
    """Check a VQL query against the grammar and return it parsed. Raises VQLSyntaxError with the position and a hint.

    profile "search" (index.query): what the node accepts:
        SELECT TOP <n> [FROM name, name] WHERE QUERY IS "question" [CONTAINS {group} [AND|OR {group} ...]]
    profile "hybrid" (index.query with filter=True): the search profile, and at least one of FROM or CONTAINS {...} is mandatory,
        because they are the filter: FROM restricts the search to those files, CONTAINS to passages/rows with those terms.
    profile "rows" (rows / count / sql): TOP, FROM, WHERE QUERY IS and CONTAINS are all optional.
    """
    if not isinstance(text, str):
        raise VQLSyntaxError("the query must be a string", "")
    s = text
    n = len(s)
    pos = 0
    strict = profile in ("search", "hybrid")

    def err(msg, at=None, hint=None):
        raise VQLSyntaxError(msg, s, pos if at is None else at, hint)

    def ws():
        nonlocal pos
        while pos < n and s[pos].isspace():
            pos += 1

    def peek(rx):
        ws()
        return rx.match(s, pos) is not None

    def accept(rx):
        nonlocal pos
        ws()
        m = rx.match(s, pos)
        if not m:
            return None
        pos = m.end()
        return m.group(0)

    def at_end():
        ws()
        return pos >= n

    if not _START.match(s):
        err("a VQL query starts with SELECT", 0, "e.g. " + _EXAMPLE)
    accept(_KW("SELECT"))
    top = None
    if accept(_KW("TOP")):
        t = accept(_INT)
        if t is None or int(t) <= 0:
            err("TOP must be followed by a positive whole number", hint="e.g. SELECT TOP 10 ...")
        top = int(t)
    elif strict:
        err("missing TOP: write SELECT TOP <n> ...", hint="e.g. " + _EXAMPLE)

    files = []
    if accept(_KW("FROM")):
        while True:
            if peek(_KW("WHERE")) or peek(_KW("CONTAINS")) or at_end():
                err("FROM needs a file name", hint="e.g. FROM notes, or leave FROM out to use every file")
            ws()
            start = pos
            name = accept(_FROM_NAME) if strict else None
            if not strict:
                m = _FROM_NAME.match(s, pos)
                if m:
                    pos = m.end()
                    name = m.group(0)
                    while True:                              # a name may hold spaces: stop at , WHERE CONTAINS or the end
                        save = pos
                        ws()
                        if pos >= n or s[pos] == "," or peek(_KW("WHERE")) or peek(_KW("CONTAINS")):
                            pos = save
                            break
                        m2 = _FROM_NAME.match(s, pos)
                        if not m2:
                            err("FROM takes comma-separated file names only", pos)
                        name += " " + m2.group(0)
                        pos = m2.end()
            if name is None:
                err("FROM takes comma-separated file names only", start)
            if strict:
                ws()
                if pos < n and s[pos] != "," and not peek(_KW("WHERE")) and not peek(_KW("CONTAINS")):
                    bad = re.match(r"[^,]*?(?=\s+(?:WHERE|CONTAINS)\b|,|$)", s[start:], re.I | re.S)
                    shown = (bad.group(0) if bad else s[start:start + 20]).strip()
                    err(f"FROM takes plain file names, as stored (no spaces or commas), found {shown!r}", start,
                        "files with spaces are stored with _ : New Text Document -> New_Text_Document")
            files.append(name.strip())
            ws()
            if pos < n and s[pos] == ",":
                pos += 1
                continue
            break

    question = None
    qpos = pos
    if peek(_KW("WHERE")):
        accept(_KW("WHERE"))
        if not (accept(_KW("QUERY")) and accept(_KW("IS"))):
            err('after WHERE write QUERY IS "your question"', hint='WHERE QUERY IS "..."')
        ws()
        if pos >= n or s[pos] not in "\"'":
            err('QUERY IS must be followed by the question in quotes', hint='WHERE QUERY IS "problem statement"')
        q, start, i, out = s[pos], pos, pos + 1, []
        while i < n:
            c = s[i]
            if c == "\\" and i + 1 < n and s[i + 1] in (q, "\\"):
                out.append(s[i + 1])
                i += 2
                continue
            if c == q:
                break
            out.append(c)
            i += 1
        else:
            err(f"the question is missing its closing {q}", start, "close the quote: WHERE QUERY IS \"...\"")
        question = "".join(out)
        if not question.strip():
            err("the question between the quotes is empty", start)
        pos = i + 1
    elif strict:
        err('missing WHERE QUERY IS "..." (the question to search for)', qpos, "e.g. " + _EXAMPLE)

    where = ""
    if profile == "hybrid" and at_end() and not files:
        err("hybrid search (filter=True) needs a FROM or a CONTAINS {...}: they are the filter, and this query has neither", n,
            'add FROM <file> to search one file, or CONTAINS {keyword} / {column:value}; for a meaning search over everything use filter=False')
    if not at_end():
        cpos = pos
        if not accept(_KW("CONTAINS")):
            err("unexpected text; after the question only CONTAINS {...} is allowed", cpos,
                "CONTAINS {keyword} or CONTAINS {column:value}")
        ws()
        cstart = pos

        def group():
            nonlocal pos
            ws()
            if pos >= n or s[pos] != "{":
                if pos < n and s[pos] in "()":
                    err("parentheses are only allowed inside { }", pos)
                err("CONTAINS must be followed by a { } group", pos, "CONTAINS {status:shipped}")
            start, depth, i = pos, 0, pos + 1
            while i < n:
                c = s[i]
                if c == "{":
                    err("nested { } are not allowed", i, "write one group per { }, joined with AND / OR")
                if c == "}":
                    if depth != 0:
                        err("unbalanced ( ) inside the { } group", i)
                    if not s[start + 1:i].strip():
                        err("empty { } group", start, "put a keyword or column:value inside")
                    pos = i + 1
                    return
                if c == "(":
                    depth += 1
                elif c == ")":
                    depth -= 1
                    if depth < 0:
                        err("unbalanced ( ) inside the { } group", i)
                i += 1
            err("the { group is never closed: add a closing }", n, "e.g. CONTAINS {agentanalytics}")

        group()
        while not at_end():
            lpos = pos
            op = accept(_LOGIC)
            if op is None:
                err("between { } groups only AND / OR are allowed", lpos, "{a:1} AND {b:2}")
            if at_end():
                err(f"the query ends with a dangling {op.upper()}", pos, "add another { } group or remove it")
            group()
        where = s[cstart:].strip()

    return VQL(where=where, files=files, question=question, top=top)


def check(text, profile: str = "search"):
    """validate() that returns None when the query is fine, else the VQLSyntaxError as a dict (message, pos, hint, pretty)."""
    try:
        validate(text, profile)
        return None
    except VQLSyntaxError as e:
        return e.as_dict()


def is_vql(text) -> bool:
    """True for a string that is a VQL query (starts with SELECT), False for a plain filter such as ``{a:b}``."""
    return isinstance(text, str) and _START.match(text) is not None


def parse(text: str) -> VQL:
    """Read a VQL query (any profile: TOP, FROM, WHERE QUERY IS and CONTAINS optional; a FROM name may hold spaces).
    Raises ValueError (VQLSyntaxError), saying what is wrong and where, when it cannot."""
    if not is_vql(text):
        raise ValueError("a VQL query starts with SELECT, e.g. SELECT FROM autosales CONTAINS {status:shipped}")
    return validate(text, "rows")


def resolve(text: str) -> VQL:
    """parse(), and refuse a query that selects nothing (the node scans a filter or named files, not everything)."""
    v = parse(text)
    if not v.where and not v.files:
        raise ValueError("the query selects no rows: add FROM <file> or CONTAINS {...}")
    return v


# ── one {column:value} atom of a CONTAINS group ───────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class Atom:
    col: str
    kind: str                      # 'eq' | 'range'
    value: Optional[str] = None    # eq
    lo: Optional[str] = None       # range raw bound, None = open
    hi: Optional[str] = None
    lo_incl: bool = True
    hi_incl: bool = True


_C = _COLUMN_NAME_RE.pattern       # a column name in a filter: the stored-name rule
_RANGE_RE = re.compile(rf"^({_C}):\[\s*(.*?)\s+to\s+(.*?)\s*\]$")
_CMP_RE = re.compile(rf"^({_C}):(>=|<=|>|<)\s*(.+)$")
_EQ_RE = re.compile(rf"^({_C}):(.+)$")


def parse_atom(leaf: str) -> Optional[Atom]:
    """A CONTAINS leaf as a typed atom ({sales:>=1000}, {date:[2026-01-01 TO *]}, {status:shipped}), or None when it is
    not one (a plain keyword). The column is the stored column name (column_name), compared in lower case."""
    s = unicodedata.normalize("NFC", leaf or "").strip().lower()
    if ":" not in s:
        return None
    m = _RANGE_RE.match(s)
    if m:
        lo, hi = m.group(2).strip(), m.group(3).strip()
        return Atom(_column_name(m.group(1)), "range", lo=None if lo in ("*", "") else lo, hi=None if hi in ("*", "") else hi)
    m = _CMP_RE.match(s)
    if m:
        op, raw = m.group(2), m.group(3).strip()
        if op == ">=":
            return Atom(_column_name(m.group(1)), "range", lo=raw, lo_incl=True)
        if op == ">":
            return Atom(_column_name(m.group(1)), "range", lo=raw, lo_incl=False)
        if op == "<=":
            return Atom(_column_name(m.group(1)), "range", hi=raw, hi_incl=True)
        return Atom(_column_name(m.group(1)), "range", hi=raw, hi_incl=False)
    m = _EQ_RE.match(s)
    if m:
        v = m.group(2).strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        return Atom(_column_name(m.group(1)), "eq", value=v)
    return None
