"""
memory.py: long-term memory stored in WaveflowDB, in one place.

The waveflowdb-memory MCP server and WaveflowDB Analyst both use this store; neither has its own.

Each memory is one small document in a namespace:

    memory_id:mem_20261112_153000_ab12cd
    type:memory
    project:waveflowdb
    topic:latency
    tag:cache
    date:2026-11-12
    updated:2026-11-12T15:30:00.123
    rev:1
    words:11
    sha:3f2a9c0d1e4b5a67
    ---
    <the memory text>

The key:value lines are indexed as single tokens, so a filter such as contains {type:memory and project:x} finds
them. Project, topic and tag values are lower case, spaces become "_". `rev` counts the saved versions, `words` and
`sha` describe the text, so a partial or outdated copy is recognised.

Nothing is reported as done until it is confirmed: every save, update and delete is read back, and a
MemoryStoreError says when storage does not hold what was asked for. An unreadable answer is an error, never an
empty list. A ledger remembers the latest revision saved and the memories deleted, because storage can answer from
an older copy for a while: FileLedger keeps it in a file (one per namespace), ProcessLedger in this process.

    from waveflowdb_client.memory import MemoryStore, FileLedger
    store = MemoryStore(index, api_key=key, ledger=FileLedger("~/.waveflowdb-memory/ledger_claude_memory.json"))
    m = store.remember("Deploys go out on Tuesdays", project="ops", topic="deploy")
    store.recall("when do we deploy", project="ops")
"""
from __future__ import annotations

import contextlib
import datetime as _dt
import hashlib
import inspect
import json
import logging
import os
import re
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple

log = logging.getLogger("waveflowdb_client.memory")


class MemoryStoreError(RuntimeError):
    """A memory operation that did not happen, or could not be confirmed. The message says which and why."""


# ── the document format ────────────────────────────────────────────────────────────────────────────────────────
ID_RE = re.compile(r"^mem_\d{8}_\d{6}_[0-9a-f]{6}$")
_FIELD_RE = re.compile(r"^(memory_id|type|project|topic|tag|date|updated|rev|words|sha):(\S+)\s*$")
_FIELD_LINE_RE = re.compile(r"(?m)^(memory_id|type|project|topic|tag|date|updated|rev|words|sha):\S+\s*$")
_SOURCE_RE = re.compile(r"^\s*Source:\s*\S+\s*\[Section \*\d+\*\]\s*")
_PREFIX_RE = re.compile(r"^\s*mem_\d{8}_\d{6}_[0-9a-f]{6}(?:_part\d+)?\s+\d+:\s*")


def label(v: Optional[str]) -> str:
    """A project, topic or tag value as stored: lower case, spaces as _, [a-z0-9_.-] only, at most 60 characters."""
    v = re.sub(r"\s+", "_", (v or "").strip().lower())
    return re.sub(r"[^a-z0-9_.\-]", "", v)[:60]


def new_id() -> str:
    return f"mem_{_dt.datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"


def now() -> str:
    return _dt.datetime.now().isoformat(timespec="milliseconds")


def words(text: str) -> List[str]:
    return re.findall(r"\w+", (text or "").lower())


def sha(content: str) -> str:
    """Fingerprint of a memory's words, insensitive to how storage splits, re-spaces or punctuates the text."""
    return hashlib.sha256(" ".join(words(content)).encode("utf-8")).hexdigest()[:16]


def compose(mid: str, content: str, project: str, topic: str, tags: List[str], date: str, rev: int = 1,
            updated: Optional[str] = None) -> str:
    head = [f"memory_id:{mid}", "type:memory", f"project:{project}"]
    if topic:
        head.append(f"topic:{topic}")
    head += [f"tag:{t}" for t in tags]
    head += [f"date:{date}", f"updated:{updated or now()}", f"rev:{rev}", f"words:{len(words(content))}",
             f"sha:{sha(content)}"]
    return "\n".join(head) + "\n---\n" + content.strip() + "\n"


def as_text(c: Any) -> str:
    """Stored chunk(s) as one string (a chunk can arrive as str, list of str, or dict)."""
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        return join_chunks([as_text(x) for x in c])
    if c is None:
        return ""
    return json.dumps(c)


def join_chunks(parts: List[str]) -> str:
    """Join consecutive chunks of one document: drop each later chunk's 'Source: ..' / 'mem_.. N:' marker and the
    text it repeats from the end of the previous chunk (chunks overlap)."""
    parts = [p for p in parts if p]
    out = parts[0] if parts else ""
    for p in parts[1:]:
        p = _PREFIX_RE.sub("", _SOURCE_RE.sub("", p))
        for k in range(min(len(out), len(p)), 19, -1):
            if out.endswith(p[:k]):
                p = p[k:]
                break
        out = out.rstrip() + " " + p.lstrip()
    return out


def parse(text: str) -> Dict[str, Any]:
    """Memory dict from a stored document: the multi-line layout or the flattened one the index returns
    ('mem_.. 1: memory_id:.. type:memory project:x ... --- body'), with or without a 'Source: ...' prefix or a leading
    record delimiter. `complete` is False when the text does not match the fingerprint saved with it."""
    text = _SOURCE_RE.sub("", text or "")
    text = _PREFIX_RE.sub("", text)
    text = re.sub(r"^\s*-{2,}[^\n{]*?-{2,}\s*(?=memory_id:)", "", text)       # a leading record delimiter
    head, sep, body = text.partition("\n---\n")
    if not sep:
        m_sep = re.search(r"\s---\s", text)
        if m_sep and "memory_id:" in text[:m_sep.start()]:
            head, body, sep = text[:m_sep.start()], text[m_sep.end():], "---"
        else:
            head, body = text, ""
    m: Dict[str, Any] = {"id": None, "project": None, "topic": None, "tags": [], "date": None, "updated": None,
                         "rev": 0, "sha": None, "words": None}
    for tok in head.split():
        f = _FIELD_RE.match(tok)
        if not f:
            continue
        k, v = f.groups()
        if k == "memory_id":
            m["id"] = v if ID_RE.match(v) else None
        elif k == "tag":
            m["tags"].append(v)
        elif k in ("rev", "words"):
            m[k] = int(v) if v.isdigit() else (0 if k == "rev" else None)
        elif k in ("project", "topic", "date", "updated", "sha"):
            m[k] = v
    if m["id"] is None and "memory_id:" in head:
        f = re.search(r"memory_id:(mem_\d{8}_\d{6}_[0-9a-f]{6})\b", head)
        m["id"] = f.group(1) if f else None
    m["content"] = body.strip() if sep else _FIELD_LINE_RE.sub("", text).strip()
    # complete: the text is the one fingerprinted when saved - or at least as long (storage may return the overlap
    # between chunks twice); a copy with fewer words than were saved is only part of the memory
    m["complete"] = m["sha"] is None or sha(m["content"]) == m["sha"] or \
        (m["words"] is not None and m["words"] > 0 and len(words(m["content"])) >= m["words"])
    return m


def sort_key(m: Dict[str, Any]) -> tuple:
    """Newest first: by the time of the last save (older memories only carry a date), then by id."""
    return (m.get("updated") or (m.get("date") or "") + "T00:00:00", m.get("rev") or 0, m.get("id") or "")


def contains(project: str = "", topic: str = "", tag: str = "") -> str:
    """The filter that selects memories (optionally of one project / topic / tag)."""
    parts = ["type:memory"]
    for k, v in (("project", project), ("topic", topic), ("tag", tag)):
        if label(v):
            parts.append(f"{k}:{label(v)}")
    return "{" + " and ".join(parts) + "}"


def is_memory_doc(file_name: str) -> bool:
    return bool(re.match(r"^mem_\d{8}_\d{6}_[0-9a-f]{6}", os.path.basename(file_name or "")))


def _base_id(file_name: str) -> Optional[str]:
    base = re.sub(r"(_part\d+)?(\.txt)?$", "", os.path.basename(str(file_name or "")))
    return base if ID_RE.match(base) else None


# ── secrets ────────────────────────────────────────────────────────────────────────────────────────────────────
_CRED_KV_RE = re.compile(r"(?i)\b(api[_-]?key|access[_-]?key|secret|password|passwd|pwd|token|bearer|auth)\b\s*[:=]\s*\S{6,}")
_CRED_PREFIX_RE = re.compile(
    r"(?i)(?:\bsk-[a-z0-9_\-]{8,}|\bsk_(?:live|test)_[a-z0-9]{8,}|\bgh[pousr]_[a-z0-9]{20,}|\bgithub_pat_[a-z0-9_]{20,}"
    r"|\bxox[abprs]-[a-z0-9\-]{10,}|\bakia[0-9a-z]{16}\b|\baiza[0-9a-z_\-]{30,}|\beyj[a-z0-9_\-]{10,}\.[a-z0-9_\-]{10,})")
_CRED_WORD_RE = re.compile(r"(?i)(api[_\-.]?key|apikey|secret|password|passwd|token|bearer|credential)")


def looks_random(v: str) -> bool:
    """A long run of letters and digits with no word structure, like a generated key."""
    for run in re.findall(r"[A-Za-z0-9+/=_\-]{24,}", v):
        core = re.sub(r"[_\-]", "", run)
        if len(core) >= 24 and re.search(r"\d", core) and re.search(r"[A-Za-z]", core) and \
                len(set(core)) >= 12 and not re.fullmatch(r"[a-z]+(?:\d{1,4})?", core):
            return True
    return False


def secret_in(value: str, is_label: bool = False, api_key: str = "") -> bool:
    """True when `value` looks like it holds a credential. Labels are short names, so they are held to a stricter
    rule: a credential word followed by a value, a known key format or a key-like random string."""
    if not value:
        return False
    if api_key and (api_key in value or (is_label and label(api_key) and label(api_key) in label(value))):
        return True
    if _CRED_KV_RE.search(value) or _CRED_PREFIX_RE.search(value):
        return True
    if is_label:
        if looks_random(value):
            return True
        rest = _CRED_WORD_RE.sub("", value)
        if _CRED_WORD_RE.search(value) and re.search(r"[A-Za-z0-9]{8,}", rest) and re.search(r"\d", rest):
            return True
    return False


def check_secret(text: str, api_key: str = "") -> None:
    if api_key and api_key in text:
        raise MemoryStoreError("refused: the text contains the WaveflowDB API key")
    if _CRED_KV_RE.search(text) or _CRED_PREFIX_RE.search(text):
        raise MemoryStoreError("refused: the text looks like it contains a credential; store a description instead")


def check_labels(project: Optional[str], topic: Optional[str], tags, api_key: str = "") -> None:
    """Refuse a credential-like project, topic or tag: labels are stored and returned in every listing. The value
    itself is never repeated in the error."""
    for field, vals in (("project", [project]), ("topic", [topic]), ("tag", list(tags or []))):
        for v in vals:
            if v and secret_in(str(v), is_label=True, api_key=api_key):
                raise MemoryStoreError(f"refused: the {field} looks like a credential (API key, password or token). "
                                       "Labels are stored and shown in every listing; use a plain name instead")


def redact(m: Dict[str, Any], api_key: str = "") -> Dict[str, Any]:
    """Labels that look like credentials (saved before they were refused) are never returned."""
    r = "[redacted]"
    m["project"] = r if m.get("project") and secret_in(m["project"], True, api_key) else m.get("project")
    m["topic"] = r if m.get("topic") and secret_in(m["topic"], True, api_key) else m.get("topic")
    m["tags"] = [r if secret_in(t, True, api_key) else t for t in m.get("tags") or []]
    return m


# ── what this store itself has written: revisions and deletions ─────────────────────────────────────────────────
class FileLedger:
    """The latest revision saved for each memory and the memories deleted, in a small JSON file (one per namespace).
    Storage can answer from an older copy for a while (a replica, a cache); the ledger lets the store notice that
    instead of returning, or building on, outdated data. Several processes can share the file."""

    def __init__(self, path: str):
        self.path = os.path.expanduser(path)
        self._lock = threading.Lock()

    def _load(self) -> dict:
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict):
                return {"rev": dict(d.get("rev") or {}), "deleted": dict(d.get("deleted") or {})}
        except (OSError, ValueError):
            pass
        return {"rev": {}, "deleted": {}}

    def _save(self, d: dict) -> None:
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp = f"{self.path}.{os.getpid()}.{threading.get_ident()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f)
        os.replace(tmp, self.path)

    def rev(self, mid: str) -> int:
        return int(self._load()["rev"].get(mid) or 0)

    def deleted(self) -> set:
        return set(self._load()["deleted"])

    def saved(self, mid: str, rev: int) -> None:
        with self._lock:
            d = self._load()                       # re-read: another process may have written meanwhile
            d["rev"][mid] = max(int(d["rev"].get(mid) or 0), int(rev))
            d["deleted"].pop(mid, None)
            self._save(d)

    def forgot(self, mid: str) -> None:
        with self._lock:
            d = self._load()
            d["deleted"][mid] = now()
            d["rev"].pop(mid, None)
            self._save(d)


class ProcessLedger:
    """The same, kept in this process only: `revs` {(scope, id): rev} and `gone` {(scope, id)}, which several stores
    (one per namespace) can share by passing the same dict and set."""

    def __init__(self, scope: str = "", revs: Optional[dict] = None, gone: Optional[set] = None,
                 lock: Optional[Any] = None):
        self.scope = scope
        self.revs = revs if revs is not None else {}
        self.gone = gone if gone is not None else set()
        self._lock = lock or threading.Lock()

    def rev(self, mid: str) -> int:
        return int(self.revs.get((self.scope, mid)) or 0)

    def deleted(self) -> set:
        return {m for s, m in self.gone if s == self.scope}

    def saved(self, mid: str, rev: int) -> None:
        with self._lock:
            k = (self.scope, mid)
            self.revs[k] = max(int(self.revs.get(k) or 0), int(rev))
            self.gone.discard(k)

    def forgot(self, mid: str) -> None:
        with self._lock:
            self.gone.add((self.scope, mid))
            self.revs.pop((self.scope, mid), None)


# ── the store ──────────────────────────────────────────────────────────────────────────────────────────────────
_BUSY_RE = re.compile(r"(?i)\b(busy|unreachable|retry later|retry after|throttl|too many requests|queue full)\b")
_NO_NS_RE = re.compile(r"(?i)(no data found for namespace|path does not exist|not been initiali[sz]ed|"
                       r"document store not found|namespace .* (?:does not exist|not found))")


def error_of(r: Any) -> Optional[str]:
    """Error text from an SDK response, or None."""
    if not isinstance(r, dict):
        return "no response"
    if r.get("success") is False or r.get("error"):
        return str(r.get("message") or r.get("error"))
    for b in r.get("batches") or []:
        if not b.get("success"):
            resp, e = b.get("response") or {}, b.get("error") or {}
            return str(resp.get("message") or e.get("message") or "batch failed")
    sc = r.get("status_code")
    if isinstance(sc, int) and sc >= 400:
        return str(r.get("message") or sc)
    return None


def is_new_namespace(r: Any) -> bool:
    """True for the answer to a read of a namespace nothing was ever saved to (a valid 'no memories')."""
    return isinstance(r, dict) and bool(_NO_NS_RE.search(str(r.get("message") or "")))


def _unreadable(what: str) -> MemoryStoreError:
    return MemoryStoreError(f"WaveflowDB returned an unreadable {what} response; the result is unknown, "
                            "so nothing is reported (try again)")


class MemoryStore:
    """remember / recall / update / forget / list against one WaveflowDB index (the memory namespace).

    index             an SDK Index (vl.Index("claude_memory"))
    api_key           refused when it appears in a memory or a label
    ledger            FileLedger or ProcessLedger (default: a ProcessLedger of its own)
    max_chars         longest memory accepted; with truncate=True a longer one is cut instead of refused
    verify_tries      how often a write is read back before it counts as failed
    record_delimiter  written before each memory, so the node keeps one memory in one record (its CHUNK_DELIMITER)
    quiet             a context manager wrapped around every SDK call (the MCP server sends SDK prints to stderr)
    """

    def __init__(self, index, api_key: str = "", ledger=None, max_chars: int = 8000, truncate: bool = False,
                 verify_tries: int = 4, verify_delay: float = 0.25, verify_cap: float = 2.0,
                 record_delimiter: str = "", quiet: Optional[Callable[[], Any]] = None):
        self.ix, self.api_key = index, api_key or ""
        self.ledger = ledger if ledger is not None else ProcessLedger(str(getattr(index, "name", "") or ""))
        self.max_chars, self.truncate = int(max_chars), truncate
        self.verify_tries, self.verify_delay, self.verify_cap = max(1, int(verify_tries)), verify_delay, verify_cap
        self.delim, self.quiet = record_delimiter or "", quiet or contextlib.nullcontext

    # ── storage access ──
    def _call(self, method: str, *a, empty_ok: bool = False, **k):
        """Call an Index method; MemoryStoreError on any failure. With empty_ok, a read of a namespace that does not
        exist yet returns None (there are simply no memories)."""
        fn = getattr(self.ix, method)
        try:
            params = inspect.signature(fn).parameters
            k = {key: v for key, v in k.items() if key in params or any(
                p.kind is p.VAR_KEYWORD for p in params.values())}       # options an older SDK does not know
        except (TypeError, ValueError):
            pass
        try:
            with self.quiet():
                r = fn(*a, **k)
        except MemoryStoreError:
            raise
        except Exception as exc:                      # connection refused, timeout, ...
            log.exception("WaveflowDB %s raised", method)
            raise MemoryStoreError(f"WaveflowDB {method} failed: {type(exc).__name__}: {exc}") from exc
        if empty_ok and is_new_namespace(r):
            return None
        e = error_of(r)
        if e:
            if _BUSY_RE.search(e) or (isinstance(r, dict) and r.get("status_code") in (429, 503)):
                raise MemoryStoreError(f"WaveflowDB is busy ({e}); nothing was changed - try again in a moment")
            raise MemoryStoreError(f"WaveflowDB {method} failed: {e}")
        return r

    def _doc(self, mid, content, project, topic, tags, date, rev, updated) -> str:
        doc = compose(mid, content, project, topic, tags, date, rev, updated)
        return f"{self.delim}\n{doc}" if self.delim else doc

    def _rows(self, keyword: str, limit: int) -> List[Tuple[str, Any]]:
        """(stored key, content) pairs from a document listing; [] when nothing was ever saved."""
        r = self._call("get", keyword=keyword, limit=limit, empty_ok=True)
        if r is None:
            return []
        rep = r.get("reply") if isinstance(r, dict) else None
        if not isinstance(rep, dict):
            raise _unreadable("read")
        docs, cont = rep.get("docs"), rep.get("content")
        if docs in (None, "") and cont in (None, ""):
            return []
        if not isinstance(docs, list) or not isinstance(cont, list) or len(cont) < len(docs):
            raise _unreadable("read")
        return [(k, cont[i]) for i, k in enumerate(docs) if isinstance(k, str)]

    @staticmethod
    def _assemble(mid: str, rows: List[Tuple[str, Any]]) -> Optional[Dict[str, Any]]:
        """The memory `mid` from listing rows: all its stored parts, in order."""
        pat = re.compile(rf"^{re.escape(mid)}(?:_part(\d+))?(?:\.txt)?$")
        parts = sorted((int(m.group(1) or 1), c) for k, c in rows if (m := pat.match(k)))
        if not parts:
            return None
        m = parse(join_chunks([as_text(c) for _n, c in parts]))
        m["id"] = mid
        return m

    def read(self, memory_id: str, strict: bool = False) -> Optional[Dict[str, Any]]:
        """Stored memory by id, or None if it does not exist. strict: refuse a copy that is not the whole memory."""
        m = self._assemble(memory_id, self._rows(memory_id, 50))
        if m is not None and strict and not m["complete"]:
            raise MemoryStoreError(f"could not read the whole of memory {memory_id} (storage returned only part of it); "
                                   "nothing was changed - try again")
        return m

    def _read_all(self, ids: set) -> Dict[str, Dict[str, Any]]:
        """Many memories in one listing call; any the listing did not cover is read on its own."""
        rows = self._rows("mem_", 5000)
        out = {mid: m for mid in ids if (m := self._assemble(mid, rows)) is not None}
        for mid in ids - set(out):
            m = self.read(mid)
            if m is not None:
                out[mid] = m
        return out

    @staticmethod
    def _matches(m: Dict[str, Any], project: str, topic: str, tag: str) -> bool:
        """The memory's CURRENT labels match the filter (a search index can lag behind an update)."""
        if label(project) and m.get("project") != label(project):
            return False
        if label(topic) and m.get("topic") != label(topic):
            return False
        if label(tag) and label(tag) not in (m.get("tags") or []):
            return False
        return True

    def _public(self, m: Dict[str, Any]) -> Dict[str, Any]:
        out = {k: m.get(k) for k in ("id", "project", "topic", "tags", "date", "updated", "rev", "content")}
        if not m.get("complete", True):
            out["warning"] = "only part of this memory could be read"
        return redact(out, self.api_key)

    @staticmethod
    def _write_problem(r: Any, mid: str) -> Tuple[Optional[str], Optional[str]]:
        """(error, warning) from the node's answer to a save; the read-back decides in the end."""
        rep = r.get("reply") if isinstance(r, dict) else None
        docs = rep.get("docs") if isinstance(rep, dict) else None
        if not isinstance(docs, dict):
            return None, None
        for f in docs.get("failed_files") or []:
            name = str((f or {}).get("safe_name") or (f or {}).get("file") or (f or {}).get("name") or "") \
                if isinstance(f, dict) else str(f)
            if not name or mid in name:
                reason = (f.get("reason") or f.get("error") or "failed") if isinstance(f, dict) else "failed"
                return f"storage refused the memory: {reason}", None
        for c in docs.get("conflicts") or []:
            if isinstance(c, dict) and mid in str(c.get("base") or ""):
                return f"storage refused the memory: {c.get('reason') or 'conflict'}", None
        st = docs.get("staged_files")
        if isinstance(st, dict) and any(mid in str(k) for k in st):
            return "storage accepted only part of the memory", None
        sk = docs.get("skipped_files")
        if isinstance(sk, dict):
            for k, v in sk.items():
                if mid in str(k) and str(v).startswith("busy"):
                    return "the memory is being written by another request", None
        if docs.get("sync_error"):
            return None, f"saved, but the search index was not updated yet ({docs['sync_error']}); recall may miss it for a while"
        return None, None

    def _confirm(self, mid: str, want: Optional[Dict[str, Any]]) -> Tuple[str, Optional[Dict[str, Any]]]:
        """Read the memory back until storage holds `want` (rev + sha + labels), or nothing when want is None.
        Returns ("ok" | "missing" | "present" | "different", what was read)."""
        seen = None
        for i in range(self.verify_tries):
            seen = self.read(mid)
            if want is None:
                if seen is None:
                    return "ok", None
            elif seen is not None and seen["rev"] == want["rev"] and seen["sha"] == want["sha"] and seen["complete"] \
                    and seen["project"] == want["project"] and (seen["topic"] or "") == (want["topic"] or "") \
                    and sorted(seen["tags"]) == sorted(want["tags"]):
                return "ok", seen
            if i + 1 < self.verify_tries:
                time.sleep(min(self.verify_cap, self.verify_delay * 2 ** i))
        if want is None:
            return "present", seen
        return ("missing" if seen is None else "different"), seen

    def _content(self, content: str) -> str:
        content = (content or "").strip()
        if len(content) > self.max_chars:
            if not self.truncate:
                raise MemoryStoreError(f"content is {len(content)} characters; keep a memory under {self.max_chars}")
            content = content[:self.max_chars].strip()
        return content

    @staticmethod
    def check_id(memory_id: str) -> None:
        if not ID_RE.match(memory_id or ""):
            raise MemoryStoreError(f"not a memory id: {memory_id!r} (expected mem_YYYYMMDD_HHMMSS_xxxxxx)")

    # ── operations ──
    def remember(self, content: str, project: str = "general", topic: str = "", tags: Optional[List[str]] = None) -> Dict[str, Any]:
        """Save one memory. Returns {memory_id, project, topic, tags, date, saved} once it is confirmed in storage."""
        content = (content or "").strip()
        if not content:
            raise MemoryStoreError("content is empty")
        content = self._content(content)
        check_secret(content, self.api_key)
        check_labels(project, topic, tags, self.api_key)
        mid, date, upd = new_id(), _dt.date.today().isoformat(), now()
        proj, top = label(project) or "general", label(topic)
        tg = sorted({label(t) for t in (tags or []) if label(t)})
        r = self._call("add", documents=[self._doc(mid, content, proj, top, tg, date, 1, upd)], ids=[f"{mid}.txt"])
        err, warn = self._write_problem(r, mid)
        if err:
            raise MemoryStoreError(f"the memory was not saved: {err}")
        state, _seen = self._confirm(mid, {"rev": 1, "sha": sha(content), "project": proj, "topic": top, "tags": tg})
        if state != "ok":
            raise MemoryStoreError("the memory was not saved: WaveflowDB answered without an error, but the memory is "
                                   + ("not in storage" if state == "missing" else "stored differently than sent")
                                   + "; try again")
        self.ledger.saved(mid, 1)
        out = {"memory_id": mid, "project": proj, "topic": top or None, "tags": tg, "date": date, "saved": True}
        if warn:
            out["warning"] = warn
        return out

    def recall(self, query: str, project: str = "", topic: str = "", limit: int = 5, tag: str = "") -> List[Dict[str, Any]]:
        """The memories most relevant to a question (semantic search), optionally of one project / topic / tag."""
        q = re.sub(r"[\r\n]+", " ", (query or "").strip()) or "memory"
        q = q.replace("\\", "\\\\").replace('"', '\\"')          # quoted for VQL: the node reads \" and \\
        limit = max(1, min(20, int(limit)))
        vql = f'select top {limit} where query is "{q}" contains {contains(project, topic, tag)}'
        r = self._call("query", vql, top_k=limit, filter=True, filters=[], search_type="flat_filter", empty_ok=True)
        if r is None:
            return []
        rep = r.get("reply") if isinstance(r, dict) else None
        items = rep.get("content") if isinstance(rep, dict) else None
        if not isinstance(items, list):
            raise _unreadable("search")
        gone, out, seen, dropped = self.ledger.deleted(), [], set(), 0
        for it in items:
            if not isinstance(it, dict) or not isinstance(it.get("chunks"), (dict, list)):
                raise _unreadable("search")
            ch = it["chunks"].get("chunk") if isinstance(it["chunks"], dict) else it["chunks"]
            for c in ch if isinstance(ch, list) else [ch]:
                m = parse(as_text(c))
                if not m["id"]:
                    m["id"] = _base_id(it.get("file_name"))
                if not m["id"]:
                    dropped += 1                      # no id: it could not be updated or deleted
                    continue
                if m["id"] in seen or m["id"] in gone:
                    continue
                if not m["complete"] or m["rev"] < self.ledger.rev(m["id"]):
                    fresh = self.read(m["id"])        # a part of a long memory, or an older copy: the whole, current one
                    if fresh is None:
                        continue
                    m = fresh
                if not self._matches(m, project, topic, tag):
                    continue
                seen.add(m["id"])
                out.append(self._public(m))
        if dropped:
            log.warning("recall: %d result(s) without a memory id were left out", dropped)
        return out[:limit]

    def update(self, memory_id: str, content: str = "", project: str = "", topic: str = "",
               tags: Optional[List[str]] = None) -> Dict[str, Any]:
        """Replace a memory's text and/or labels; empty arguments keep the current value. Returns
        {memory_id, project, topic, tags, date, rev, updated} once the new version is confirmed in storage."""
        self.check_id(memory_id)
        if memory_id in self.ledger.deleted():
            raise MemoryStoreError(f"memory {memory_id} was deleted")
        cur = self.read(memory_id, strict=True)
        if cur is None:
            raise MemoryStoreError(f"memory {memory_id} not found")
        known = self.ledger.rev(memory_id)
        if cur["rev"] < known:
            raise MemoryStoreError(f"storage returned an older copy of memory {memory_id} (version {cur['rev']}, latest "
                                   f"saved {known}); nothing was changed - try again in a moment")
        check_labels(project, topic, tags, self.api_key)
        new_content = self._content((content or "").strip() or cur["content"])
        check_secret(new_content, self.api_key)
        proj = label(project) or cur["project"] or "general"
        top = label(topic) if topic else (cur["topic"] or "")
        tg = sorted({label(t) for t in tags if label(t)}) if tags is not None else sorted(cur["tags"])
        date, upd, rev = _dt.date.today().isoformat(), now(), max(cur["rev"], known) + 1
        r = self._call("update", documents=[self._doc(memory_id, new_content, proj, top, tg, date, rev, upd)],
                       ids=[f"{memory_id}.txt"])
        err, warn = self._write_problem(r, memory_id)
        if err:
            raise MemoryStoreError(f"the update was not saved: {err}")
        want = {"rev": rev, "sha": sha(new_content), "project": proj, "topic": top, "tags": tg}
        state, seen = self._confirm(memory_id, want)
        if state != "ok":
            if seen is not None and seen["rev"] == cur["rev"] and seen["sha"] == cur["sha"]:
                raise MemoryStoreError(f"the update was not saved; memory {memory_id} is unchanged - try again")
            raise MemoryStoreError(f"the update of memory {memory_id} could not be confirmed: storage "
                                   + ("no longer holds the memory" if seen is None else
                                      f"holds version {seen['rev']}, not the new version {rev}") + "; check it with list_memories")
        self.ledger.saved(memory_id, rev)
        out = {"memory_id": memory_id, "project": proj, "topic": top or None, "tags": tg, "date": date,
               "rev": rev, "updated": True}
        if warn:
            out["warning"] = warn
        return out

    def forget(self, memory_id: str) -> Dict[str, Any]:
        """Delete a memory. Returns {memory_id, deleted: True} once storage no longer holds any of it."""
        self.check_id(memory_id)
        cur = self.read(memory_id)
        if cur is None:
            if memory_id in self.ledger.deleted():
                return {"memory_id": memory_id, "deleted": True, "note": "already deleted"}
            raise MemoryStoreError(f"memory {memory_id} not found")
        self._call("delete", ids=[memory_id])
        state, left = self._confirm(memory_id, None)
        if state != "ok":
            whole = left is not None and left["complete"] and left["sha"] == cur["sha"] and left["rev"] == cur["rev"]
            raise MemoryStoreError(f"memory {memory_id} was " + ("not deleted: it is still stored" if whole else
                                   "only partly deleted: part of it is still stored") + "; try again")
        self.ledger.forgot(memory_id)
        return {"memory_id": memory_id, "deleted": True}

    def list(self, project: str = "", topic: str = "", limit: int = 20, tag: str = "") -> List[Dict[str, Any]]:
        """Stored memories, newest first (by the time of the last save), optionally of one project / topic / tag."""
        limit = max(1, min(50, int(limit)))
        r = self._call("keyword_search", contains(project, topic, tag), top_k=500, empty_ok=True)
        if r is None:
            return []
        rep = r.get("reply") if isinstance(r, dict) else None
        c = rep.get("content") if isinstance(rep, dict) else None
        if not isinstance(c, dict) or not isinstance(c.get("final_result_files"), list):
            raise _unreadable("list")
        ids = {b for k in c["final_result_files"] if isinstance(k, str) and (b := _base_id(k))}
        ids -= self.ledger.deleted()
        if not ids:
            return []
        mems = [m for m in self._read_all(ids).values() if self._matches(m, project, topic, tag)]
        mems.sort(key=sort_key, reverse=True)
        return [self._public(m) for m in mems[:limit]]
