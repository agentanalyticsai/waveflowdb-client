"""
client.py — VectorLakeClient

Main entry point for the VectorLake SDK.  Handles file chunking, batching,
uploads, and all communication with the VectorLake server.

Processing modes
----------------
``sequential`` (default)
    Files are fully chunked first, then batches are uploaded one at a time.
    This is the safest choice when memory or network concurrency is
    constrained, and the only mode that supports checkpoint/resume via
    ``start_from_batch`` / ``end_batch``.

``streaming``
    Extraction and uploading overlap: the first minibatch is sent as soon as
    twice a request's worth of chunks (by size or by count) has been extracted.  For large collections with expensive OCR this
    can cut wall-clock time significantly.  Note that streaming does **not**
    support resume — use sequential mode when checkpoint/resume is needed.
    By default minibatches are still uploaded one at a time; set
    ``Config.streaming_max_concurrent_batches`` (or pass
    ``max_concurrent_batches=`` to an upload method) to allow several
    minibatch uploads to be in flight at once.
"""
from __future__ import annotations

import concurrent.futures
import glob as _glob
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
import uuid as _uuid_mod
from datetime import datetime as _dt, timezone as _timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

import requests

from .config import Config, _DEFAULT_EXTENSIONS
from .exceptions import (
    APIError, ConfigError, DocumentNotFoundError, InvalidSearchTypeError,
    ThrottleError, UploadCancelled, ValidationError, VectorLakeError,
)
from .models import VersionedChunkName
from .utils import BatchManager, FileProcessor, Logger, _unique_source_count, _base_stem
from .utils import (
    BatchManager, FileProcessor, Logger, _unique_source_count,
    clean_filename, sanitize_filenames, read_chunk_note,
)

try:
    from .cloud_extractors import CloudOCRFactory
    _CLOUD_FACTORY_AVAILABLE = True
except ImportError:
    _CLOUD_FACTORY_AVAILABLE = False

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logger.propagate = True  # delegate to root logger (handlers configured by run_utils)

_VALID_SEARCH_TYPES = ("flat", "flat_filter")

_PART_CHUNK_RE = re.compile(r"^.+_part\d+\.[^.]+$")


# Processing mode type alias  (parallel mode removed)
ProcessingMode = Literal["sequential", "streaming"]

# ── files_meta argument shape ────────────────────────────────────────────────
#
# Every public upload method accepts per-file metadata in one of two shapes:
#
#   list  — legacy, positional. files_meta[i] is matched to the i-th file
#           purely by index. Works fine in *direct* mode (files_name/files_data
#           are supplied by the caller in a known, fixed order) but is fragile
#           in *path* mode, where the SDK controls chunk/batch ordering
#           (interleaving across files, multi-chunk files, etc.) and the
#           "i-th entry" isn't necessarily the file you think it is.
#
#   dict  — keyed by *original filename* (e.g. "report.pdf"), resolved against
#           each chunk's actual source file regardless of chunking/interleave
#           order, then merged on top of the auto-generated
#           {"filename": ..., "extension": ...} stub. This is the recommended
#           way to attach custom metadata in path mode:
#
#               client.add_documents(
#                   user_id="u1",
#                   vector_lake_description="my_lake",
#                   files_meta={
#                       "report.pdf": {"department": "finance", "year": 2026},
#                       "notes.txt":  {"author": "alice"},
#                   },
#               )
#
#           Files not present as a key simply get the default
#           {"filename", "extension", "timestamp"} stub with no extra fields.
FilesMetaArg = Optional[Union[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]]


# ── Progress bar ───────────────────────────────────────────────────────────────

try:
    from tqdm import tqdm as _tqdm

    def _progress_bar(iterable=None, *, total: int, desc: str, initial: int = 0, unit: str = "it"):
        return _tqdm(
            iterable, total=total, desc=desc, unit=unit,
            initial=initial, dynamic_ncols=True, file=sys.stdout,
        )

except ImportError:
    class _FallbackBar:
        def __init__(self, iterable=None, *, total, desc, initial=0, unit="it"):
            self._it = iterable; self._total = total; self._desc = desc; self._n = initial

        def __iter__(self):
            for item in self._it:
                self._n += 1
                yield item

        def set_postfix_str(self, s, **_):
            pct = int(self._n / self._total * 100) if self._total else 0
            print(f"  [{self._desc}] {self._n}/{self._total} ({pct}%) — {s}", flush=True)

        def update(self, n=1): self._n += n

        # `total` exposed as a plain attribute (mirrors tqdm) so callers can
        # grow the estimate mid-run without caring which bar implementation
        # is in use.
        @property
        def total(self): return self._total

        @total.setter
        def total(self, value): self._total = value

        def refresh(self, **_): pass  # no-op — set_postfix_str prints on every call anyway

        def __enter__(self): return self
        def __exit__(self, *_): pass

    def _progress_bar(iterable=None, *, total, desc, initial=0, unit="it"):
        return _FallbackBar(iterable, total=total, desc=desc, initial=initial, unit=unit)


# ── Utilities ──────────────────────────────────────────────────────────────────

def _md5(filepath: str) -> str:
    """Compute the MD5 hex digest of a file in streaming fashion."""
    h = hashlib.md5()
    with open(filepath, "rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()




def _source_ext(chunk_name: str, base_path: str) -> str:
    """
    Recover the original source file extension from a chunk filename.

    Parses the chunk stem via ``VersionedChunkName``, then looks for the source
    file in *base_path* to obtain its real extension.  Falls back to ``"txt"``
    if the source file is not found (e.g. direct-upload mode).
    """
    parsed = VersionedChunkName.parse(chunk_name)
    if parsed:
        candidates = list(Path(base_path).glob(f"{parsed.stem}.*"))
        candidates = [c for c in candidates if not VersionedChunkName.is_versioned(c.name)]
        if candidates:
            return candidates[0].suffix.lstrip(".").lower()
    return Path(chunk_name).suffix.lstrip(".").lower() or "txt"


def _resolve_source_filename(chunk_name: str, base_path: str) -> str:
    """
    Recover the original source filename (with its real extension) for a
    chunk file, e.g. ``"report_part2.txt"`` → ``"report.pdf"``.

    Falls back to the chunk name itself when no source file can be located
    on disk (e.g. direct-upload mode, where chunks aren't written at all).

    Used to key user-supplied metadata dicts by filename regardless of how
    a file happens to be split across chunks or reordered across batches.
    """
    parsed = VersionedChunkName.parse(chunk_name)
    if parsed:
        candidates = list(Path(base_path).glob(f"{parsed.stem}.*"))
        candidates = [c for c in candidates if not VersionedChunkName.is_versioned(c.name)]
        if candidates:
            return candidates[0].name
        return parsed.stem
    return chunk_name


def _lookup_meta(
    meta_by_name: Dict[str, Dict[str, Any]], *keys: str
) -> Optional[Dict[str, Any]]:
    """Return the first metadata dict found in *meta_by_name* for any of *keys*."""
    for k in keys:
        if k in meta_by_name:
            return meta_by_name[k]
    return None


def _utcnow_iso() -> str:
    """
    Return the current UTC time as an ISO-8601 string, e.g.
    ``"2026-08-05T14:22:07+00:00"``.

    Used to stamp every file's auto-generated metadata stub with a
    ``"timestamp"`` field by default (see ``_read_batch_contents`` /
    ``_direct_upload``) — one call per batch/upload, so every file
    processed together shares the same value.
    """
    return _dt.now(_timezone.utc).isoformat(timespec="seconds")


_TRAILING_PART_RE = re.compile(r"_part\d+$", re.IGNORECASE)


def _document_name(name: str, allowed_extensions) -> str:
    """The name delete_docs finds a document by: the base name without a known file extension (faq.pdf -> faq).
    A document is stored under its name without extension (faq.pdf and faq.csv are one document), and only
    extensions the SDK uploads are stripped, so a dotted stem such as notes.v2 stays whole."""
    base = os.path.basename(str(name))
    stem, ext = os.path.splitext(base)
    known = {e.lower().lstrip(".") for e in (allowed_extensions or [])} | set(_DEFAULT_EXTENSIONS.split(","))
    return stem if ext and ext.lower().lstrip(".") in known else base


def _part_suffix_error(names: List[str]) -> Optional[Dict[str, Any]]:
    """
    Return a ``ValidationError`` response if any filename's stem already ends
    in ``_part<N>`` (e.g. ``report_part1.pdf``), else ``None``.

    The SDK reserves that suffix for its own chunk names
    (``{stem}_part{n}.txt``) and the server keys documents on it, so a source
    file that already carries it would be indistinguishable from a chunk of a
    different document.  Uploads are rejected up front — before any
    renaming, extraction or HTTP call — and the caller must rename the file.
    """
    bad = sorted({
        os.path.basename(n) for n in names
        if _TRAILING_PART_RE.search(Path(os.path.basename(n)).stem)
    })
    if not bad:
        return None
    shown = ", ".join(bad[:10]) + (f" … (+{len(bad) - 10} more)" if len(bad) > 10 else "")
    return ValidationError(
        f"{len(bad)} filename(s) end in '_part<N>', which the SDK reserves for "
        f"its own chunk naming (e.g. 'report_part1.pdf' would be stored as "
        f"'report_part1_part1.txt'). Please rename and retry: {shown}"
    ).to_response()


def _name_clash_error(names: List[str]) -> Optional[Dict[str, Any]]:
    """
    Return a ``ValidationError`` response when two names would be stored as the same document
    (same name without its extension, e.g. ``report.txt`` and ``report.csv``, or the same id
    twice), else ``None``. Their parts would share the names ``report_part<N>`` and one file's
    content would silently replace the other's.
    """
    from .names import name_problem
    bad = [(os.path.basename(str(n)), name_problem(clean_filename(os.path.basename(str(n))))) for n in names]
    bad = [(n, why) for n, why in bad if why]
    if bad:                                  # the node would refuse it, and FROM could never name it
        return ValidationError(
            f"{len(bad)} file name(s) cannot be stored: {bad[0][1]}: "
            + ", ".join(n for n, _ in bad[:10]) + (" …" if len(bad) > 10 else "")
            + ". Rename the file(s) and retry."
        ).to_response()
    from .names import duplicate_names
    clashes = duplicate_names(names)         # the node's rule: same stored name, case, spaces and accents ignored
    if not clashes:
        return None
    shown = "; ".join(f"{k}: {', '.join(v)}" for k, v in sorted(clashes.items())[:10])
    more = f" … (+{len(clashes) - 10} more)" if len(clashes) > 10 else ""
    return ValidationError(
        f"{len(clashes)} name(s) would be stored as the same document, so one would replace the "
        f"other: {shown}{more}. Each document needs its own name without the extension (case, spaces "
        f"and accents do not tell names apart); rename one of each and retry."
    ).to_response()


def _chunk_files_for_stem(chunks_dir: Path, stem: str) -> List[Path]:
    """
    Return the chunk files in *chunks_dir* belonging to exactly *stem*.

    A plain ``{stem}_part*.txt`` glob also matches a *different* source that
    merely starts with the same text (``a`` would match ``a_partner_part1.txt``),
    so refresh would delete another document's chunks.  This matches
    ``{stem}_part<digits>.txt`` only.
    """
    pat = re.compile(rf"^{re.escape(stem)}_part\d+\.txt$")
    return [p for p in Path(chunks_dir).iterdir() if p.is_file() and pat.match(p.name)]


# ── Non-idempotent insert: outcome probing ─────────────────────────────────────
#
# ``insert_docs`` appends new parts after the latest existing one, so re-sending
# a request that may already have been applied duplicates content.  The SDK
# therefore never auto-retries an insert whose outcome is unknown (see
# ``_make_request(retry_ambiguous=False)``).  Instead it takes a cheap
# before/after snapshot of the affected documents to *classify* what happened,
# reports it, and halts.  The probe never authorises a re-send: with another
# writer active, or the original request still running server-side, no
# client-side check can prove "nothing was applied".
_VOLATILE_KEYS = {"timestamp", "session_id", "elapsed", "elapsed_ms", "latency",
                  "latency_ms", "request_id", "processing_time"}
_PRESNAP_MAX_STEMS = 25      # skip the baseline for very wide batches
_PROBE_WAIT_S = 60.0         # how long to watch for a late-landing insert
_PROBE_INTERVAL_S = 10.0


# skip reasons from the server that mean "refused", not "already done"
_CONFLICT_SKIPS = ("name_exists_different_content",)
# the same file is already stored, chunked with another chunk size: not a failure, the stored copy is kept
_KEPT_REASON = "same_content_different_chunking"
_KEPT_TEXT = "already stored from the same file with another chunk size; kept as stored (use update to re-chunk it)"

_CONFLICT_HELP = {
    "name_exists_different_content": "a document with this name is already stored with different "
                                     "content; use update to replace it",
    "same_content_different_chunking": "already stored from the same file, with a different chunk size; "
                                       "use update to re-chunk it",
    "content_changed_during_upload": "the content changed while this document was being uploaded and "
                                     "the old version is already going live; run the upload again",
}


def _busy_text(base: str, info: Optional[Dict[str, Any]]) -> str:
    """Why a document was refused as busy, and what the user can do."""
    if not info:
        return "busy: another upload holds the document"
    idle = int(info.get("idle_s") or 0)
    rel_in, auto_in = int(info.get("releasable_in_s") or 0), int(info.get("released_in_s") or 0)
    how = (f"index.release(['{base}']) discards it now" if rel_in <= 0
           else f"index.release(['{base}']) can discard it in {rel_in} s if it stays idle")
    return (f"busy: upload {info.get('upload_id', '?')} ({info.get('mode', 'upload')}) holds it, idle {idle} s; "
            f"{how}, or the server releases it in {auto_in / 3600:.1f} h")


def _conflict_text(reason) -> str:
    r = str(reason or "")
    return f"conflict: {_CONFLICT_HELP.get(r, r)}".strip()


def _with_rid(reason: Any, src: Optional[Dict[str, Any]]) -> str:
    """'reason (request <id>)' when the response carried a request id (see _make_request)."""
    rid = (src or {}).get("request_id") if isinstance(src, dict) else None
    return f"{reason} (request {rid})" if rid else str(reason)


def _strip_volatile(obj: Any) -> Any:
    """Drop per-call noise (timestamps, request ids …) so snapshots compare equal."""
    if isinstance(obj, dict):
        return {k: _strip_volatile(v) for k, v in obj.items() if k not in _VOLATILE_KEYS}
    if isinstance(obj, list):
        return [_strip_volatile(v) for v in obj]
    return obj







# ── Console reporting ──────────────────────────────────────────────────────────

def _print_run_summary(
    operation: str,
    batch_outputs: List[Dict],
    start_batch: int,
    end_batch: int,
    ok_count: int,
    fail_count: int,
    parallel_batches: int = 1,
) -> None:
    """Log a human-readable summary after a batch run completes."""
    total        = len(batch_outputs)
    skip_count   = sum(1 for b in batch_outputs if b.get("server_skip"))
    upload_count = ok_count - skip_count
    latencies    = [b["processing_time"] for b in batch_outputs if b.get("success") or b.get("server_skip")]
    avg_lat      = round(sum(latencies) / len(latencies), 2) if latencies else 0
    max_lat      = round(max(latencies), 2) if latencies else 0
    failures     = [b for b in batch_outputs if not b.get("success") and not b.get("server_skip")]

    status_line = "All batches succeeded" if fail_count == 0 else f"{fail_count} batch(es) failed"
    logger.info(
        "%s COMPLETE — %s | range #%d→#%d | uploaded %d/%d | skipped %d | avg %.2fs max %.2fs",
        operation.upper(), status_line, start_batch, end_batch,
        upload_count, total, skip_count, avg_lat, max_lat,
    )
    for b in failures:
        msg = ""
        if b.get("response"):
            msg = b["response"].get("message") or b["response"].get("error") or ""
        elif b.get("error"):
            msg = (b["error"] or {}).get("message") or (b["error"] or {}).get("error") or ""
        files_str = ", ".join(b.get("files", []))[:60]
        logger.warning("  failed batch #%d  files=%s  error=%s", b["batch_number"], files_str, str(msg)[:80])


# ── thread/process-safe checkpoint writes ────────────────────────────────────
# Several clients (threads) may write the same (operation, lake) checkpoint at
# once. A shared "<name>.json.tmp" made them race: on Windows os.replace()
# fails with WinError 32 / PermissionError while another writer holds the file.
_CHECKPOINT_LOCKS: Dict[str, threading.Lock] = {}
_CHECKPOINT_LOCKS_GUARD = threading.Lock()


def _checkpoint_lock(path: Path) -> threading.Lock:
    """One in-process lock per checkpoint file."""
    key = os.path.abspath(str(path))
    with _CHECKPOINT_LOCKS_GUARD:
        lk = _CHECKPOINT_LOCKS.get(key)
        if lk is None:
            lk = _CHECKPOINT_LOCKS[key] = threading.Lock()
        return lk


def _atomic_write_text(path: Path, text: str, retries: int = 8) -> None:
    """
    Atomically write *text* to *path*.

    * unique temp name (pid + thread id + random) -> writers never share a tmp file
    * temp file is flushed + fsynced before the swap -> no half-written checkpoint
    * os.replace() retried with short backoff -> tolerates transient Windows
      sharing violations (antivirus / indexer / another process reading the file)
    """
    path = Path(path)
    tmp = path.with_name(
        f"{path.name}.{os.getpid()}.{threading.get_ident()}.{_uuid_mod.uuid4().hex[:6]}.tmp"
    )
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        for attempt in range(retries):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                if attempt == retries - 1:
                    raise
                time.sleep(0.02 * (2 ** attempt))      # 20ms … 2.5s
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


def _checkpoint_path(chunks_dir: str, operation: str, vector_lake_description: str) -> Path:
    safe_lake = re.sub(r"[^A-Za-z0-9_-]", "_", vector_lake_description)
    return Path(chunks_dir) / f"checkpoint_{operation}_{safe_lake}.json"


def _load_checkpoint(chunks_dir: str, operation: str, vector_lake_description: str) -> Dict[str, Any]:
    """
    Load the incremental checkpoint for *operation* on *vector_lake_description*,
    if one exists. Returns ``{}`` if there's no checkpoint or it's unreadable
    (corrupt/partial write) — resume degrades to "start from scratch" rather
    than crashing on a bad checkpoint file.
    """
    p = _checkpoint_path(chunks_dir, operation, vector_lake_description)
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text())
    except (json.JSONDecodeError, OSError):
        logger.warning("Checkpoint at %s is unreadable — ignoring, starting fresh.", p)
        return {}


def _write_checkpoint(
    chunks_dir: str,
    operation: str,
    vector_lake_description: str,
    completed_source_files: set,
    ok_count: int,
    fail_count: int,
    total_files: int,
) -> None:
    """
    Persist checkpoint progress to disk. Called after **every** batch/
    minibatch (not just at the end of a run) so an interrupted process —
    Ctrl+C, crash, killed terminal — leaves behind an accurate record of
    which source files were already fully uploaded. This is what
    ``resume=True`` reads on the next call to skip already-done work.

    Unlike ``_save_run_report`` (one JSON per run, written only after the
    run completes, mainly for post-hoc diagnostics), this file has a fixed,
    predictable name per (operation, lake) pair and is overwritten in place
    so it always reflects the latest known-good state.
    """
    p = _checkpoint_path(chunks_dir, operation, vector_lake_description)
    Path(chunks_dir).mkdir(parents=True, exist_ok=True)
    payload = {
        "operation":               operation,
        "vector_lake_description": vector_lake_description,
        "updated":                 _dt.now().isoformat(timespec="seconds"),
        "completed_source_files":  sorted(completed_source_files),
        "ok_count":                ok_count,
        "fail_count":              fail_count,
        "total_files":             total_files,
    }
    # Write to a temp file then replace — avoids a half-written checkpoint
    # if the process is killed mid-write.
    with _checkpoint_lock(p):
        _atomic_write_text(p, json.dumps(payload, indent=2, default=str))


def _apply_resume_filter(
    files: List[str],
    chunks_dir: str,
    operation: str,
    vector_lake_description: str,
    resume: bool,
) -> tuple:
    """
    If *resume* is True, drop any file from *files* whose stem is already
    recorded as completed in the checkpoint for (operation, lake).

    Returns (filtered_files, already_completed_set) — the latter is seeded
    into the running "completed" set so newly-completed files get appended
    to it rather than overwriting history on the next checkpoint write.
    """
    if not resume:
        return files, set()

    checkpoint = _load_checkpoint(chunks_dir, operation, vector_lake_description)
    done = set(checkpoint.get("completed_source_files", []))
    if not done:
        return files, set()

    remaining = [f for f in files if Path(f).stem not in done]
    skipped = len(files) - len(remaining)
    if skipped:
        logger.info(
            "resume=True: skipping %d already-completed file(s) from checkpoint "
            "(%d remaining).", skipped, len(remaining),
        )
    return remaining, done

def _drop_folders(base_path: str, files: List[str]) -> List[str]:
    """An explicit files= list may come from os.listdir and hold folders, such as the SDK's own ``chunks`` folder:
    leave them out (with one log line) instead of failing the whole group."""
    keep, dropped = [], []
    for f in files:
        (dropped if os.path.isdir(os.path.join(base_path, f)) else keep).append(f)
    if dropped:
        logger.info("Skipping %d folder(s) in files=: %s", len(dropped), ", ".join(map(str, dropped[:10])))
    return keep


def _drop_unsupported(files: List[str], processor) -> List[str]:
    """Leave out files whose extension is not allowed (e.g. .exe) before the upload run records them, so they are
    reported as skipped in the log instead of showing up as an unfinished document and making the run fail."""
    keep, dropped = [], []
    for f in files:
        (keep if processor is None or processor.is_supported(f) else dropped).append(f)
    if dropped:
        logger.warning("Unsupported extension, skipping %d file(s): %s", len(dropped), ", ".join(map(str, dropped[:10])))
    return keep


def _not_finished_message(incomplete, failed) -> str:
    parts = []
    if failed:
        parts.append(f"{len(failed)} document(s) failed: " + ", ".join(sorted(failed)[:10]))
    if incomplete:
        parts.append(f"{len(incomplete)} document(s) not finished (staged parts kept for resume=True): "
                     + ", ".join(sorted(incomplete)[:10]))
    return "; ".join(parts) + ". See failure_reasons."


def _forget_completed(chunks_dir: str, vector_lake_description: str, names: List[str]) -> List[str]:
    """Remove deleted documents from every resume checkpoint of this lake, so a later add(resume=True) uploads them
    again instead of answering "already completed". Returns the checkpoint files changed."""
    stems = {Path(os.path.basename(n)).stem for n in names} | {os.path.basename(n) for n in names}
    changed = []
    safe_lake = re.sub(r"[^A-Za-z0-9_-]", "_", vector_lake_description)
    for p in Path(chunks_dir).glob(f"checkpoint_*_{safe_lake}.json"):
        try:
            with _checkpoint_lock(p):
                data = json.loads(p.read_text())
                if data.get("vector_lake_description") != vector_lake_description:
                    continue                      # another lake whose name ends the same way
                done = data.get("completed_source_files") or []
                left = [s for s in done if s not in stems]
                if len(left) != len(done):
                    data["completed_source_files"] = left
                    _atomic_write_text(p, json.dumps(data, indent=2, default=str))
                    changed.append(p.name)
        except (OSError, json.JSONDecodeError):
            logger.warning("Could not update checkpoint %s after delete", p)
    return changed


def _save_run_report(
    chunks_dir: str,
    operation: str,
    batch_outputs: List[Dict],
    start_batch: int,
    end_batch: int,
    ok_count: int,
    fail_count: int,
    parallel_batches: int = 1,
) -> str:
    """
    Persist a JSON run report to *chunks_dir* and return the run ID.

    The report captures timing, per-batch outcomes, and error messages so
    failed runs can be diagnosed and retried without re-uploading everything.
    """
    run_id    = _uuid_mod.uuid4().hex[:6]
    timestamp = _dt.now().isoformat(timespec="seconds")
    report    = {
        "run_id":           run_id,
        "timestamp":        timestamp,
        "operation":        operation,
        "parallel_batches": parallel_batches,
        "start_batch":      start_batch,
        "end_batch":        end_batch,
        "successful":       ok_count,
        "failed":           fail_count,
        "server_skipped":   sum(1 for b in batch_outputs if b.get("server_skip")),
        "batches": [
            {
                "batch_number":    b["batch_number"],
                "success":         b["success"],
                "server_skip":     b.get("server_skip", False),
                "files":           b.get("files", []),
                "processing_time": b.get("processing_time"),
                "elapsed_ms":      b.get("elapsed_ms"),
                "error": (
                    (b.get("response") or {}).get("message")
                    or (b.get("error") or {}).get("message")
                ) if not b.get("success") and not b.get("server_skip") else None,
            }
            for b in sorted(batch_outputs, key=lambda x: x["batch_number"])
        ],
    }
    Path(chunks_dir).mkdir(parents=True, exist_ok=True)
    report_path = Path(chunks_dir) / f"run_{run_id}.json"
    report_path.write_text(json.dumps(report, indent=2, default=str))
    logger.info("Run report → %s", report_path)
    return run_id


# ── Main client ────────────────────────────────────────────────────────────────

# ═════════════════════════════════════════════════════════════════════════════
# Staged-upload support (add_docs / insert_docs)
#
# One upload_id per RUN, persisted next to the checkpoint. The server stages every part
# and makes a document visible only when all `manifest[stem]["total_parts"]` parts have
# arrived, so retrying ANY batch (or any single part) is safe and idempotent.
# A document counts as completed only when the server reports it promoted (or already
# present) - never merely because one of its batches was accepted.
# ═════════════════════════════════════════════════════════════════════════════

def _stem_of_chunk(name: str) -> str:
    """'report_part3.txt' -> 'report' (same rule as the server's base key)."""
    return re.sub(r"_part\d+$", "", Path(name).stem)


def _short_stem(stem: str, width: int = 28) -> str:
    """Shorten a long file name for the progress bar: keep the start and the end."""
    return stem if len(stem) <= width else f"{stem[:width - 9]}…{stem[-8:]}"


def _estimate_parts(base_path: str, chunks_dir: str, fname: str, max_bytes: int) -> int:
    """
    Parts a source file will be cut into, for the progress bar before the file is chunked.
    Exact when the chunk note from an earlier run still matches the file; otherwise its size
    divided by the part size (a guess for formats whose text is smaller than the file).
    """
    src = Path(base_path) / fname
    try:
        size = src.stat().st_size
    except OSError:
        return 1
    note = read_chunk_note(chunks_dir, src.stem) or {}
    if note.get("src_size") == size and note.get("max_bytes") == max_bytes and note.get("parts"):
        return int(note["parts"])
    return max(1, -(-size // max_bytes)) if max_bytes else 1


def _doc_plan(chunks_dir: str, stem: str, max_bytes: int = 0) -> Dict[str, Any]:
    """
    Manifest entry for one document, read from its chunk files on disk:
    {"total_parts", "hash", "source_hash", "error"}.  `error` is set when the document can
    never complete (no chunks, gap in part numbers, or a chunk the packer skips as too large).
    The hash covers part numbers + bytes, so identical chunks => identical hash; source_hash is
    the MD5 of the source file the chunks were made from (from its chunk note; None if unknown),
    which lets the server tell "same file, other chunk size" from "different file".
    """
    pat = re.compile(rf"^{re.escape(stem)}_part(\d+)\.txt$")
    found = sorted(
        (int(m.group(1)), p) for p in Path(chunks_dir).iterdir()
        if p.is_file() and (m := pat.match(p.name))
    )
    h, oversized = hashlib.md5(), []
    for n, p in found:
        if max_bytes and p.stat().st_size > max_bytes:
            oversized.append(p.name)
        h.update(str(n).encode())
        with open(p, "rb") as f:
            for block in iter(lambda: f.read(65536), b""):
                h.update(block)
    err = None
    if not found:
        err = "no_chunk_files"
    elif [n for n, _ in found] != list(range(1, len(found) + 1)):
        err = "non_contiguous_part_numbers"
    elif oversized:
        err = f"chunk_exceeds_max_batch_size: {oversized[:3]}"
    note = read_chunk_note(chunks_dir, stem) or {}
    return {"total_parts": len(found), "hash": h.hexdigest(), "source_hash": note.get("src_md5"),
            "error": err}


def _docs_of(result: Dict[str, Any]) -> Dict[str, Any]:
    """The server's `docs` object. The API wraps the body as {"reply": {"docs": ...}} (also accepts top-level / data / response)."""
    if not isinstance(result, dict):
        return {}
    for holder in (result, result.get("reply"), result.get("data"), result.get("response")):
        if isinstance(holder, dict) and isinstance(holder.get("docs"), dict):
            return holder["docs"]
    return {}


class _UploadMixin:
    _UPLOAD_OPS = ("add_docs", "insert_docs", "refresh_docs")
    PART_RETRIES = 3        # resend rounds for parts the server reported as retryable failures
    BUSY_RETRIES = 6        # waits when another upload holds the document (HTTP 409)
    BUSY_IDLE_NO_WAIT_S = 60  # no waiting when that upload has sent nothing for this long (abandoned)

    # ── run state ──────────────────────────────────────────────────────────────
    @staticmethod
    def _upload_state_path(chunks_dir: str, operation: str, lake: str) -> Path:
        safe = re.sub(r"[^A-Za-z0-9_-]", "_", lake)
        return Path(chunks_dir) / f"upload_run_{operation}_{safe}.json"

    def _begin_upload_run(self, chunks_dir, operation, lake, user_id, stems, resume) -> Dict[str, Any]:
        """
        resume=True  : reuse the persisted upload_id, so already-staged parts are overwritten in place.
        resume=False : drop whatever a previous crashed run left staged (abort_upload, owner-checked),
                       then start a fresh upload_id.
        A discard that fails (server unreachable) is not forgotten: the upload stays in the run
        file under "pending_aborts" and is retried at the start of every run until the server
        confirms it.
        """
        path = self._upload_state_path(chunks_dir, operation, lake)
        old: Dict[str, Any] = {}
        try:
            old = json.loads(path.read_text()) if path.exists() else {}
        except Exception:
            old = {}
        pending = [p for p in (old.get("pending_aborts") or []) if p.get("upload_id") and p.get("stems")]
        if resume and old.get("upload_id"):
            upload_id = old["upload_id"]
            logger.info("resume: reusing upload_id %s", upload_id)
        else:
            upload_id = _uuid_mod.uuid4().hex
            if old.get("upload_id") and old.get("stems"):
                pending.append({"upload_id": old["upload_id"], "stems": old["stems"]})
        still = []
        for p in pending:
            if p["upload_id"] == upload_id:
                continue
            failed_groups = []
            for k in range(0, len(p["stems"]), 25):           # stay under the server's files-per-request limit
                group = p["stems"][k:k + 25]
                if self.abort_uploads(user_id, lake, group, p["upload_id"], operation=operation).get("error"):
                    failed_groups += group
            if failed_groups:
                still.append({"upload_id": p["upload_id"], "stems": failed_groups})
        if still:
            logger.warning(
                "%d document(s) of an earlier, unfinished run could not be discarded yet (server "
                "unreachable?); retried at the start of the next run. Until then they may be reported "
                "busy: %s", sum(len(p["stems"]) for p in still),
                ", ".join(s_ for p in still for s_ in p["stems"][:10]))
        Path(chunks_dir).mkdir(parents=True, exist_ok=True)
        _atomic_write_text(path, json.dumps({"upload_id": upload_id, "stems": sorted(stems),
                                             "pending_aborts": still}))
        return {"upload_id": upload_id, "plans": {}, "lock": threading.Lock(), "path": path,
                "pending_aborts": still,
                "resume": bool(resume and old.get("upload_id")), "user_id": user_id, "lake": lake,
                "operation": operation, "held": {}, "aborted": set(), "prefinished": set(),
                "recovered": {}, "reasons": {}, "retry_queue": [], "refused": set(), "kept": set()}

    def _end_upload_run(self, state, stems, completed: set, failed: set) -> List[str]:
        """Returns documents neither completed nor failed (still staged server-side)."""
        incomplete = sorted(set(stems) - set(completed) - set(failed))
        if not incomplete and not failed:
            try:
                if state.get("pending_aborts"):            # keep only what still has to be discarded
                    _atomic_write_text(state["path"], json.dumps({"pending_aborts": state["pending_aborts"]}))
                else:
                    state["path"].unlink()
            except OSError:
                pass
        return incomplete

    def _track_outcome(self, state, result: Dict[str, Any]) -> None:
        """Record one batch's recovered parts, failure reasons and leftover parts on the run state."""
        o = result.get("_outcome") or {}
        with state["lock"]:
            state["recovered"].update(o.get("recovered") or {})
            rp = o.pop("retry_payload", None)
            if rp:
                state["retry_queue"].append(rp)
            for f in o.get("failed", []):
                name = str(f.get("safe_name") or f.get("file") or "")
                state["reasons"][_stem_of_chunk(name)] = f"{Path(name).stem}: {_with_rid(f.get('reason') or 'rejected', f)}"
            for c in o.get("conflicts", []):
                if c.get("base"):
                    state["reasons"][c["base"]] = _with_rid(_conflict_text(c.get("reason")), c)
                    state["refused"].add(c["base"])          # its remaining parts are not sent
            for b in o.get("kept") or []:
                state["kept"].add(b)
                state["refused"].add(b)                      # stored copy kept: its remaining parts are not sent
            for n, why in (o.get("reasons") or {}).items():
                state["reasons"][_stem_of_chunk(n)] = f"{Path(n).stem}: {why}"

    def _note_extract_failures(self, state, stems, failed: set) -> None:
        """Files of this run that could not be read or split were never sent: report them as failed with their
        reason, not as incomplete (nothing of them is staged, so resume=True cannot finish them)."""
        for s, why in (getattr(self._batch_manager, "extract_failures", None) or {}).items():
            if s in stems:
                failed.add(s)
                state["reasons"][s] = why
                state.setdefault("not_sent", set()).add(s)

    def _report_extract_failures(self, run_result: Dict[str, Any], stems) -> None:
        """The same for a run without staged uploads."""
        xf = {s: why for s, why in (getattr(self._batch_manager, "extract_failures", None) or {}).items()
              if s in stems}
        if not xf:
            return
        run_result["failed_documents"] = sorted(set(run_result.get("failed_documents") or []) | set(xf))
        run_result.setdefault("failure_reasons", {}).update(xf)
        run_result["success"] = False
        run_result["message"] = _not_finished_message([], xf)

    def _finish_upload_run(self, state, endpoint, operation, stems, completed: set, failed: set):
        """
        End of an add / insert / refresh run:
          1. one more try for every part that was still unsent (retries exhausted or a
             server error), sent in its original request without the parts that succeeded;
          2. documents that still have a failure are discarded on the server (abort_upload)
             when config.on_incomplete == "discard", or left staged for resume when "keep";
          3. one summary log: completed, recovered after a retry, failed (with reason),
             incomplete.
        Updates `completed` / `failed` in place. Returns (incomplete, newly_completed, discarded).
        """
        newly_completed: set = set()
        queue, state["retry_queue"] = state["retry_queue"], []
        if queue:
            parts = [n for p in queue for n in p["files_name"]]
            logger.info("%s: end-of-run retry of %d part(s) of %d document(s)",
                        operation, len(parts), len({_stem_of_chunk(n) for n in parts}))
            for p in queue:
                res = self._send_batch(endpoint, p, operation, 0)
                o = res.get("_outcome") or {}
                still = set(o.get("unsent", [])) | {str(f.get("safe_name") or f.get("file") or "")
                                                     for f in o.get("failed", [])}
                for n in p["files_name"]:
                    if n not in still:
                        state["recovered"][n] = "end-of-run retry"
                self._track_outcome(state, res)
                state["retry_queue"].clear()          # no third attempt
                done = self._outcome_done_stems(res)
                newly_completed |= done - completed
                completed |= done
                failed.difference_update(done)
                for s in done:
                    state["reasons"].pop(s, None)

        failed_open = sorted(set(failed) - set(completed))
        not_sent = state.get("not_sent") or set()
        to_discard = [s for s in failed_open if s not in not_sent]     # nothing staged for a file never sent
        discarded: List[str] = []
        if to_discard and self.config.on_incomplete == "discard":
            for k in range(0, len(to_discard), 25):          # stay under the server's files-per-request limit
                group = to_discard[k:k + 25]
                res = self.abort_uploads(state["user_id"], state["lake"], group, state["upload_id"],
                                         operation=operation)
                if not res.get("error"):
                    discarded += group

        incomplete = self._end_upload_run(state, stems, completed, failed)

        stems = set(stems)
        recovered = {n: r for n, r in state["recovered"].items() if _stem_of_chunk(n) in stems}
        kept = sorted(set(state.get("kept") or ()) & stems)
        logger.info("%s SUMMARY: %d document(s) completed, %d kept as stored, %d failed, %d incomplete, "
                    "%d part(s) recovered by a retry",
                    operation.upper(), len((stems & set(completed)) - set(kept)), len(kept), len(failed_open),
                    len(incomplete), len(recovered))
        for n, r in sorted(recovered.items()):
            how = r if isinstance(r, str) else f"after {r} resend(s)"
            logger.info("  recovered  %s  (%s)", n, how)
        for s in failed_open:
            what = ("nothing sent" if s in not_sent else
                    "staged parts discarded" if s in discarded else "staged parts kept for resume=True")
            logger.warning("  failed     %s  %s  [%s]", s, state["reasons"].get(s, ""), what)
        for s in kept:
            logger.warning("  kept       %s  %s", s, _KEPT_TEXT)
        for s in incomplete:
            logger.warning("  incomplete %s  (not finished in this run; staged parts kept for resume=True)", s)
        pend = state.get("pending_aborts") or []
        if pend:
            logger.warning("  pending    %d document(s) of an earlier run still to discard (retried next run): %s",
                           sum(len(p["stems"]) for p in pend), ", ".join(s_ for p in pend for s_ in p["stems"][:10]))
        state["summary"] = {
            "pending_discards": [s_ for p in pend for s_ in p["stems"]],
            "recovered_parts": {n: (r if isinstance(r, str) else f"after {r} resend(s)")
                                for n, r in recovered.items()},
            "failure_reasons": {s: state["reasons"].get(s, "") for s in failed_open},
            "kept_existing": {s: _KEPT_TEXT for s in kept},
            # sent nothing: already stored with the same content (add), or unchanged (update)
            "already_stored": sorted((set(state["prefinished"]) & stems) - set(kept) - set(failed_open)),
            "discarded_documents": discarded,
        }
        return incomplete, newly_completed, discarded

    # ── resume: ask the server what it already holds ───────────────────────────
    def _upload_status(self, state, manifest: Dict[str, Any]) -> Dict[str, Any]:
        """{stem: {"state", "have", "hash_match", ...}}; {} on any failure (then everything is sent)."""
        op = state["operation"]
        ep = self.config.endpoints.get("upload_status") or \
            self.config.endpoints[op].rsplit("/", 1)[0] + "/upload_status"
        res = self._make_request(ep, {
            "user_id": state["user_id"], "vector_lake_description": state["lake"],
            "files_name": sorted(manifest), "upload_id": state["upload_id"],
            "manifest": manifest, "operation": op,
        }, "upload_status", 0)
        if res.get("error"):
            logger.warning("upload_status failed, resending everything for these documents: %s", res.get("message"))
            return {}
        return (_docs_of(res).get("status") or {})

    @staticmethod
    def _expand_ranges(ranges) -> set:
        return {n for lo, hi in (ranges or []) for n in range(lo, hi + 1)}

    # ── per-batch preparation ──────────────────────────────────────────────────
    def _prepare_upload(self, state, batch: List[str], chunks_dir: str):
        """
        -> (names_to_send, manifest, dropped{stem: reason}).
        Parts of a document that can never complete are not sent at all.
        """
        max_bytes = getattr(self._batch_manager, "max_bytes", 0)
        kept, manifest, dropped = [], {}, {}
        op = state["operation"]
        plans = {}
        for name in batch:
            stem = _stem_of_chunk(name)
            with state["lock"]:
                plan = state["plans"].get(stem)
                if plan is None:
                    plan = state["plans"][stem] = _doc_plan(chunks_dir, stem, max_bytes)
            plans[stem] = plan

        # resume: one read-only status call for the documents of this batch not yet asked about
        if state["resume"]:
            fresh = {s: {"total_parts": p["total_parts"], "hash": p["hash"]}
                     for s, p in plans.items() if not p["error"] and s not in state["held"]}
            if fresh:
                got = self._upload_status(state, fresh)
                for s in fresh:
                    state["held"][s] = got.get(s) or {}

        for name in batch:
            stem, plan = _stem_of_chunk(name), plans[_stem_of_chunk(name)]
            with state["lock"]:
                if stem in state["refused"]:      # already refused in this run (conflict): no point sending more
                    continue
            if plan["error"]:
                dropped[stem] = plan["error"]
                continue
            n = int(re.search(r"_part(\d+)", Path(name).stem).group(1))
            info = state["held"].get(stem) or {}
            st = info.get("state")
            if st == "live":
                if op == "add_docs":
                    if info.get("hash_match") is False:
                        dropped[stem] = _conflict_text("name_exists_different_content")
                    else:
                        state["prefinished"].add(stem)          # already there (same / unverified)
                    continue
                if op == "refresh_docs" and info.get("hash_match") is True:
                    state["prefinished"].add(stem)              # unchanged
                    continue
            elif st == "done":
                state["prefinished"].add(stem)
                continue
            elif st == "stale_content":
                if stem not in state["aborted"]:                # the file changed since the crash
                    self.abort_uploads(state["user_id"], state["lake"], [stem], state["upload_id"], op)
                    state["aborted"].add(stem)
                    state["held"][stem] = {}
            elif st in ("staged", "promoting"):
                have = self._expand_ranges(info.get("have"))
                if st == "promoting" or len(have) >= plan["total_parts"]:
                    if n != plan["total_parts"]:                # one part is enough to trigger completion
                        continue
                elif n in have:
                    continue                                    # server already holds this part
            kept.append(name)
            manifest[stem] = {"total_parts": plan["total_parts"], "hash": plan["hash"]}
            if plan.get("source_hash"):
                manifest[stem]["source_hash"] = plan["source_hash"]
        if dropped:
            logger.error("Not sending documents that cannot complete: %s", dropped)
        return kept, manifest, dropped

    # ── sending ────────────────────────────────────────────────────────────────
    @staticmethod
    def _is_busy(result: Dict[str, Any]) -> bool:
        msg = str(result.get("message", "")).lower()
        return result.get("status_code") == 409 or "in progress" in msg or "409" in str(result.get("error", ""))

    def _send_batch(self, endpoint, payload, operation, batch_num) -> Dict[str, Any]:
        """
        Send one batch; if the server accepted some parts and reported others as retryable
        failures, resend ONLY those parts (never the ones that already succeeded).
        Transport retries inside _make_request are safe: the server is idempotent per upload_id.
        Returns the last server response plus "_outcome":
          promoted[], skipped{stem: reason}, staged{stem: "have/total"}, conflicts[],
          failed[] (permanent), unsent[] (retries exhausted), hard_error,
          recovered{part: resend rounds} (parts that succeeded only after a resend),
          reasons{part: last error} (for unsent parts),
          retry_payload (the request for the unsent parts only, for the end-of-run retry;
          taken out of the result by _track_outcome).
        """
        names = list(payload["files_name"])
        data  = list(payload["files_data"])
        metas = payload.get("files_meta")
        idx   = list(range(len(names)))
        out = {"promoted": [], "skipped": {}, "staged": {}, "conflicts": [],
               "failed": [], "unsent": [], "hard_error": None, "kept": []}
        busy_left, rounds, result = self.BUSY_RETRIES, 0, {}
        resent: Dict[str, int] = {}          # part -> resend round it was last sent in
        reasons: Dict[str, str] = {}         # part stem -> last retryable error

        while True:
            cc = getattr(self, "cancel_check", None)         # optional: cc([document stems]) -> True stops sending
            if cc is not None and cc([_stem_of_chunk(n) for n in names]):
                raise UploadCancelled("upload cancelled by the caller")
            sub = dict(payload)
            sub["files_name"] = [names[i] for i in idx]
            sub["files_data"] = [data[i] for i in idx]
            if isinstance(metas, list) and len(metas) == len(names):
                sub["files_meta"] = [metas[i] for i in idx]
            result = self._make_request(endpoint, sub, operation, batch_num)

            if result.get("error"):
                if self._is_busy(result) and busy_left > 0:
                    busy_left -= 1
                    time.sleep(min(30.0, 5.0 * (self.BUSY_RETRIES - busy_left)))
                    continue
                out["hard_error"] = result
                out["unsent"] += [names[i] for i in idx if names[i] not in out["unsent"]]
                for i in idx:
                    reasons[Path(names[i]).stem] = _with_rid(result.get("message") or result.get("error"), result)
                break

            docs = _docs_of(result)
            out["promoted"] += [b for b in (docs.get("promoted_files") or []) if b not in out["promoted"]]
            skipped = docs.get("skipped_files") or {}
            # "busy" = another upload holds the document. It is NOT done: wait and resend, and
            # report it as unsent if it stays busy (never count it as completed).
            busy_bases = {b for b, r in skipped.items() if r == "busy"}
            busy_info = docs.get("busy_files") or {}
            for n in names:                    # reasons are keyed by part (see out["reasons"] below)
                b = _stem_of_chunk(n)
                if b in busy_bases:
                    reasons[Path(n).stem] = _with_rid(_busy_text(b, busy_info.get(b)), result)
            # a holder that has sent nothing for a while is abandoned: waiting cannot help
            idle_holders = {b for b in busy_bases if (busy_info.get(b) or {}).get("idle_s", 0) >= self.BUSY_IDLE_NO_WAIT_S}
            # a "skip" that is really a refusal (same name, different content) is a conflict,
            # never a completed document
            out["conflicts"] += [{"base": b, "reason": r, "request_id": result.get("request_id")}
                                 for b, r in skipped.items() if r in _CONFLICT_SKIPS
                                 and b not in {c_.get("base") for c_ in out["conflicts"]}]
            out["skipped"].update({b: r for b, r in skipped.items() if r != "busy" and r not in _CONFLICT_SKIPS})
            out["staged"].update(docs.get("staged_files") or {})
            hook = getattr(self, "progress_hook", None)      # optional: hook(stem, have, total) per reply
            if hook is not None:
                try:
                    for _b, _v in (docs.get("staged_files") or {}).items():
                        _h, _, _t = str(_v).partition("/")
                        hook(_b, int(_h), int(_t))
                    for _b in docs.get("promoted_files") or []:
                        hook(_b, None, None)                  # promoted = every part stored
                except Exception:
                    pass                                      # progress display must never break an upload
            for c_ in docs.get("conflicts") or []:
                if c_.get("reason") == _KEPT_REASON and c_.get("base"):
                    out["skipped"][c_["base"]] = _KEPT_REASON         # stored copy kept: done, not failed
                else:
                    out["conflicts"].append({**c_, "request_id": result.get("request_id")})
            out["kept"] = sorted({b for b, r in out["skipped"].items() if r == _KEPT_REASON})

            retry_stems = set()
            for f in docs.get("failed_files") or []:
                stem = Path(str(f.get("safe_name") or f.get("file") or "")).stem
                if f.get("retryable"):
                    retry_stems.add(stem)
                    reasons[stem] = _with_rid(f.get("reason") or "retryable failure", result)
                else:
                    out["failed"].append({**f, "request_id": result.get("request_id")})
            busy_idx = [i for i in idx if _stem_of_chunk(names[i]) in busy_bases]
            idx = [i for i in idx if Path(names[i]).stem in retry_stems]
            if busy_idx:
                if busy_left > 0 and not busy_bases <= idle_holders:
                    busy_left -= 1
                    logger.warning("Batch %d: %s held by another upload; waiting before resending (%d/%d)",
                                   batch_num, sorted(busy_bases), self.BUSY_RETRIES - busy_left, self.BUSY_RETRIES)
                    time.sleep(min(30.0, 5.0 * (self.BUSY_RETRIES - busy_left)))
                    idx = sorted(set(idx) | set(busy_idx))
                    continue
                out["busy"] = sorted(busy_bases)
                out["unsent"] += [names[i] for i in busy_idx]
            if not idx:
                break
            rounds += 1
            if rounds > self.PART_RETRIES:
                out["unsent"] += [names[i] for i in idx if names[i] not in out["unsent"]]
                break
            for i in idx:
                resent[names[i]] = rounds
            logger.warning("Batch %d: resending only %d failed part(s) (round %d/%d)",
                           batch_num, len(idx), rounds, self.PART_RETRIES)
            time.sleep(min(30.0, 2.0 ** rounds))

        bad = set(out["unsent"]) | {str(f.get("safe_name") or f.get("file") or "") for f in out["failed"]}
        out["recovered"] = {n: r for n, r in resent.items() if n not in bad}
        out["reasons"] = {n: reasons.get(Path(n).stem, "busy: another upload holds the document")
                          for n in out["unsent"]}
        if out["unsent"]:
            keep = [i for i, n in enumerate(names) if n in set(out["unsent"])]
            rp = dict(payload)
            rp["files_name"] = [names[i] for i in keep]
            rp["files_data"] = [data[i] for i in keep]
            if isinstance(metas, list) and len(metas) == len(names):
                rp["files_meta"] = [metas[i] for i in keep]
            out["retry_payload"] = rp

        final = dict(out["hard_error"] or result)
        if not final.get("error") and (out["conflicts"] or out["failed"] or out["unsent"]):
            final["error"] = "BatchIncomplete"
            final["message"] = (f"conflicts={[c.get('base') for c in out['conflicts']]} "
                                f"failed={[f.get('safe_name') for f in out['failed']]} "
                                f"unsent={out['unsent']}")
            if out.get("busy"):
                final["message"] += (f" | {out['busy']}: another upload of these documents is still "
                                     f"in progress. If it is an abandoned upload of yours, "
                                     f"index.release({out['busy']}) discards it; otherwise the server "
                                     f"releases it after STAGE_IDLE_TTL_SEC of inactivity.")
        if out["kept"] and not final.get("error") and not out["promoted"] and not out["staged"]:
            final["kept_only"] = True                     # shown as "kept", not as an upload
        final["_outcome"] = out
        return final

    @staticmethod
    def _outcome_done_stems(result: Dict[str, Any]) -> set:
        """Documents that are finished server-side: promoted, or already present."""
        o = result.get("_outcome") or {}
        return set(o.get("promoted", [])) | set(o.get("skipped", {}))

    @staticmethod
    def _refused_skip_result() -> Dict[str, Any]:
        """A batch whose documents were all refused earlier in this run: nothing sent, not a new failure."""
        return {"message": "skipped: document already refused in this run", "refused_skip": True,
                "_outcome": {"promoted": [], "skipped": {}, "staged": {}, "conflicts": [],
                             "failed": [], "unsent": [], "hard_error": None}}

    @staticmethod
    def _all_refused(state, batch) -> bool:
        return state is not None and bool(batch) and all(_stem_of_chunk(n) in state["refused"] for n in batch)

    @staticmethod
    def _rejected_result(dropped: Dict[str, str]) -> Dict[str, Any]:
        """Nothing to send. With `dropped` it is a failure; without, everything was already held."""
        out = {"promoted": [], "skipped": {}, "staged": {}, "conflicts": [],
               "failed": [], "unsent": [], "hard_error": None}
        if not dropped:
            return {"message": "nothing to send: already complete on the server", "_outcome": out}
        return {"error": "DocumentRejected", "message": f"nothing sendable: {dropped}", "_outcome": out}

    # ── abort ──────────────────────────────────────────────────────────────────
    def release_documents(self, user_id: str, vector_lake_description: str,
                          names: List[str]) -> Dict[str, Any]:
        """
        Discard the unfinished upload of these documents, whoever started it (abort_upload with
        force), e.g. one left by a run whose chunks folder is gone. The server refuses an upload
        that is still active (sent something within STAGE_TAKEOVER_IDLE_SEC) or already going
        live. Stored (searchable) documents are never touched.
        -> the server's answer; docs.aborted_files / docs.refused_files list the outcome.
        """
        stems = sorted({_stem_of_chunk(Path(str(n)).name) for n in names if str(n).strip()})
        if not stems:
            return ValidationError("names must contain at least one document name.").to_response()
        ep = self.config.endpoints.get("abort_upload") or \
            self.config.endpoints["add_docs"].rsplit("/", 1)[0] + "/abort_upload"
        out: Dict[str, Any] = {"aborted": [], "refused": [], "not_staged": []}
        last: Dict[str, Any] = {}
        for k in range(0, len(stems), 25):
            group = stems[k:k + 25]
            last = self._make_request(ep, {"user_id": user_id, "vector_lake_description": vector_lake_description,
                                           "files_name": group, "force": True}, "abort_upload", 0)
            if last.get("error"):
                return last
            docs = _docs_of(last)
            out["aborted"] += docs.get("aborted_files") or []
            out["refused"] += docs.get("refused_files") or []
        out["not_staged"] = [s for s in stems if s not in out["aborted"] and s not in out["refused"]]
        if out["refused"]:
            logger.warning("release: %s refused: their upload is still active or already going live; "
                           "try again once it has been idle a few minutes", out["refused"])
        logger.info("release: discarded %d unfinished upload(s): %s", len(out["aborted"]), out["aborted"])
        return {"success": True, **out, "request_id": last.get("request_id")}

    def abort_uploads(self, user_id: str, vector_lake_description: str, stems: List[str],
                      upload_id: str, operation: str = "add_docs", force: bool = False) -> Dict[str, Any]:
        """Drop the STAGED (never-visible) parts of `upload_id` for these documents. Live parts,
        tombstones and other uploads' stages are never touched."""
        ep = self.config.endpoints.get("abort_upload") or \
            self.config.endpoints[operation].rsplit("/", 1)[0] + "/abort_upload"
        res = self._make_request(ep, {
            "user_id": user_id, "vector_lake_description": vector_lake_description,
            "files_name": list(stems), "upload_id": upload_id, "force": force,
        }, "abort_upload", 0)
        if res.get("error"):
            logger.warning("abort_upload failed (staged parts expire on their own): %s", res.get("message"))
        return res


class VectorLakeClient(_UploadMixin):
    """
    Main entry point for the VectorLake SDK.

    Parameters
    ----------
    config:
        A pre-built :class:`~waveflowdb_client.config.Config` instance.  When omitted
        the client constructs one from *kwargs* (which are forwarded verbatim).

    Image OCR support
    -----------------
    When ``enable_ocr=True`` (the default), PDF and DOCX files have their
    embedded images OCR'd automatically.  Standalone image files (PNG, JPG,
    TIFF, …) are also supported and will be OCR'd into ``.txt`` chunks.

    OCR-derived text spans are wrapped in structured markers inside the chunk
    files so you (or the server) can always tell which text came from an image::

        <<<IMAGE_EXTRACT source="report.pdf" page=2 image_index=1 method="embedded_image_ocr">>>
        ... OCR text ...
        <<<END_IMAGE_EXTRACT>>>

    To work with these markers programmatically::

        from waveflowdb_client.extractors import strip_image_markers, list_image_regions

        chunk_text = Path("upload/chunks/report_part1.txt").read_text()
        regions    = list_image_regions(chunk_text)   # list of dicts
        clean_text = strip_image_markers(chunk_text)  # markers removed, OCR text kept

    Processing modes
    ----------------
    Pass ``processing_mode="streaming"`` to any upload method to overlap chunk
    extraction with API calls.  The default ``"sequential"`` mode preserves the
    original behaviour (all chunks first, then upload) and supports
    checkpoint/resume via ``start_from_batch`` / ``end_batch``.
    """

    def __init__(self, config: Optional[Config] = None, **kwargs):
        if config is None:
            config = Config(**kwargs)

        self.config = config
        logger.info("VectorLakeClient ready — %s", config)

        self._cloud_extractor = None
        if _CLOUD_FACTORY_AVAILABLE and getattr(config, "cloud_ocr_provider", None):
            try:
                self._cloud_extractor = CloudOCRFactory.build(config)
                logger.info(
                    "Cloud OCR engine: %s (strategy=%s)",
                    config.cloud_ocr_provider,
                    config.cloud_ocr_strategy,
                )
            except Exception as exc:
                logger.warning("Could not initialise cloud OCR extractor: %s", exc)

        self._logger = Logger(config.log_dir)
        self._batch_manager = BatchManager(
            max_files=config.max_files_per_batch or self._DEFAULT_SERVER_LIMITS["upload_max_files_per_request"],
            max_size_mb=config.max_batch_size_mb,
            allowed_extensions=config.allowed_extensions,
            enable_ocr=config.enable_ocr,
            cloud_extractor=self._cloud_extractor,
            cloud_strategy=getattr(config, "cloud_ocr_strategy", "hybrid"),
            cloud_threshold=getattr(config, "cloud_ocr_threshold", 100),
            streaming_minibatch_files=(config.streaming_minibatch_files
                                       or 2 * (config.max_files_per_batch
                                               or self._DEFAULT_SERVER_LIMITS["upload_max_files_per_request"])),
            streaming_minibatch_size_mb=max(config.streaming_minibatch_size_mb or 2 * config.max_batch_size_mb,
                                            config.max_batch_size_mb),
        )
        self._file_processor = FileProcessor(
            config.allowed_extensions,
            enable_ocr=config.enable_ocr,
            cloud_extractor=self._cloud_extractor,
            cloud_strategy=getattr(config, "cloud_ocr_strategy", "hybrid"),
            cloud_threshold=getattr(config, "cloud_ocr_threshold", 100),
        )
        self._server_limits: Optional[Dict[str, Any]] = None

    # Used when the server does not report its limits (no /limits route).
    _DEFAULT_SERVER_LIMITS = {"upload_max_files_per_request": 30, "upload_max_request_mb": 2.0}

    def _apply_server_limits(self) -> Dict[str, Any]:
        """
        Read the server's per-request upload limits once per client (POST /limits) and size
        batching from them: files per request = upload_max_files_per_request (or a lower
        max_files_per_batch override); request size and chunk size = min(max_batch_size_mb,
        upload_max_request_mb); streaming flushes at 2 x the request size or 2 x the files
        per request unless overridden. A server without /limits gets 30 files / 2 MB.
        Returns the limits used.
        """
        if self._server_limits is None:
            limits = dict(self._DEFAULT_SERVER_LIMITS)
            res = self._make_request(self.config.endpoints["limits"], {}, "limits", 0)
            content = ((res.get("reply") or {}).get("content") if isinstance(res, dict) else None)
            if isinstance(content, dict) and not res.get("error"):
                for k in limits:
                    try:
                        if content.get(k) is not None and float(content[k]) > 0:
                            limits[k] = type(limits[k])(content[k])
                    except (TypeError, ValueError):
                        pass
                source = "server"
            else:
                source = "defaults (server reports no limits)"
            self._server_limits = limits
            bm, cfg = self._batch_manager, self.config
            server_files = limits["upload_max_files_per_request"]
            bm.max_files = max(1, min(cfg.max_files_per_batch or server_files, server_files))
            server_bytes = int(limits["upload_max_request_mb"] * 1024 * 1024)
            if server_bytes < bm.max_bytes:
                logger.warning("Chunk / request size lowered from %.3f MB to the server limit %.3f MB",
                               bm.max_bytes / 1048576, server_bytes / 1048576)
                bm.max_bytes = server_bytes
            if cfg.streaming_minibatch_files is None:
                bm.streaming_minibatch_files = 2 * bm.max_files
            if cfg.streaming_minibatch_size_mb is None:
                bm.streaming_minibatch_bytes = 2 * bm.max_bytes
            else:
                bm.streaming_minibatch_bytes = max(bm.streaming_minibatch_bytes, bm.max_bytes)
            logger.info("Upload limits (%s): %d file(s) and %.3f MB per request; chunk size %.3f MB%s",
                        source, bm.max_files, bm.max_bytes / 1048576, bm.max_bytes / 1048576,
                        " (capped by the server limit)" if server_bytes < int(cfg.max_batch_size_mb * 1048576) else "")
        return self._server_limits

    # ── Internal: HTTP ────────────────────────────────────────────────────────

    def _headers(self) -> Dict[str, str]:
        """Return the standard HTTP headers required for all API calls."""
        return {
            "Content-Type": "application/json",
            "x-api-key": self.config.api_key,
        }

    def _make_request(
        self,
        endpoint: str,
        payload: Dict[str, Any],
        operation: str = "",
        batch_num: int = 0,
        retry_ambiguous: bool = True,
    ) -> Dict[str, Any]:
        """
        POST *payload* to *endpoint* with automatic retry and exponential backoff.

        *retry_ambiguous* controls what happens when the request may have
        reached the server but no response came back (read timeout, or a
        connection dropped mid-flight).  For idempotent operations (add,
        refresh, delete) re-sending is safe and is the default.  For
        non-idempotent ones (``insert_docs`` appends after the latest part,
        so a re-send duplicates content) pass ``False``: such failures are
        returned immediately as ``{"outcome_unknown": True, ...}`` instead of
        being retried.  A failure that provably happened *before* the request
        was sent (connect timeout) and HTTP 429 (rejected before processing)
        are still retried.

        Retries on HTTP 429 (respecting ``Retry-After``) and transient network
        errors up to ``config.max_retries`` attempts.  Always returns a plain
        ``dict`` — never raises; HTTP 4xx/5xx is folded into the error schema
        ``{"success": False, "error": ..., "message": ...}``.

        Parameters
        ----------
        endpoint:
            Fully-qualified URL to POST to.
        payload:
            JSON-serialisable request body.
        operation:
            Human-readable label used for performance logging.
        batch_num:
            Batch index used for log correlation.

        Every call carries a new ``X-Request-ID`` header (the same id on its
        retries). The id is returned as ``"request_id"`` in the result dict
        (success and error) and written on every warning / error log line, so a
        failure can be looked up on the controller's Requests tab and in the
        node's logs.
        """
        request_id = str(_uuid_mod.uuid4())
        headers    = {**self._headers(), "X-Request-ID": request_id}
        # The server identifies the caller from x-api-key; user_id is sent only
        # when the caller set one (dev servers need the email in the body).
        if "user_id" in payload and not payload["user_id"]:
            payload = {k: v for k, v in payload.items() if k != "user_id"}
        request_kb = len(json.dumps(payload).encode()) / 1024
        logger.debug("Batch %d — payload %.1f KB", batch_num, request_kb)
        last_error: Optional[APIError] = None

        for attempt in range(self.config.max_retries):
            try:
                t0   = time.time()
                resp = requests.post(
                    endpoint, json=payload, headers=headers, timeout=self.config.timeout,
                )
                latency_ms = (time.time() - t0) * 1000
                logger.debug("Batch %d — HTTP %d in %.0f ms", batch_num, resp.status_code, latency_ms)

                try:
                    body = resp.json()
                except Exception:
                    body = {"status_code": resp.status_code, "text": resp.text}

                if operation:
                    self._logger.log_performance(
                        operation=operation,
                        batch_num=batch_num,
                        latency_ms=round(latency_ms, 1),
                        request_kb=round(request_kb, 1),
                        response_kb=round(len(resp.content) / 1024, 1),
                        http_status=resp.status_code,
                    )

                if resp.status_code == 429:
                    wait = int(resp.headers.get("Retry-After", 2 ** attempt))
                    reason = body.get("message") if isinstance(body, dict) else None
                    logger.warning(
                        "Rate-limited on batch %d (attempt %d); retrying in %ds%s [request_id=%s]",
                        batch_num, attempt + 1, wait, f": {reason}" if reason else "", request_id,
                    )
                    if operation:
                        self._logger.log_api_error(
                            operation, batch_num,
                            f"ThrottleError: rate-limited, waiting {wait}s"
                            f"{': ' + reason if reason else ''} [request_id={request_id}]",
                        )
                    time.sleep(wait)
                    last_error = ThrottleError(wait, reason)
                    continue

                if resp.status_code >= 400:
                    msg = (
                        body.get("message", f"HTTP {resp.status_code}")
                        if isinstance(body, dict) else resp.text
                    )
                    err = APIError(msg, resp.status_code, resp.text)
                    if operation:
                        self._logger.log_api_error(operation, batch_num, f"{err} [request_id={request_id}]")
                    out = err.to_response()
                    out["request_id"] = request_id
                    # 5xx (esp. 502/504 from a proxy) can mean "the upstream is
                    # still working / failed after partial work" — for a
                    # non-idempotent op the outcome is genuinely unknown.
                    if not retry_ambiguous and resp.status_code >= 500:
                        out["outcome_unknown"] = True
                    return out

                if isinstance(body, dict):
                    body.setdefault("request_id", request_id)
                    rep = body.get("reply") if isinstance(body.get("reply"), dict) else {}
                    for holder in (rep.get("docs"), rep.get("content")):
                        if isinstance(holder, dict) and holder.get("warnings"):
                            for w in holder["warnings"]:
                                logger.warning("%s: %s [request_id=%s]", operation or "request", w, request_id)
                    if body.get("partial") is True:
                        logger.warning(
                            "Partial result (%s): shard(s) that did not answer: %s [request_id=%s]",
                            operation or "request",
                            ", ".join(str((s or {}).get("shard") or s) for s in body.get("skipped") or []) or "?",
                            request_id,
                        )
                return body

            except requests.exceptions.ConnectTimeout as exc:
                # Never reached the server — always safe to retry.
                wait = 2 ** attempt
                logger.warning("Connect timeout on attempt %d; retrying in %ds [request_id=%s]", attempt + 1, wait, request_id)
                last_error = APIError(f"Connect timeout: {exc}")
                time.sleep(wait)

            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                kind = "Timeout" if isinstance(exc, requests.exceptions.Timeout) else "Connection error"
                if not retry_ambiguous:
                    err = APIError(f"{kind}: {exc}")
                    resp_dict = err.to_response()
                    resp_dict["request_id"] = request_id
                    resp_dict["outcome_unknown"] = True
                    resp_dict["message"] = (
                        f"{kind} — the server may or may not have processed this "
                        f"{operation or 'request'}; NOT retried because it is not idempotent."
                    )
                    logger.error(
                        "%s on batch %d (%s): outcome unknown, not retrying (non-idempotent). [request_id=%s]",
                        kind, batch_num, operation, request_id,
                    )
                    if operation:
                        self._logger.log_api_error(operation, batch_num, resp_dict["message"])
                    return resp_dict
                wait = 2 ** attempt
                logger.warning("%s on attempt %d; retrying in %ds [request_id=%s]", kind, attempt + 1, wait, request_id)
                last_error = APIError(f"{kind}: {exc}")
                time.sleep(wait)

            except requests.exceptions.RequestException as exc:
                err = APIError(str(exc))
                if operation:
                    self._logger.log_api_error(operation, batch_num, f"{err} [request_id={request_id}]")
                return {**err.to_response(), "request_id": request_id}

        final_error = last_error or APIError("Max retries exceeded")
        if operation:
            self._logger.log_api_error(operation, batch_num, f"{final_error} [request_id={request_id}]")
        return {**final_error.to_response(), "request_id": request_id}

    # ── Internal: insert outcome probing ──────────────────────────────────────

    def _snapshot_docs(
        self, user_id: str, vector_lake_description: str, stems: List[str],
    ) -> Optional[Dict[str, str]]:
        """
        Schema-agnostic fingerprint of how the server currently lists each stem
        (``get_docs_information``, exact-name match).  Returns ``None`` when a
        baseline can't be taken (too many stems, or any call errored).
        """
        if not stems or len(stems) > _PRESNAP_MAX_STEMS:
            return None
        snap: Dict[str, str] = {}
        for stem in sorted(stems):
            r = self.get_docs_information(
                user_id=user_id, vector_lake_description=vector_lake_description,
                keyword=stem, threshold=100,
            )
            if not isinstance(r, dict) or r.get("error"):
                return None
            snap[stem] = json.dumps(_strip_volatile(r), sort_keys=True, default=str)
        return snap

    def _probe_insert_outcome(
        self,
        user_id: str,
        vector_lake_description: str,
        stems: List[str],
        before: Optional[Dict[str, str]],
    ) -> str:
        """
        Classify an insert whose HTTP outcome is unknown.  Never triggers a
        re-send.  Returns one of:

        ``"changed"``      — the listing for these files differs from the
                             pre-send baseline: the insert most likely landed
                             (or another writer touched the same files).
        ``"unchanged"``    — still identical after the watch window: the insert
                             may have failed, or may still be processing.
        ``"no_baseline"``  — no pre-send snapshot was available.
        ``"probe_failed"`` — the follow-up listing call itself failed.
        """
        if before is None:
            return "no_baseline"
        deadline = time.time() + _PROBE_WAIT_S
        while True:
            after = self._snapshot_docs(user_id, vector_lake_description, stems)
            if after is None:
                return "probe_failed"
            if after != before:
                return "changed"
            if time.time() >= deadline:
                return "unchanged"
            time.sleep(_PROBE_INTERVAL_S)

    # ── Internal: chunk helpers ───────────────────────────────────────────────

    def _compute_grand_total(self, base_path: str) -> int:
        """
        Estimate the total number of upload batches for the given *base_path*.

        Existing chunks on disk are counted directly to avoid re-running OCR.
        If no chunks exist yet the source files are used to produce an estimate.
        The chunks directory is also cleaned of stale entries before counting.
        """
        chunks_dir = Path(base_path) / "chunks"

        
        existing_chunks = [
                    p for p in chunks_dir.glob("*_part*.*")
                    if _PART_CHUNK_RE.match(p.name)
                       ]
     
        if existing_chunks:
            names = [c.name for c in existing_chunks]
            batches = []
            current: List[str] = []
            for name in names:
                current.append(name)
                if len(current) >= self._batch_manager.max_files:
                    batches.append(current)
                    current = []
            if current:
                batches.append(current)
            return len(batches)

        all_files = [
            f for f in os.listdir(base_path)
            if os.path.isfile(os.path.join(base_path, f))
            and self._file_processor.is_supported(f)
        ]
        if not all_files:
            return 0
        all_batches, _ = self._batch_manager.create_batches(all_files, base_path)
        return len(all_batches)

    # ── Internal: sequential batch processing ────────────────────────────────

    def _process_files_in_batches(
        self,
        operation: str,
        user_id: str,
        vector_lake_description: str,
        start_from_batch: int = 1,
        end_batch: Optional[int] = None,
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files: Optional[List[str]] = None,
        batch_delay: float = 1.0,
        grand_total_batches: Optional[int] = None,
        files_meta: FilesMetaArg = None,
        resume: bool = False,
        on_batch_success=None,
    ) -> Dict[str, Any]:
        """
        Upload files to *operation* sequentially, one batch at a time.

        All source files are chunked upfront by :class:`~utils.BatchManager`
        before any HTTP call is made.  Batches are then sent in order with an
        optional *batch_delay* between each to avoid overwhelming the server.
        Progress is reported via a live progress bar.

        This is the ``"sequential"`` processing mode.

        Parameters
        ----------
        operation:
            Endpoint key (``"add_docs"``, ``"refresh_docs"``, ``"insert_docs"``).
        user_id:
            Caller identity forwarded to the server.
        vector_lake_description:
            Namespace / lake identifier.
        start_from_batch:
            Resume from this 1-based batch number (inclusive). Requires you
            to already know the batch number — prefer *resume* (below) for
            automatic, crash-safe resume instead.
        end_batch:
            Stop after this 1-based batch number (inclusive).  ``None`` means
            process all batches.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        files:
            Explicit list of source filenames to process.  When ``None`` every
            supported file in ``config.vector_lake_path`` is used.
        batch_delay:
            Seconds to sleep between consecutive batch uploads.
        grand_total_batches:
            Override the displayed total for progress reporting (useful when
            this call is part of a larger multi-phase run).
        files_meta:
            Optional per-file metadata, forwarded verbatim to the server.
            Accepts either a positional list (aligned to file/chunk order —
            fragile in path mode, see module-level ``FilesMetaArg`` docs) or
            a dict keyed by original filename (e.g. ``{"report.pdf": {...}}``),
            which is resolved per-chunk against its real source file and
            merged onto the auto-generated ``{filename, extension, timestamp}`` stub —
            the recommended way to attach custom metadata in path mode.
        resume:
            If ``True``, skip source files already recorded as completed in
            this operation/lake's checkpoint file (written incrementally
            after every batch — see ``_write_checkpoint``). Unlike
            *start_from_batch*, this survives an actual crash or Ctrl+C
            mid-run: just call again with ``resume=True`` and it picks up
            where it left off automatically, no batch number required.
        on_batch_success:
            Optional callable, called after each successful batch with the chunk names of the documents that batch
            completed (the same contract as streaming mode).
        """
        base_path  = self.config.vector_lake_path
        chunks_dir = str(Path(base_path) / "chunks")

        if files is None:
            files = [
                f for f in os.listdir(base_path)
                if os.path.isfile(os.path.join(base_path, f))
                and self._file_processor.is_supported(f)
            ]

        # Rename any source file with an unsafe/messy name to its cleaned
        # equivalent *on disk* before anything reads it, so chunk filenames,
        # MD5 sidecars, and checkpoint entries are all derived from the same
        # clean name — not the raw name from the source directory. Also
        # applies when the caller passed `files=` explicitly.
        # Reject reserved '_part<N>' names BEFORE renaming/extracting anything.
        files = _drop_folders(base_path, files)
        files = _drop_unsupported(files, self._file_processor)
        _bad = _part_suffix_error([clean_filename(f) for f in files])
        if _bad:
            return _bad
        files = sanitize_filenames(base_path, files)
        _bad = _name_clash_error(files)
        if _bad:
            return _bad

        files, _already_done = _apply_resume_filter(
            files, chunks_dir, operation, vector_lake_description, resume,
        )
        completed_source_files = set(_already_done)
        _total_files_for_checkpoint = len(files) + len(_already_done)

        if not files:
            if _already_done:
                return {
                    "success": True,
                    "message": "All files already completed per checkpoint — nothing to do.",
                    "already_completed": sorted(_already_done),
                }
            return {
                "success": False,
                "error":   "NoFilesError",
                "message": "No supported files found in upload directory.",
            }

        if operation == "refresh_docs":
            self._purge_chunks_for_refresh(files, base_path)

        batches, chunks_dir = self._batch_manager.create_batches(
            files, base_path, extraction_workers=getattr(self.config, "extraction_workers", 4),
        )
        total_batches = len(batches)
        display_total = grand_total_batches or total_batches
        total_chunks  = sum(len(b) for b in batches)

        resolved_end = min(end_batch, total_batches) if end_batch is not None else total_batches
        if resolved_end < start_from_batch:
            return {
                "success": False,
                "error":   "InvalidRangeError",
                "message": f"end_batch ({resolved_end}) must be >= start_from_batch ({start_from_batch}).",
            }

        self._print_run_header(
            operation, files, total_chunks, total_batches, display_total,
            start_from_batch, resolved_end, workers=1,
        )

        upload_state = None
        failed_stems: set = set()
        incomplete_docs: List[str] = []
        if operation in self._UPLOAD_OPS:
            upload_state = self._begin_upload_run(
                chunks_dir, operation, vector_lake_description, user_id,
                sorted({Path(f).stem for f in files}), resume,
            )
        endpoint      = self.config.endpoints[operation]
        batch_outputs: List[Dict] = []
        ok_count = fail_count = 0
        active   = [
            (i, b) for i, b in enumerate(batches)
            if start_from_batch <= (i + 1) <= resolved_end
        ]
        file_offset = 0
        _t_run_start = time.time()
        halted_unknown: Optional[Dict[str, Any]] = None

        with _progress_bar(
            active, total=display_total, desc=operation,
            initial=start_from_batch - 1, unit="batch",
        ) as bar:
            for i, batch in bar:
                batch_num = i + 1
                t0        = time.time()

                try:
                    send_batch, manifest, dropped = batch, None, {}
                    if upload_state is not None:
                        send_batch, manifest, dropped = self._prepare_upload(upload_state, batch, chunks_dir)
                        failed_stems.update(dropped)
                        upload_state["reasons"].update(dropped)
                        completed_source_files.update(upload_state["prefinished"])
                    file_contents, files_meta_batch = (
                        self._read_batch_contents(send_batch, base_path, chunks_dir, files_meta, file_offset)
                        if send_batch else ([], [])
                    )
                    file_offset += _unique_source_count(batch)

                    payload = {
                        "session_id":               session_id,
                        "user_id":                  user_id,
                        "vector_lake_description":  vector_lake_description,
                        "files_name":               send_batch,
                        "files_data":               file_contents,
                        "files_meta":               files_meta_batch,
                        "intelligent_segmentation": intelligent_segmentation,
                    }
                    if upload_state is not None:
                        payload["upload_id"] = upload_state["upload_id"]
                        payload["manifest"]  = manifest
                    if operation == "refresh_docs":
                        # Full part list of every doc in this batch, so a doc split over
                        # several batches is not pruned by its own sibling batches.
                        payload["keep_keys"] = self._refresh_keep_keys(batch, chunks_dir)

                    chunks_str   = ", ".join(batch)
                    source_stems = sorted({_base_stem(f) for f in batch})
                    stems_str    = ", ".join(source_stems)

                    t_req = time.time()
                    if upload_state is not None and not send_batch and not dropped and self._all_refused(upload_state, batch):
                        result = self._refused_skip_result()
                    elif upload_state is not None and not send_batch:
                        result = self._rejected_result(dropped)
                    elif upload_state is not None:
                        result = self._send_batch(endpoint, payload, operation, batch_num)
                    else:
                        result = self._make_request(endpoint, payload, operation, batch_num)
                    elapsed_ms = round((time.time() - t_req) * 1000, 1)
                    elapsed    = round(time.time() - t0, 2)

                    has_error = bool(result.get("error"))
                    succeeded = not has_error
                    done_stems = (self._outcome_done_stems(result) if upload_state is not None
                                  else set(source_stems))
                    if upload_state is not None:
                        self._track_outcome(upload_state, result)
                    if upload_state is not None and not succeeded:
                        o = result.get("_outcome") or {}
                        failed_stems.update(_stem_of_chunk(str(f.get("safe_name") or f.get("file") or ""))
                                            for f in o.get("failed", []))
                        failed_stems.update(c.get("base") for c in o.get("conflicts", []) if c.get("base"))
                        failed_stems.update(_stem_of_chunk(n) for n in o.get("unsent", []))
                        if done_stems:     # documents finished in a batch that also had failures
                            completed_source_files.update(done_stems)
                            _write_checkpoint(
                                chunks_dir, operation, vector_lake_description,
                                completed_source_files, ok_count, fail_count,
                                _total_files_for_checkpoint,
                            )

                    if result.get("refused_skip"):
                        status = "–"                  # counted once, as a failed document, not per batch
                    elif succeeded:
                        ok_count += 1
                        status = "kept" if result.get("kept_only") else "✓"
                        completed_source_files.update(done_stems)
                        _write_checkpoint(
                            chunks_dir, operation, vector_lake_description,
                            completed_source_files, ok_count, fail_count,
                            _total_files_for_checkpoint,
                        )
                        if on_batch_success is not None:
                            # only chunks of documents the server reported COMPLETE, as in streaming mode
                            _done_chunks = ([n for n in batch if _stem_of_chunk(n) in done_stems]
                                            if upload_state is not None else batch)
                            if _done_chunks:
                                on_batch_success(_done_chunks)
                    else:
                        fail_count += 1
                        status = "✗"
                        logger.warning(
                            "Batch %d/%d FAILED  sources=[%s]  chunks=[%s]  error=%s: %s",
                            batch_num, display_total,
                            stems_str, chunks_str,
                            result.get("error", "UnknownError"),
                            result.get("message", ""),
                        )

                    # Concise per-batch log with running ETA
                    batches_done = ok_count + fail_count
                    elapsed_run  = time.time() - _t_run_start
                    rate_b       = batches_done / elapsed_run if elapsed_run > 0 else 0.0
                    remaining    = display_total - (start_from_batch - 1) - batches_done
                    eta_s        = remaining / rate_b if rate_b > 0 else float("inf")
                    eta_str      = f"{eta_s:.0f}s" if eta_s != float("inf") else "?"
                    logger.info(
                        "Batch %d/%d  %s  %.1fms  ok=%d fail=%d  ETA %s  sources=[%s]  chunks=[%s]",
                        batch_num, display_total, status, elapsed_ms,
                        ok_count, fail_count, eta_str, stems_str, chunks_str,
                    )

                    batch_outputs.append({
                        "batch_number":    batch_num,
                        "files":           batch,
                        "success":         succeeded,
                        "server_skip":     bool(result.get("server_skip")),
                        "processing_time": elapsed,
                        "elapsed_ms":      elapsed_ms,
                        "response":        result,
                    })
                    bar.set_postfix_str(
                        f"{status} {elapsed_ms:.0f}ms  ok={ok_count} fail={fail_count}  ETA {eta_str}"
                    )

                except VectorLakeError as exc:
                    elapsed    = round(time.time() - t0, 2)
                    elapsed_ms = round((time.time() - t0) * 1000, 1)
                    fail_count += 1
                    logger.error("Batch %d/%d error: %s", batch_num, display_total, exc)
                    batch_outputs.append({
                        "batch_number":    batch_num,
                        "files":           batch,
                        "success":         False,
                        "processing_time": elapsed,
                        "elapsed_ms":      elapsed_ms,
                        "response":        None,
                        "error":           exc.to_response(),
                    })
                    bar.set_postfix_str(f"✗ VectorLakeError  fail={fail_count}")

                except Exception as exc:
                    elapsed    = round(time.time() - t0, 2)
                    elapsed_ms = round((time.time() - t0) * 1000, 1)
                    fail_count += 1
                    logger.exception("Batch %d/%d unexpected error", batch_num, display_total)
                    batch_outputs.append({
                        "batch_number":    batch_num,
                        "files":           batch,
                        "success":         False,
                        "processing_time": elapsed,
                        "elapsed_ms":      elapsed_ms,
                        "response":        None,
                        "error":           {"error": type(exc).__name__, "message": str(exc)},
                    })
                    bar.set_postfix_str(f"✗ {type(exc).__name__}  fail={fail_count}")

                if halted_unknown:
                    logger.error(
                        "HALTING %s: batch #%d outcome unknown (probe=%s) for [%s]. "
                        "Insert is not idempotent, so it was NOT retried and the "
                        "remaining %d batch(es) were not sent. Verify those files in "
                        "the index; to recover, delete them and re-run insert.",
                        operation, halted_unknown["batch_number"], halted_unknown["probe"],
                        ", ".join(halted_unknown["sources"]), resolved_end - batch_num,
                    )
                    break

                if batch_num < resolved_end and not self._all_refused(upload_state, batch):
                    time.sleep(batch_delay)

        if upload_state is not None:
            self._note_extract_failures(upload_state, {Path(f).stem for f in files}, failed_stems)
            incomplete_docs, newly_done, _discarded = self._finish_upload_run(
                upload_state, endpoint, operation, {Path(f).stem for f in files},
                completed_source_files, failed_stems)
            if newly_done:
                _write_checkpoint(
                    chunks_dir, operation, vector_lake_description,
                    completed_source_files, ok_count, fail_count,
                    _total_files_for_checkpoint,
                )
            if newly_done and on_batch_success is not None:
                on_batch_success([f"{s}_part1.txt" for s in sorted(newly_done)])
        _print_run_summary(
            operation, batch_outputs, start_from_batch, resolved_end,
            ok_count, fail_count, parallel_batches=1,
        )
        run_id = _save_run_report(
            chunks_dir, operation, batch_outputs, start_from_batch, resolved_end,
            ok_count, fail_count, parallel_batches=1,
        )

        run_result = self._build_run_result(
            "batch", run_id, total_batches, start_from_batch, resolved_end,
            ok_count, fail_count, batch_outputs,
        )
        if upload_state is not None:
            run_result["incomplete_documents"] = incomplete_docs
            run_result["failed_documents"]     = sorted(failed_stems)
            run_result.update(upload_state.get("summary") or {})
            if incomplete_docs or failed_stems:
                run_result["success"] = False
                run_result.setdefault("message", _not_finished_message(incomplete_docs, failed_stems))
        if upload_state is None:
            self._report_extract_failures(run_result, {Path(f).stem for f in files})
        if halted_unknown:
            run_result["halted_on_unknown_outcome"] = halted_unknown
        return run_result

    # ── Internal: streaming batch processing ──────────────────────────────────

    def _process_files_streaming(
        self,
        operation: str,
        user_id: str,
        vector_lake_description: str,
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files: Optional[List[str]] = None,
        batch_delay: float = 0.5,
        files_meta: FilesMetaArg = None,
        on_batch_success=None,
        resume: bool = False,
        max_concurrent_batches: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Upload files using the streaming pipeline: extract one file at a time
        and upload each minibatch as soon as it is ready.

        Unlike the sequential mode (which blocks until ALL files are chunked
        before the first HTTP call), this method begins uploading the moment
        twice a request's worth of chunks (2 x the request size, or 2 x the
        files per request) has been extracted.  For collections with expensive
        OCR or cloud extraction this can cut total wall-clock time dramatically.

        Note: ``start_from_batch`` / ``end_batch`` are not supported here
        because minibatch numbers aren't known upfront (they depend on how
        extraction happens to chunk incoming files). Use *resume* instead —
        see below — which works by source filename rather than batch number,
        so it applies equally to streaming and sequential mode.

        Parameters
        ----------
        operation:
            Endpoint key (``"add_docs"``, ``"refresh_docs"``, ``"insert_docs"``).
        user_id:
            Caller identity forwarded to the server.
        vector_lake_description:
            Namespace / lake identifier.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        files:
            Explicit list of source filenames to process.  When ``None`` every
            supported file in ``config.vector_lake_path`` is used.
        batch_delay:
            Seconds to sleep between consecutive minibatch uploads.  Shorter
            than the sequential default (1.0 s) since minibatches are smaller.
        files_meta:
            Optional per-file metadata, forwarded verbatim to the server.
            Accepts either a positional list or a dict keyed by original
            filename — see module-level ``FilesMetaArg`` docs. The dict form
            is recommended here since streaming order is determined by
            extraction completion time, not input order.
        resume:
            If ``True``, skip source files already recorded as completed in
            this operation/lake's checkpoint file, written incrementally
            after every minibatch. If a streaming run is interrupted —
            Ctrl+C, crash, killed terminal — call again with ``resume=True``
            and it picks up from the last minibatch that finished, without
            needing to know any batch number (there isn't a stable one in
            streaming mode).
        max_concurrent_batches:
            Maximum number of minibatch uploads allowed to be in flight at
            once. ``None`` (default) falls back to
            ``Config.streaming_max_concurrent_batches`` (itself ``1`` unless
            configured — strictly one upload at a time, matching the
            original behaviour). Values > 1 let minibatches keep extracting
            and uploading while earlier ones are still awaiting a response,
            which overlaps network latency across batches at the cost of a
            proportionally higher peak memory footprint and request rate.
            ``batch_delay`` still applies as a throttle between successive
            *submissions*, independent of how many are concurrently in
            flight.

        Returns
        -------
        dict
            Standard run-result dict (same schema as sequential / parallel).
        """
        base_path       = self.config.vector_lake_path
        chunks_dir_path = str(Path(base_path) / "chunks")

        if files is None:
            files = [
                f for f in os.listdir(base_path)
                if os.path.isfile(os.path.join(base_path, f))
                and self._file_processor.is_supported(f)
            ]

        # Same rename-to-clean-name step as sequential mode — streaming
        # previously skipped this entirely, so chunk files inherited
        # whatever messy name the source directory happened to have.
        files = _drop_folders(base_path, files)
        files = _drop_unsupported(files, self._file_processor)
        _bad = _part_suffix_error([clean_filename(f) for f in files])
        if _bad:
            return _bad
        files = sanitize_filenames(base_path, files)
        _bad = _name_clash_error(files)
        if _bad:
            return _bad

        files, _already_done = _apply_resume_filter(
            files, chunks_dir_path, operation, vector_lake_description, resume,
        )
        completed_source_files = set(_already_done)
        _total_files_for_checkpoint = len(files) + len(_already_done)

        if not files:
            if _already_done:
                return {
                    "success": True,
                    "message": "All files already completed per checkpoint — nothing to do.",
                    "already_completed": sorted(_already_done),
                }
            return {
                "success": False,
                "error":   "NoFilesError",
                "message": "No supported files found in upload directory.",
            }

        if operation == "refresh_docs":
            self._purge_chunks_for_refresh(files, base_path)

        upload_state = None
        failed_stems: set = set()
        incomplete_docs: List[str] = []
        if operation in self._UPLOAD_OPS:
            upload_state = self._begin_upload_run(
                chunks_dir_path, operation, vector_lake_description, user_id,
                sorted({Path(f).stem for f in files}), resume,
            )
        endpoint = self.config.endpoints[operation]
        batch_outputs: List[Dict] = []
        ok_count = fail_count = 0
        batch_num = 0
        file_offset = 0
        _t_run_start = time.time()

        cloud_label = (
            f"{self.config.cloud_ocr_provider} ({self.config.cloud_ocr_strategy})"
            if getattr(self.config, "cloud_ocr_provider", None)
            else "disabled"
        )
        _workers = getattr(self.config, "extraction_workers", 4)
        _max_concurrent = (
            max_concurrent_batches
            if max_concurrent_batches is not None
            else getattr(self.config, "streaming_max_concurrent_batches", 1)
        )
        if _max_concurrent < 1:
            _max_concurrent = 1
        if operation == "insert_docs" and _max_concurrent > 1:
            # Insert appends after the latest part, so concurrent requests would
            # land in nondeterministic order and a lost one can't be told apart.
            logger.warning("insert_docs forces max_concurrent_batches=1 (was %d).", _max_concurrent)
            _max_concurrent = 1
        _smb = self._batch_manager.streaming_minibatch_bytes
        _smb_str = f"{_smb // 1024} KB" if _smb < 1024 * 1024 else f"{_smb // (1024*1024)} MB"
        logger.info(
            "%s [streaming] | files=%d minibatch=%d chunks/%s ocr=%s cloud=%s workers=%d concurrency=%d",
            operation.upper(), len(files),
            self._batch_manager.streaming_minibatch_files, _smb_str,
            self.config.enable_ocr, cloud_label, _workers, _max_concurrent,
        )

        # Progress is tracked by *distinct source file* completed, not by raw
        # batch count. A single large/many-page file can explode into far
        # more chunks — and therefore far more minibatches — than there are
        # files (streaming_minibatch_files/streaming_minibatch_bytes cap each
        # yielded batch, with no relationship to file boundaries). Driving
        # the bar off batch count made `total=len(files)` a guess that blew
        # past its own denominator mid-run. Tracking files instead means the
        # denominator (445, in your run) is exact from the start and never
        # needs to be revised.
        _files_progressed: set = set()
        _parts_sent: Dict[str, int] = {}     # source stem -> chunks (parts) sent so far
        _total_files = len(files)
        # The bar counts PARTS (what is actually sent), against the parts expected for the
        # whole run. Each file starts with an estimate and switches to its exact count the
        # first time one of its parts comes out of the chunker. Files are shown as text.
        _max_bytes = self._batch_manager.max_bytes
        _parts_total: Dict[str, int] = {
            Path(f).stem: _estimate_parts(base_path, chunks_dir_path, f, _max_bytes) for f in files
        }
        _parts_exact: set = set()
        _resumed_files = len(_already_done)   # finished in an earlier run (checkpoint)
        _held_parts = 0                       # parts the node already had, so not sent again

        def _learn_parts(stems, cdir) -> None:
            changed = False
            for _s in stems:
                if _s in _parts_exact:
                    continue
                _parts_exact.add(_s)
                _note = read_chunk_note(cdir, _s) or {}
                if _note.get("parts") and _parts_total.get(_s) != int(_note["parts"]):
                    _parts_total[_s] = int(_note["parts"])
                    changed = True
            if changed:
                bar.total = sum(_parts_total.values())
                bar.refresh()

        def _bar_text(status: str, stems) -> str:
            _shown = [x for x in stems if x in _parts_sent] or list(stems)
            _cur = ""
            if _shown:
                _x = _shown[-1]
                _cur = f" | {_short_stem(_x)}: {_parts_sent.get(_x, 0)}/{_parts_total.get(_x, '?')}"
                if len(_shown) > 1:
                    _cur += f" (+{len(_shown) - 1} more)"
            _res = ""
            if _resumed_files or _held_parts:
                _res = f" | resumed: {_resumed_files} file(s) done before, {_held_parts} part(s) already on node"
            return (f"files {_resumed_files + len(_files_progressed)}/{_resumed_files + _total_files}"
                    f" | {status} | ok={ok_count} fail={fail_count}{_cur}{_res}")
        halted_unknown: Optional[Dict[str, Any]] = None

        def _finish_batch(fut: "concurrent.futures.Future", meta: Dict[str, Any]) -> None:
            """
            Process the outcome of one completed minibatch upload.

            Only ever called from the main thread — via the ``wait()`` /
            ``as_completed()`` loops below — even though the request itself
            ran on a worker thread, so ``ok_count``/``fail_count``/
            ``batch_outputs``/the checkpoint file/the progress bar are never
            touched concurrently and need no extra locking.
            """
            nonlocal ok_count, fail_count, halted_unknown
            batch_n      = meta["batch_num"]
            batch        = meta["batch"]
            t0           = meta["t0"]
            stems_str    = meta["stems_str"]
            chunks_str   = meta["chunks_str"]
            source_stems = meta["source_stems"]
            done_stems   = set()

            for _n in batch:
                _s = _base_stem(_n)
                _parts_sent[_s] = _parts_sent.get(_s, 0) + 1
            _parts_str = ", ".join(f"{x}: {_parts_sent.get(x, 0)} part(s)" for x in source_stems)

            try:
                result     = fut.result()
                elapsed_ms = round((time.time() - meta["t_req"]) * 1000, 1)

                elapsed    = round(time.time() - t0, 2)

                succeeded = not bool(result.get("error"))
                done_stems = (self._outcome_done_stems(result) if upload_state is not None
                              else set(source_stems))
                if upload_state is not None:
                    self._track_outcome(upload_state, result)
                if upload_state is not None and not succeeded:
                    o = result.get("_outcome") or {}
                    failed_stems.update(_stem_of_chunk(str(f.get("safe_name") or f.get("file") or ""))
                                        for f in o.get("failed", []))
                    failed_stems.update(c.get("base") for c in o.get("conflicts", []) if c.get("base"))
                    failed_stems.update(_stem_of_chunk(n) for n in o.get("unsent", []))
                    if done_stems:
                        completed_source_files.update(done_stems)
                        _write_checkpoint(
                            chunks_dir_path, operation, vector_lake_description,
                            completed_source_files, ok_count, fail_count,
                            _total_files_for_checkpoint,
                        )

                if result.get("refused_skip"):
                    status = "–"                      # counted once, as a failed document, not per batch
                elif succeeded:
                    ok_count += 1
                    status = "kept" if result.get("kept_only") else "✓"
                    completed_source_files.update(done_stems)
                    _write_checkpoint(
                        chunks_dir_path, operation, vector_lake_description,
                        completed_source_files, ok_count, fail_count,
                        _total_files_for_checkpoint,
                    )
                    if on_batch_success is not None:
                        # only chunks of documents the server reported COMPLETE (promoted/skipped); a batch that merely
                        # staged part of a document must not let the caller's checkpoint mark that document done
                        _done_chunks = ([n for n in batch if _stem_of_chunk(n) in done_stems]
                                        if upload_state is not None else batch)
                        if _done_chunks:
                            on_batch_success(_done_chunks)
                else:
                    fail_count += 1
                    status = "✗"
                    logger.warning(
                        "Batch #%d FAILED  sources=[%s]  chunks=[%s]  error=%s: %s",
                        batch_n,
                        stems_str, chunks_str,
                        result.get("error", "UnknownError"),
                        result.get("message", ""),
                    )

                _fin_now = len(_files_progressed | ((done_stems | set(failed_stems)) & set(source_stems)))
                (logger.debug if status == "–" else logger.info)(
                    "Batch #%d  %s  %.1fms  ok=%d fail=%d  files done %d/%d  file=[%s]  sent so far: %s  chunks=[%s]",
                    batch_n, status, elapsed_ms, ok_count, fail_count,
                    _fin_now, _total_files, stems_str, _parts_str, chunks_str,
                )
                batch_outputs.append({
                    "batch_number":    batch_n,
                    "files":           batch,
                    "success":         succeeded,
                    "server_skip":     bool(result.get("server_skip")),
                    "processing_time": elapsed,
                    "elapsed_ms":      elapsed_ms,
                    "response":        result,
                })
                _fin_view = (done_stems | set(failed_stems)) & set(source_stems)
                _files_progressed.update(_fin_view)
                bar.set_postfix_str(_bar_text(f"{status} {elapsed_ms / 1000:.1f}s", source_stems))

            except VectorLakeError as exc:
                elapsed = round(time.time() - t0, 2)
                fail_count += 1
                logger.error("Stream #%d error: %s", batch_n, exc)
                batch_outputs.append({
                    "batch_number":    batch_n,
                    "files":           batch,
                    "success":         False,
                    "processing_time": elapsed,
                    "elapsed_ms":      round(elapsed * 1000, 1),
                    "response":        None,
                    "error":           exc.to_response(),
                })
                bar.set_postfix_str(_bar_text("✗ VectorLakeError", source_stems))

            except Exception as exc:
                elapsed = round(time.time() - t0, 2)
                fail_count += 1
                logger.exception("Stream #%d unexpected error", batch_n)
                batch_outputs.append({
                    "batch_number":    batch_n,
                    "files":           batch,
                    "success":         False,
                    "processing_time": elapsed,
                    "elapsed_ms":      round(elapsed * 1000, 1),
                    "response":        None,
                    "error":           {"error": type(exc).__name__, "message": str(exc)},
                })
                bar.set_postfix_str(_bar_text(f"✗ {type(exc).__name__}", source_stems))

            finally:
                # Advance the bar by whichever of this batch's source
                # files we haven't already counted. A file's chunks can
                # be spread across several batches, so only count each
                # stem the first time it's seen — otherwise a 30-chunk
                # file would advance the bar 30 times over.
                # A file counts when the server reports it finished (promoted or already
                # present) or when it failed; a document sent in many parts stays "in
                # progress" until its last part is in. Anything left is topped up at the end.
                _files_progressed.update(
                    x for x in source_stems if x in done_stems or x in failed_stems)
                bar.update(len(batch))

        with _progress_bar(
            total=sum(_parts_total.values()),
            desc=f"{operation}[stream]",
            unit="part",
        ) as bar, concurrent.futures.ThreadPoolExecutor(
            max_workers=_max_concurrent, thread_name_prefix="vl-stream-upload",
        ) as executor:
            in_flight: Dict[concurrent.futures.Future, Dict[str, Any]] = {}

            for batch, chunks_dir in self._batch_manager.streaming_create_batches(
                files, base_path, extraction_workers=_workers,
            ):
                # Sleep *between* submissions only — throttles how fast new
                # minibatches are dispatched, independent of how many are
                # concurrently in flight (that's capped by _max_concurrent
                # below). With the default _max_concurrent=1 this reproduces
                # the original strictly-sequential timing exactly, since the
                # in-flight cap forces each batch to finish before the next
                # one is even submitted.
                if batch_num > 0 and not self._all_refused(upload_state, batch):
                    time.sleep(batch_delay)
                batch_num += 1
                t0 = time.time()

                # Computed up front (depends only on `batch`, not on the
                # request outcome) so it's available even if prep fails
                # before a request is ever sent.
                chunks_str   = ", ".join(batch)
                source_stems = sorted({_base_stem(f) for f in batch})
                stems_str    = ", ".join(source_stems)
                _learn_parts(source_stems, chunks_dir)

                # Preparation (chunk regeneration, disk reads, file_offset
                # bookkeeping) stays on the main thread and in generator
                # order: file_offset indexes into a positional files_meta
                # list, so it must be assigned in the order batches are
                # *produced*, not the order their uploads happen to finish.
                try:
                    send_batch, manifest, dropped = batch, None, {}
                    if upload_state is not None:
                        send_batch, manifest, dropped = self._prepare_upload(upload_state, batch, chunks_dir)
                        if upload_state.get("resume"):
                            _sent = set(send_batch)
                            _held_parts += sum(
                                1 for _n in batch
                                if _n not in _sent and _stem_of_chunk(_n) not in dropped
                                and _stem_of_chunk(_n) not in upload_state["refused"])
                        failed_stems.update(dropped)
                        upload_state["reasons"].update(dropped)
                        completed_source_files.update(upload_state["prefinished"])
                    file_contents, files_meta_batch = (
                        self._read_batch_contents(send_batch, base_path, chunks_dir, files_meta, file_offset)
                        if send_batch else ([], [])
                    )
                    file_offset += _unique_source_count(batch)

                    payload = {
                        "session_id":               session_id,
                        "user_id":                  user_id,
                        "vector_lake_description":  vector_lake_description,
                        "files_name":               send_batch,
                        "files_data":               file_contents,
                        "files_meta":               files_meta_batch,
                        "intelligent_segmentation": intelligent_segmentation,
                    }
                    if upload_state is not None:
                        payload["upload_id"] = upload_state["upload_id"]
                        payload["manifest"]  = manifest
                    if operation == "refresh_docs":
                        # Full part list of every doc in this batch, so a doc split over
                        # several batches is not pruned by its own sibling batches.
                        payload["keep_keys"] = self._refresh_keep_keys(batch, chunks_dir)
                except VectorLakeError as exc:
                    fail_count += 1
                    logger.error("Stream #%d prep error: %s", batch_num, exc)
                    elapsed = round(time.time() - t0, 2)
                    batch_outputs.append({
                        "batch_number":    batch_num,
                        "files":           batch,
                        "success":         False,
                        "processing_time": elapsed,
                        "elapsed_ms":      round(elapsed * 1000, 1),
                        "response":        None,
                        "error":           exc.to_response(),
                    })
                    for _n in batch:
                        _parts_sent[_base_stem(_n)] = _parts_sent.get(_base_stem(_n), 0) + 1
                    _files_progressed.update(source_stems)
                    bar.update(len(batch))
                    bar.set_postfix_str(_bar_text("✗ VectorLakeError", source_stems))
                    continue
                except Exception as exc:
                    fail_count += 1
                    logger.exception("Stream #%d prep unexpected error", batch_num)
                    elapsed = round(time.time() - t0, 2)
                    batch_outputs.append({
                        "batch_number":    batch_num,
                        "files":           batch,
                        "success":         False,
                        "processing_time": elapsed,
                        "elapsed_ms":      round(elapsed * 1000, 1),
                        "response":        None,
                        "error":           {"error": type(exc).__name__, "message": str(exc)},
                    })
                    for _n in batch:
                        _parts_sent[_base_stem(_n)] = _parts_sent.get(_base_stem(_n), 0) + 1
                    _files_progressed.update(source_stems)
                    bar.update(len(batch))
                    bar.set_postfix_str(_bar_text(f"✗ {type(exc).__name__}", source_stems))
                    continue

                t_req  = time.time()
                if upload_state is not None and not send_batch and not dropped and self._all_refused(upload_state, batch):
                    future = executor.submit(self._refused_skip_result)
                elif upload_state is not None and not send_batch:
                    future = executor.submit(self._rejected_result, dropped)
                elif upload_state is not None:
                    future = executor.submit(self._send_batch, endpoint, payload, operation, batch_num)
                else:
                    future = executor.submit(self._make_request, endpoint, payload, operation, batch_num)
             
                in_flight[future] = {
                    "before":       None,
                    "batch_num":    batch_num,
                    "batch":        batch,
                    "t0":           t0,
                    "t_req":        t_req,
                    "stems_str":    stems_str,
                    "chunks_str":   chunks_str,
                    "source_stems": source_stems,
                }

                # Cap the number of uploads in flight at _max_concurrent —
                # block for at least one to finish before submitting more.
                while len(in_flight) >= _max_concurrent:
                    done, _ = concurrent.futures.wait(
                        in_flight.keys(), return_when=concurrent.futures.FIRST_COMPLETED,
                    )
                    for f in done:
                        _finish_batch(f, in_flight.pop(f))

                if halted_unknown:
                    logger.error(
                        "HALTING %s [streaming]: batch #%d outcome unknown (probe=%s) for "
                        "[%s]. Insert is not idempotent, so it was NOT retried and no "
                        "further batches were sent. Verify those files in the index; to "
                        "recover, delete them and re-run insert.",
                        operation, halted_unknown["batch_number"], halted_unknown["probe"],
                        ", ".join(halted_unknown["sources"]),
                    )
                    break

            # Extraction is exhausted — drain whatever uploads are still
            # in flight before finishing the run.
            for f in concurrent.futures.as_completed(list(in_flight.keys())):
                _finish_batch(f, in_flight.pop(f))

            # Files whose extraction failed outright (e.g. OCR skipped/empty — see the
            # "Skipping '<file>'" log lines) never produce a part: drop their estimate so the
            # bar ends at 100%. A halted run keeps its unsent parts and ends short, honestly.
            if not halted_unknown:
                for _s in [x for x in _parts_total if x not in _parts_exact]:
                    _parts_total.pop(_s)
                bar.total = max(bar.n, sum(_parts_total.values()))
                bar.refresh()
                bar.set_postfix_str(_bar_text("done", []))

        total_batches = batch_num or 1
        if upload_state is not None:
            self._note_extract_failures(upload_state, {Path(f).stem for f in files}, failed_stems)
            incomplete_docs, newly_done, _discarded = self._finish_upload_run(
                upload_state, endpoint, operation, {Path(f).stem for f in files},
                completed_source_files, failed_stems)
            if newly_done:
                _write_checkpoint(
                    chunks_dir_path, operation, vector_lake_description,
                    completed_source_files, ok_count, fail_count,
                    _total_files_for_checkpoint,
                )
            if newly_done and on_batch_success is not None:
                on_batch_success([f"{s}_part1.txt" for s in sorted(newly_done)])
        _print_run_summary(
            operation, batch_outputs, 1, total_batches,
            ok_count, fail_count, parallel_batches=1,
        )
        # Always use the pre-computed chunks_dir_path — the loop variable
        # `chunks_dir` is only set when at least one batch was yielded, so
        # referencing it here caused a NameError on zero-batch runs.
        run_id = _save_run_report(
            chunks_dir_path, operation, batch_outputs, 1, total_batches,
            ok_count, fail_count, parallel_batches=1,
        )

        run_result = self._build_run_result(
            "streaming", run_id, total_batches, 1, total_batches,
            ok_count, fail_count, batch_outputs,
        )
        if upload_state is not None:
            run_result["incomplete_documents"] = incomplete_docs
            run_result["failed_documents"]     = sorted(failed_stems)
            run_result.update(upload_state.get("summary") or {})
            if incomplete_docs or failed_stems:
                run_result["success"] = False
                run_result.setdefault("message", _not_finished_message(incomplete_docs, failed_stems))
        if upload_state is None:
            self._report_extract_failures(run_result, {Path(f).stem for f in files})
        if halted_unknown:
            run_result["halted_on_unknown_outcome"] = halted_unknown
        return run_result

    # ── Internal: shared helpers ──────────────────────────────────────────────

    def _print_run_header(
        self,
        operation: str,
        files: List[str],
        total_chunks: int,
        total_batches: int,
        display_total: int,
        start_from_batch: int,
        resolved_end: int,
        workers: int = 1,
    ) -> None:
        """Log the pre-run summary before the progress bar starts."""
        mode_tag = f" [parallel × {workers}]" if workers > 1 else ""
        cloud_label = (
            f"{self.config.cloud_ocr_provider} ({self.config.cloud_ocr_strategy})"
            if getattr(self.config, "cloud_ocr_provider", None)
            else "disabled"
        )
        logger.info(
            "%s%s | files=%d chunks=%d batches=%d range=#%d→#%d ocr=%s cloud=%s",
            operation.upper(), mode_tag, len(files), total_chunks, total_batches,
            start_from_batch, resolved_end, self.config.enable_ocr, cloud_label,
        )

    def _read_batch_contents(
        self,
        batch: List[str],
        base_path: str,
        chunks_dir: str,
        files_meta: FilesMetaArg = None,
        file_offset: int = 0,
    ) -> tuple[List[str], List[Dict[str, Any]]]:
        """
        Read chunk file contents and assemble per-file metadata for *batch*.

        Chunk files are looked up first in *chunks_dir*, then in *base_path*
        as a fallback (for direct-mode uploads).

        Metadata resolution
        -------------------
        - If *files_meta* is a **dict** (keyed by original filename, e.g.
          ``"report.pdf"``), each chunk's real source filename is resolved
          via :func:`_resolve_source_filename` and looked up in the dict
          (trying the source filename, its stem, then the chunk name itself).
          Any match is merged on top of the auto-generated
          ``{"filename": chunk_name, "extension": ...}`` stub. This is
          order-independent — safe under interleaving/chunk-splitting.
        - If *files_meta* is a **list**, entries are taken positionally via
          ``file_offset + position_in_batch`` (legacy behaviour).
        - If *files_meta* is ``None``, only the auto-generated stub is used.

        Parameters
        ----------
        batch:
            List of chunk basenames to read.
        base_path:
            Root directory for source files.
        chunks_dir:
            Directory where chunked ``.txt`` files live.
        files_meta:
            Optional per-file metadata — list (positional) or dict (keyed by
            filename). See module-level ``FilesMetaArg`` docs.
        file_offset:
            Absolute index of the first file in *batch* within *files_meta*
            when *files_meta* is a list.

        Returns
        -------
        (file_contents, files_meta_batch)
            Two parallel lists — one with file text, one with metadata dicts.
        """
        file_contents: List[str] = []
        files_meta_batch: List[Dict[str, Any]] = []

        meta_by_name = files_meta if isinstance(files_meta, dict) else None
        # One timestamp per call — every file in this batch gets the same
        # value, reflecting when this batch was processed/uploaded.
        batch_timestamp = _utcnow_iso()

        for idx, fname in enumerate(batch):
            chunk_path = os.path.join(chunks_dir, fname)
            if not os.path.exists(chunk_path):
                chunk_path = os.path.join(base_path, fname)
            file_contents.append(self._file_processor.read_content(chunk_path))

            stub = {
                "filename":  fname,
                "extension": _source_ext(fname, base_path),
                "timestamp": batch_timestamp,
            }

            if meta_by_name is not None:
                source_name = _resolve_source_filename(fname, base_path)
                source_stem = Path(source_name).stem
                user_meta = _lookup_meta(meta_by_name, source_name, source_stem, fname)
                if user_meta:
                    stub.update(user_meta)
                files_meta_batch.append(stub)
            elif files_meta is not None and (file_offset + idx) < len(files_meta):
                files_meta_batch.append({**stub, **(files_meta[file_offset + idx] or {})})
            else:
                files_meta_batch.append(stub)

        return file_contents, files_meta_batch

    def _refresh_keep_keys(self, batch: List[str], chunks_dir: str) -> List[str]:
        """
        Complete key set (chunk basenames WITHOUT extension, e.g. ``report_part1``) of every
        document in *batch*, covering ALL of its parts, including parts the packer placed in
        other batches.

        A large document is split over several upload batches and ``refresh_docs`` deletes the
        server-side parts that are not part of the new version. If each batch only described
        its own chunks, batch N would delete what batch N-1 had just written (observed: growing
        a document left only its last part). Sent as ``keep_keys`` with every refresh batch,
        the server prunes against the full new version, so the outcome is the same whatever the
        batch order, size or concurrency.

        All chunk files of a document are on disk before its first batch is built (stale ones
        were purged once up front by ``_purge_chunks_for_refresh``), so the directory is the
        source of truth in both sequential and streaming mode.
        """
        stems = set()
        for fname in batch:
            parsed = VersionedChunkName.parse(fname)
            stems.add(parsed.stem if parsed else Path(fname).stem)
        keys = {Path(f).stem for f in batch}          # always include what is being sent
        for stem in stems:
            keys.update(p.stem for p in _chunk_files_for_stem(Path(chunks_dir), stem))
        return sorted(keys)

    def _purge_chunks_for_refresh(self, files: List[str], base_path: str) -> None:
        """
        Delete the on-disk chunks of every source in *files* ONCE, before
        extraction, so ``refresh_docs`` always re-extracts current content.

        Doing this up front (instead of per batch, as before) keeps the batch
        plan consistent with what is on disk: if a source now produces fewer
        or more chunks than last time, batches are computed from the fresh
        chunk set rather than from stale names, and a source spanning several
        batches is no longer re-extracted (and OCR'd) once per batch.

        Matching is exact (``{stem}_part<digits>.txt``) so refreshing ``a``
        never deletes the chunks of a different source such as ``a_partner``.
        """
        chunks_dir = Path(base_path) / "chunks"
        if not chunks_dir.exists():
            return
        purged = 0
        for fname in files:
            for old_chunk in _chunk_files_for_stem(chunks_dir, Path(fname).stem):
                try:
                    old_chunk.unlink()
                    purged += 1
                except Exception as exc:
                    logger.warning("Could not delete chunk %s: %s", old_chunk.name, exc)
        logger.info("[refresh] Purged %d stale chunk(s) for %d source file(s)", purged, len(files))

    @staticmethod
    def _build_run_result(
        mode: str,
        run_id: str,
        total_batches: int,
        start_batch: int,
        end_batch: int,
        ok_count: int,
        fail_count: int,
        batch_outputs: List[Dict],
        parallel_batches: int = 1,
    ) -> Dict[str, Any]:
        """
        Build the standard return dict for a completed batch run.

        All public upload methods return this structure so callers can
        inspect outcomes uniformly regardless of processing mode.
        """
        result = {
            "mode":                   mode,
            "run_id":                 run_id,
            "total_batches":          total_batches,
            "start_batch":            start_batch,
            "end_batch":              end_batch,
            "successful_batches":     ok_count,
            "failed_batches":         fail_count,
            "failed_batch_nums":      [
                b["batch_number"] for b in batch_outputs
                if not b["success"]
            ],
            "batches":                sorted(batch_outputs, key=lambda x: x["batch_number"]),
        }
        if parallel_batches > 1:
            result["parallel_batches"] = parallel_batches
        return result

    # ── Internal: direct upload ───────────────────────────────────────────────

    def _direct_upload(
        self,
        operation: str,
        user_id: str,
        vector_lake_description: str,
        files_name: List[str],
        files_data: List[str],
        intelligent_segmentation: bool,
        session_id: Optional[str],
        batch_num: int = 1,
        files_meta: FilesMetaArg = None,
    ) -> Dict[str, Any]:
        """
        Send a single, pre-assembled batch to *operation* without touching disk.

        The caller supplies both filenames and content directly.  No chunking,
        no sidecar writing, no progress bar.  Used as the implementation of
        ``run_insert_path_direct`` and as the fast path in ``add_documents``
        and ``refresh_documents`` when ``files_name``/``files_data`` are given.

        Parameters
        ----------
        operation:
            Endpoint key (e.g. ``"insert_docs"``).
        user_id:
            Caller identity forwarded to the server.
        vector_lake_description:
            Namespace / lake identifier.
        files_name:
            Ordered list of filenames (basenames extracted automatically).
        files_data:
            Ordered list of file contents.  Must be the same length as
            ``files_name``.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        batch_num:
            Batch index used for log correlation (default 1).
        files_meta:
            Optional per-file metadata. Accepts either:
              - a **list**, positionally aligned with *files_name* (used
                as-is, no merging with the auto {filename, extension, timestamp} stub —
                include those keys yourself if you need them); or
              - a **dict** keyed by filename (basename or as given in
                *files_name*), which is merged on top of the auto-generated
                ``{"filename", "extension", "timestamp"}`` stub for each file.
            ``None`` auto-generates ``{filename, extension, timestamp}`` stubs for
            every file.
        """
        if len(files_name) != len(files_data):
            return ValidationError(
                "files_name and files_data must have the same length"
            ).to_response()

        meta_by_name = files_meta if isinstance(files_meta, dict) else None
        # One timestamp for this direct-upload call — shared across every
        # file in files_name/files_data.
        call_timestamp = _utcnow_iso()

        # Normalise names to the same chunk convention path mode uses
        # ({stem}_part1.txt), so a document has an identical server-side name
        # whichever way it was uploaded. Direct content is never split, so
        # it is always part 1. The original basename is kept for the
        # `extension` field and for dict-metadata lookup.
        original_bases = [os.path.basename(n) for n in files_name]
        _bad = _part_suffix_error(original_bases) or _name_clash_error(original_bases)
        if _bad:
            return _bad
        chunk_names = [VersionedChunkName.build(b, part=1).filename for b in original_bases]

        def _stub(i: int) -> Dict[str, Any]:
            return {
                "filename":  chunk_names[i],
                "extension": Path(original_bases[i]).suffix.lstrip(".").lower(),
                "timestamp": call_timestamp,
            }

        if meta_by_name is not None:
            resolved_meta = []
            for i, n in enumerate(files_name):
                base = original_bases[i]
                stub = _stub(i)
                user_meta = _lookup_meta(
                    meta_by_name, base, Path(base).stem, n, chunk_names[i],
                )
                if user_meta:
                    stub.update(user_meta)
                    stub["filename"] = chunk_names[i]  # never let user meta desync from payload
                resolved_meta.append(stub)
        elif files_meta is not None:
            # Positional list: merge the caller's fields onto the default stub (like the dict shape), and force
            # `filename` to the normalised chunk name so meta and files_name agree.
            resolved_meta = []
            for i in range(len(files_name)):
                entry = {**_stub(i), **(files_meta[i] or {})} if i < len(files_meta) else _stub(i)
                entry["filename"] = chunk_names[i]
                resolved_meta.append(entry)
        else:
            resolved_meta = [_stub(i) for i in range(len(files_name))]

        payload = {
            "session_id":               session_id,
            "user_id":                  user_id,
            "vector_lake_description":  vector_lake_description,
            "files_name":               chunk_names,
            "files_data":               files_data,
            "files_meta":               resolved_meta,
            "intelligent_segmentation": intelligent_segmentation,
        }
        if operation in self._UPLOAD_OPS:
            # fresh id per call: a transport retry of THIS call is idempotent, a second call appends
            payload["upload_id"] = _uuid_mod.uuid4().hex
            payload["manifest"] = {
                VersionedChunkName.parse(n).stem: {
                    "total_parts": 1,
                    "hash": (_h := hashlib.md5(str(d).encode("utf-8", "ignore")).hexdigest()),
                    "source_hash": _h,
                }
                for n, d in zip(chunk_names, files_data)
            }
        return self._make_request(
            self.config.endpoints[operation], payload, operation, batch_num=batch_num,
        )

    # ── Internal: mode dispatcher ─────────────────────────────────────────────

    def _dispatch(
        self,
        operation: str,
        user_id: str,
        vector_lake_description: str,
        processing_mode: ProcessingMode,
        start_from_batch: int,
        end_batch: Optional[int],
        intelligent_segmentation: bool,
        session_id: Optional[str],
        files: Optional[List[str]],
        files_meta: FilesMetaArg,
        grand_total: Optional[int] = None,
        on_batch_success=None,
        resume: bool = False,
        max_concurrent_batches: Optional[int] = None,
        batch_delay: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Route a path-based upload to the correct processing implementation.

        ``"sequential"`` calls :meth:`_process_files_in_batches`.
        ``"streaming"``  calls :meth:`_process_files_streaming`.

        Parameters
        ----------
        operation:
            Endpoint key.
        processing_mode:
            ``"sequential"`` or ``"streaming"``.
        grand_total:
            Pre-computed grand total for the progress display.  Computed on
            demand when ``None``.  Ignored in ``"streaming"`` mode.
        resume:
            Forwarded to whichever processing implementation runs. Skips
            source files already recorded as completed in the operation/lake
            checkpoint — works the same way in both modes.
        max_concurrent_batches:
            (``"streaming"`` only) Maximum number of minibatch uploads in
            flight at once. ``None`` falls back to
            ``Config.streaming_max_concurrent_batches``. Ignored in
            ``"sequential"`` mode.
        batch_delay:
            Seconds to sleep between consecutive batch/minibatch
            *submissions*. ``None`` keeps each implementation's own default
            (1.0s sequential, 0.5s streaming). Worth lowering explicitly when
            raising ``max_concurrent_batches`` above 1 — the submission
            delay applies regardless of concurrency, so a delay larger than
            actual request latency will throttle submissions before
            concurrency ever has a chance to help.
        """
        # Reject reserved '_part<N>' names before ANYTHING touches the files —
        # _compute_grand_total() below extracts (and OCRs) when no chunks exist.
        _candidates = files if files is not None else [
            f for f in os.listdir(self.config.vector_lake_path)
            if os.path.isfile(os.path.join(self.config.vector_lake_path, f))
            and self._file_processor.is_supported(f)
        ]
        _bad = (_part_suffix_error([clean_filename(f) for f in _candidates])
                or _name_clash_error(_candidates))
        if _bad:
            return _bad
        if operation in self._UPLOAD_OPS:
            self._apply_server_limits()

        if processing_mode == "streaming":
            streaming_kwargs: Dict[str, Any] = {}
            if batch_delay is not None:
                streaming_kwargs["batch_delay"] = batch_delay
            return self._process_files_streaming(
                operation, user_id, vector_lake_description,
                intelligent_segmentation, session_id, files,
                files_meta=files_meta,
                on_batch_success=on_batch_success,
                resume=resume,
                max_concurrent_batches=max_concurrent_batches,
                **streaming_kwargs,
            )

        if processing_mode not in ("sequential", "streaming"):
            return {
                "success": False,
                "error":   "InvalidModeError",
                "message": f"processing_mode must be 'sequential' or 'streaming', got {processing_mode!r}.",
            }

        if grand_total is None:
            grand_total = self._compute_grand_total(self.config.vector_lake_path)

        sequential_kwargs: Dict[str, Any] = {}
        if batch_delay is not None:
            sequential_kwargs["batch_delay"] = batch_delay
        return self._process_files_in_batches(
            operation, user_id, vector_lake_description,
            start_from_batch, end_batch,
            intelligent_segmentation, session_id, files,
            grand_total_batches=grand_total,
            files_meta=files_meta,
            resume=resume,
            on_batch_success=on_batch_success,
            **sequential_kwargs,
        )

    # ── Public: upload ────────────────────────────────────────────────────────

    def add_documents(
        self,
        user_id: str,
        vector_lake_description: str,
        start_from_batch: int = 1,
        end_batch: Optional[int] = None,
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files: Optional[List[str]] = None,
        files_name: Optional[List[str]] = None,
        files_data: Optional[List[str]] = None,
        files_meta: FilesMetaArg = None,
        processing_mode: ProcessingMode = "sequential",
        on_batch_success=None,
        resume: bool = False,
        max_concurrent_batches: Optional[int] = None,
        batch_delay: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Add **new** documents to the index.

        Two calling conventions are supported:

        **Path mode** (default)
            The SDK reads source files from ``config.vector_lake_path``,
            produces chunked ``.txt`` files on disk, and uploads them in
            batches.  Use *resume=True* to pick back up after an interrupted
            run — see below.

        **Direct mode** (when *files_name* and *files_data* are provided)
            The caller supplies filenames and content directly.  No disk I/O,
            no chunking, no progress bar.  Useful for programmatic pipelines
            where content is already in memory. *resume* has no effect here
            — there's nothing to check a checkpoint against.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        start_from_batch:
            (Path mode, sequential only) Resume from this 1-based batch
            number. Requires knowing the batch number yourself — prefer
            *resume* for automatic, crash-safe resume that also works in
            streaming mode.
        end_batch:
            (Path mode) Stop after this 1-based batch number.  ``None`` means
            process all remaining batches.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        files:
            (Path mode) Explicit list of source filenames to process.  When
            ``None`` every supported file in ``config.vector_lake_path`` is
            used.
        files_name:
            (Direct mode) Ordered list of filenames.
        files_data:
            (Direct mode) Ordered list of file contents (plain text or
            base-64).  Must match *files_name* in length.
        files_meta:
            Custom per-file metadata to send to the server, merged into the
            request's ``files_meta`` payload. Two shapes are accepted:

              - **dict**, keyed by original filename, e.g.::

                    files_meta={
                        "report.pdf": {"department": "finance", "year": 2026},
                        "notes.txt":  {"author": "alice"},
                    }

                This is the recommended shape for **path mode**: each chunk's
                real source file is resolved automatically (regardless of
                chunk-splitting or batch interleaving order) and your dict
                entry is merged on top of the auto-generated
                ``{"filename", "extension", "timestamp"}`` stub. Files you don't mention
                just get the default stub.

              - **list**, positionally aligned to files/chunks (legacy).
                Reliable in **direct mode** (you control the exact
                files_name/files_data order) but fragile in path mode.

            ``None`` (default) sends only the auto-generated
            ``{"filename", "extension", "timestamp"}`` stub for every file.
        processing_mode:
            ``"sequential"`` (default) — chunk all files first, then upload
            one batch at a time.
            ``"streaming"`` — begin uploading as soon as the first minibatch
            of chunks is ready; overlaps extraction with HTTP calls.
        resume:
            (Path mode) If ``True``, skip source files already recorded as
            completed in this operation/lake's checkpoint file — written
            incrementally after every batch/minibatch in **both**
            processing modes. If a run is interrupted (Ctrl+C, crash, killed
            terminal), just call again with the same *files*/*processing_mode*
            and ``resume=True``; it picks up automatically from the last
            completed batch, no batch number needed. Works the same way for
            ``"sequential"`` and ``"streaming"``.
        max_concurrent_batches:
            (Path mode, ``"streaming"`` only) Maximum number of minibatch
            uploads allowed to be in flight at once. ``None`` (default) falls
            back to ``Config.streaming_max_concurrent_batches`` (``1`` unless
            configured, i.e. one upload at a time). Ignored in
            ``"sequential"`` mode and in direct mode.
        batch_delay:
            (Path mode) Seconds to sleep between consecutive batch/minibatch
            *submissions*. ``None`` keeps the default (1.0s sequential, 0.5s
            streaming). If you raise *max_concurrent_batches*, consider
            lowering this too — it throttles submissions regardless of
            concurrency, so a delay larger than actual request latency can
            prevent concurrency from having any effect.

        Returns
        -------
        dict
            Run summary on success, or a structured error dict on failure.

        Examples
        --------
        # Path mode — sequential (default)
        client.add_documents(user_id="u1", vector_lake_description="my_lake")

        # Path mode — streaming
        client.add_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            processing_mode="streaming",
        )

        # Resume an interrupted streaming run — same call, resume=True
        client.add_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            processing_mode="streaming",
            resume=True,
        )

        # Path mode with custom metadata, keyed by filename
        client.add_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            files=["report.pdf", "notes.txt"],
            files_meta={
                "report.pdf": {"department": "finance", "year": 2026},
                "notes.txt":  {"author": "alice"},
            },
        )

        # Direct mode
        client.add_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            files_name=["report.txt"],
            files_data=["Full text content here …"],
        )
        """
        try:
            if files_name is not None and files_data is not None:
                logger.info("ADD_DOCUMENTS direct mode | files=%d", len(files_name))
                result = self._direct_upload(
                    "add_docs", user_id, vector_lake_description,
                    files_name, files_data, intelligent_segmentation, session_id,
                    files_meta=files_meta,
                )
                status = "done" if not result.get("error") else result.get("message", result.get("error"))
                logger.info("ADD_DOCUMENTS direct %s", status)
                return result

            return self._dispatch(
                "add_docs", user_id, vector_lake_description,
                processing_mode, start_from_batch, end_batch,
                intelligent_segmentation, session_id, files, files_meta,
                on_batch_success=on_batch_success,
                resume=resume,
                max_concurrent_batches=max_concurrent_batches,
                batch_delay=batch_delay,
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def refresh_documents(
        self,
        user_id: str,
        vector_lake_description: str,
        start_from_batch: int = 1,
        end_batch: Optional[int] = None,
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files: Optional[List[str]] = None,
        files_name: Optional[List[str]] = None,
        files_data: Optional[List[str]] = None,
        files_meta: FilesMetaArg = None,
        processing_mode: ProcessingMode = "sequential",
        on_batch_success=None,
        resume: bool = False,
        max_concurrent_batches: Optional[int] = None,
        batch_delay: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Refresh (update) **existing** documents in the index.

        Stale on-disk chunks are automatically purged and regenerated from the
        current source files before uploading.  Both path mode and direct mode
        are supported (see :meth:`add_documents` for the distinction).

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        start_from_batch:
            (Path mode, sequential only) Resume from this 1-based batch
            number. Prefer *resume* for automatic, crash-safe resume that
            also works in streaming mode.
        end_batch:
            (Path mode) Stop after this 1-based batch number.  ``None`` means
            process all remaining batches.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        files:
            (Path mode) Explicit list of source filenames to refresh.  When
            ``None`` every supported file in ``config.vector_lake_path`` is
            used.
        files_name:
            (Direct mode) Ordered list of filenames.
        files_data:
            (Direct mode) Ordered list of file contents.  Must match
            *files_name* in length.
        files_meta:
            Custom per-file metadata — see :meth:`add_documents` for the
            accepted shapes (dict keyed by filename, recommended for path
            mode; positional list for direct mode).
        processing_mode:
            ``"sequential"`` (default) or ``"streaming"``.
        resume:
            (Path mode) See :meth:`add_documents` — same checkpoint-based
            resume, works identically here for both processing modes.

        Returns
        -------
        dict
            Run summary on success, or a structured error dict on failure.

        Examples
        --------
        # Path mode — sequential
        client.refresh_documents(user_id="u1", vector_lake_description="my_lake")

        # Direct mode — supply updated content inline
        client.refresh_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            files_name=["report.txt"],
            files_data=["Updated content …"],
        )
        """
        try:
            if files_name is not None and files_data is not None:
                logger.info("REFRESH_DOCUMENTS direct mode | files=%d", len(files_name))
                result = self._direct_upload(
                    "refresh_docs", user_id, vector_lake_description,
                    files_name, files_data, intelligent_segmentation, session_id,
                    files_meta=files_meta,
                )
                status = "done" if not result.get("error") else result.get("message", result.get("error"))
                logger.info("REFRESH_DOCUMENTS direct %s", status)
                return result

            return self._dispatch(
                "refresh_docs", user_id, vector_lake_description,
                processing_mode, start_from_batch, end_batch,
                intelligent_segmentation, session_id, files, files_meta,
                on_batch_success=on_batch_success,
                resume=resume,
                max_concurrent_batches=max_concurrent_batches,
                batch_delay=batch_delay,
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def delete_documents(
        self,
        user_id: str,
        vector_lake_description: str,
        files_name: List[str],
        session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Remove one or more documents from the index.

        Calls the ``delete_docs`` endpoint with a JSON payload that identifies
        the documents to remove.  No local chunking or batching is required —
        the operation is a lightweight metadata call.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        files_name:
            Whole document names, with or without extension (``report.pdf`` or ``report``); a known file
            extension is removed before sending, because documents are stored under their name without it.
            At least one entry is required. A part name such as
            ``report_part2`` is rejected with a ``ValidationError`` before
            anything is sent (the node also refuses it: HTTP 400
            ``PART_NAME_NOT_ALLOWED``).
        session_id:
            Optional session correlation token.

        Returns
        -------
        dict
            Server response on success, or a structured error dict on failure.

        Raises (as response dicts)
        --------------------------
        ``ValidationError``
            If *files_name* is empty or holds a part name.
        ``APIError``
            If the server returns HTTP 4xx / 5xx.

        Examples
        --------
        client.delete_documents(
            user_id="u1",
            vector_lake_description="my_lake",
            files_name=["report.pdf", "notes.txt"],
        )
        """
        try:
            if not files_name:
                return ValidationError(
                    "files_name must contain at least one filename."
                ).to_response()
            parts = sorted({os.path.basename(n) for n in files_name
                            if _TRAILING_PART_RE.search(Path(os.path.basename(n)).stem)})
            if parts:
                return ValidationError(
                    "delete takes whole document names, not part names (use the name "
                    f"without _part<N>): {', '.join(parts[:10])}"
                    + (f" … (+{len(parts) - 10} more)" if len(parts) > 10 else "")
                ).to_response()

            logger.info("DELETE_DOCUMENTS | files=%d  %s", len(files_name), files_name)
    
            payload: Dict[str, Any] = {
                "session_id":              session_id,
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "files_name":              [_document_name(n, self.config.allowed_extensions) for n in files_name],
            }
            result = self._make_request(
                self.config.endpoints["delete_docs"], payload, "delete_docs"
            )
            status = "done" if not result.get("error") else result.get("message", result.get("error"))
            logger.info("DELETE_DOCUMENTS %s", status)
            if not result.get("error") and self.config.vector_lake_path:
                changed = _forget_completed(str(Path(self.config.vector_lake_path) / "chunks"),
                                            vector_lake_description, files_name)
                if changed:
                    logger.info("DELETE_DOCUMENTS removed from resume checkpoint(s): %s", ", ".join(changed))
            return result

        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    # ── Public: insert ────────────────────────────────────────────────────────

    def run_insert_path(
        self,
        user_id: str,
        vector_lake_description: str,
        start_from_batch: int = 1,
        end_batch: Optional[int] = None,
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files: Optional[List[str]] = None,
        files_meta: FilesMetaArg = None,
        processing_mode: ProcessingMode = "sequential",
        on_batch_success=None,
        max_concurrent_batches: Optional[int] = None,
        batch_delay: Optional[float] = None,
        resume: bool = False,
    ) -> Dict[str, Any]:
        """
        Insert documents into the index by reading source files from disk.

        Reads from ``config.vector_lake_path``, produces chunked ``.txt`` files,
        and calls the ``insert_docs`` endpoint.  Supports sequential and
        streaming processing modes.

        Use this method when your source files are already placed in the
        configured upload folder and you want the SDK to handle chunking.  For
        fully in-memory content use :meth:`run_insert_path_direct` instead.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        start_from_batch:
            Resume from this 1-based batch number (inclusive).
        end_batch:
            Stop after this 1-based batch number (inclusive).  ``None`` means
            process all remaining batches.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.
        session_id:
            Optional session correlation token.
        files:
            Explicit list of source filenames to insert.  When ``None`` every
            supported file in ``config.vector_lake_path`` is used.
        files_meta:
            Custom per-file metadata — see :meth:`add_documents` for the
            accepted shapes (dict keyed by filename, recommended; positional
            list also supported).
        processing_mode:
            ``"sequential"`` (default) — chunk all files first, then upload
            one batch at a time.
            ``"streaming"`` — begin uploading as soon as the first minibatch
            of chunks is ready.
            Note: ``"streaming"`` does not support resume via *start_from_batch*
            / *end_batch*; use ``"sequential"`` if you need checkpoint/resume.
        max_concurrent_batches:
            (``"streaming"`` only) Maximum number of minibatch uploads
            allowed to be in flight at once. ``None`` (default) falls back to
            ``Config.streaming_max_concurrent_batches``. Ignored in
            ``"sequential"`` mode.

        Returns
        -------
        dict
            Run summary on success, or a structured error dict on failure.

        Examples
        --------
        # Sequential (default)
        client.run_insert_path(user_id="u1", vector_lake_description="my_lake")

        # Streaming
        client.run_insert_path(
            user_id="u1",
            vector_lake_description="my_lake",
            processing_mode="streaming",
        )
        """
        try:
            return self._dispatch(
                "insert_docs", user_id, vector_lake_description,
                processing_mode, start_from_batch, end_batch,
                intelligent_segmentation, session_id, files, files_meta,
                on_batch_success=on_batch_success,
                resume=resume,
                max_concurrent_batches=max_concurrent_batches,
                batch_delay=batch_delay,
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def run_insert_path_direct(
        self,
        user_id: str,
        vector_lake_description: str,
        files_name: List[str],
        files_data: List[str],
        intelligent_segmentation: bool = True,
        session_id: Optional[str] = None,
        files_meta: FilesMetaArg = None,
    ) -> Dict[str, Any]:
        """
        Insert documents into the index using caller-supplied content.

        Unlike :meth:`run_insert_path`, this method bypasses all disk I/O.
        The caller provides filenames and their text content directly.  A
        single API call is made with no batching or progress bar.

        Use this method when content is already available in memory (e.g. text
        extracted from a database, API response, or in-process pipeline).

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        files_name:
            Ordered list of filenames.  Basenames are extracted automatically.
        files_data:
            Ordered list of file contents (plain text or base-64 strings).
            Must be the same length as *files_name*.
        intelligent_segmentation:
            Whether the server should apply intelligent chunking.  Defaults to
            ``True``.
        session_id:
            Optional session correlation token.
        files_meta:
            Custom per-file metadata. Accepts a dict keyed by filename
            (merged onto the auto-generated ``{filename, extension, timestamp}`` stub)
            or a positional list matching *files_name* (used as-is). When
            omitted the SDK auto-generates ``{filename, extension, timestamp}`` stubs.

        Returns
        -------
        dict
            Server response on success, or a structured error dict on failure.

        Raises (as response dicts)
        --------------------------
        ``ValidationError``
            If *files_name* or *files_data* are empty, or if their lengths
            differ.
        ``APIError``
            If the server returns HTTP 4xx / 5xx.

        Examples
        --------
        client.run_insert_path_direct(
            user_id="u1",
            vector_lake_description="my_lake",
            files_name=["appendix.txt"],
            files_data=["Section A content …"],
        )

        # With explicit metadata, keyed by filename
        client.run_insert_path_direct(
            user_id="u1",
            vector_lake_description="my_lake",
            files_name=["report.pdf"],
            files_data=[extracted_text],
            files_meta={"report.pdf": {"author": "Alice"}},
        )
        """
        try:
            if not files_name or not files_data:
                return ValidationError(
                    "files_name and files_data must each contain at least one entry."
                ).to_response()

            logger.info("INSERT_DOCUMENTS direct mode | files=%d  %s", len(files_name), files_name)
            result = self._direct_upload(
                "insert_docs", user_id, vector_lake_description,
                files_name, files_data, intelligent_segmentation, session_id,
                files_meta=files_meta,
            )
            status = "done" if not result.get("error") else result.get("message", result.get("error"))
            logger.info("INSERT_DOCUMENTS direct %s", status)
            return result

        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    # ── Public: query ─────────────────────────────────────────────────────────

    def get_matching_docs(
        self,
        query: str,
        user_id: str,
        vector_lake_description: str,
        pattern: str = "static",
        session_id: Optional[str] = None,
        hybrid_filter: bool = False,
        search_type: Optional[str] = None,
        top_docs: int = 10,
        files_name: Optional[List[str]] = None,
        files_data: Optional[List[str]] = None,
        with_data: bool = False,
        allow_partial: bool = False,
    ) -> Dict[str, Any]:
        """
        Retrieve the top semantically matching documents for *query*.

        Supports static (pre-indexed) search and optional hybrid (keyword
        filter + semantic) search; see *search_type*.

        Parameters
        ----------
        query:
            Natural-language search query.
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        pattern:
            ``"static"`` (default) — search against the persistent index.
            ``"dynamic"`` — set automatically when *files_name* / *files_data*
            are provided (inline documents). Not implemented on the node yet:
            it answers from the stored documents, and a warning is logged.
        session_id:
            Optional session correlation token.
        hybrid_filter:
            When ``True``, activates the hybrid keyword + vector filter.
            **Required** when *search_type* is set. *query* must then be VQL
            (``select top k where query is "..." contains {...}``); plain
            text is rejected with a ``ValidationError`` before anything is sent.
        search_type:
            ``"flat"`` — the keyword filter and a semantic search over all
            documents run side by side and are merged: documents in both
            first, then filter matches only, then semantic matches only.
            ``"flat_filter"`` — the keyword filter selects the documents;
            semantic search runs only on those and ranks them.
            ``None`` (default) — the node's default (``"flat"``).
        top_docs:
            Maximum number of documents to return.  Defaults to ``10``.
        files_name:
            (Dynamic mode) Ordered list of filenames to search against.
        files_data:
            (Dynamic mode) Ordered list of file contents.  Must match
            *files_name* in length.
        with_data:
            When ``True``, the response includes the raw chunk text alongside
            match metadata.
        allow_partial:
            Through the controller: when a shard of the namespace does not
            answer, the controller refuses the request (HTTP 429
            ``PARTIAL_RESULTS``, retried automatically) unless this is
            ``True``; then the shards that answered are returned, marked
            ``"partial": True`` with the failed shards under ``"skipped"``.

        Returns
        -------
        dict
            Server response with ranked matching documents, or a structured
            error dict on failure.

        Raises (as response dicts)
        --------------------------
        ``InvalidSearchTypeError``
            If *search_type* is not ``None``, ``"flat"``, or ``"flat_filter"``.
        ``ValidationError``
            If *search_type* is set but *hybrid_filter* is ``False``, if
            *hybrid_filter* is ``True`` and *query* is not VQL (does not start
            with ``select``), or if *files_name* / *files_data* have
            mismatched lengths.

        Examples
        --------
        # Simple semantic search
        client.get_matching_docs(
            query="quarterly revenue breakdown",
            user_id="u1",
            vector_lake_description="finance_lake",
        )

        # Hybrid filtered search
        client.get_matching_docs(
            query="revenue",
            user_id="u1",
            vector_lake_description="finance_lake",
            hybrid_filter=True,
            search_type="flat_filter",
            top_docs=5,
        )
        """
        try:
            if search_type is not None and search_type not in _VALID_SEARCH_TYPES:
                return InvalidSearchTypeError(search_type).to_response()

            if search_type is not None and not hybrid_filter:
                return ValidationError(
                    f"hybrid_filter=True is required when search_type={search_type!r}."
                ).to_response()

            if hybrid_filter and not str(query or "").strip().lower().startswith("select"):
                return ValidationError(
                    "hybrid_filter=True needs a VQL query "
                    '(select top k where query is "..." contains {...}); '
                    "with Index.query pass filters=[...] and it is built for you."
                ).to_response()

            endpoint_key = (
                "top_matching_docs_with_data" if with_data else "top_matching_docs"
            )

            payload: Dict[str, Any] = {
                "session_id":              session_id,
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "query":                   query,
                "hybrid_filter":           hybrid_filter,
                "top_docs":                top_docs,
                "pattern":                 pattern,
            }

            if search_type is not None:
                payload["search_type"] = search_type
            if allow_partial:
                payload["allow_partial"] = True

            if files_name and files_data:
                if len(files_name) != len(files_data):
                    return ValidationError(
                        "files_name and files_data must have the same length"
                    ).to_response()
                payload.update({
                    "files_name": [os.path.basename(n) for n in files_name],
                    "files_data": files_data,
                    "pattern":    "dynamic",
                })
                logger.warning(
                    "inline documents are not searched by the node yet: the answer for %r "
                    "comes from the stored documents of %s, not from the %d documents sent",
                    query, vector_lake_description, len(files_name),
                )

            return self._make_request(
                self.config.endpoints[endpoint_key], payload, endpoint_key
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    # ── Public: info ──────────────────────────────────────────────────────────

    def health_check(
        self,
        user_id: str,
        vector_lake_description: str,
        session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Ping the server and return its health status.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        session_id:
            Optional session correlation token.

        Returns
        -------
        dict
            ``{"status": "ok", "message": "...", "timestamp": "..."}`` on
            success, or a structured error dict on failure.

        Examples
        --------
        result = client.health_check(user_id="u1", vector_lake_description="my_lake")
        print(result["status"])
        """
        try:
            payload = {
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "session_id":              session_id,
            }
            return self._make_request(self.config.endpoints["health"], payload, "health")
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def get_namespace_details(
        self,
        user_id: str,
        vector_lake_description: Optional[str] = None,
        session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Retrieve metadata for all namespaces belonging to *user_id*.

        When *vector_lake_description* is supplied the response is narrowed to
        that single namespace.

        Parameters
        ----------
        user_id:
            Caller identity whose namespaces are queried.
        vector_lake_description:
            Optional namespace filter.
        session_id:
            Optional session correlation token.

        Returns
        -------
        dict
            Namespace metadata list on success, or a structured error dict on
            failure.

        Examples
        --------
        client.get_namespace_details(user_id="u1")
        client.get_namespace_details(user_id="u1", vector_lake_description="my_lake")
        """
        try:
            payload: Dict[str, Any] = {"user_id": user_id, "session_id": session_id}
            if vector_lake_description:
                payload["vector_lake_description"] = vector_lake_description
            return self._make_request(
                self.config.endpoints["get_namespace_details_by_userid"],
                payload, "get_namespace_details",
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def get_docs_information(
        self,
        user_id: str,
        vector_lake_description: str,
        session_id: Optional[str] = None,
        keyword: Optional[str] = None,
        threshold: int = 70,
        allow_partial: bool = False,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Retrieve metadata and indexing information for documents in a namespace.
        *limit*: how many documents the node lists (its default is 20; a file split into parts counts one per part).

        Optionally filters by *keyword*: a case-insensitive substring match on
        the document name. ``report`` matches ``report_part1``, ``report_part2``
        and any other name containing it; ``report_part2`` matches only that
        part. A short keyword can also match unrelated names.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        session_id:
            Optional session correlation token.
        keyword:
            Optional substring filter on document names (case-insensitive).
        threshold:
            Accepted for backward compatibility; the server ignores it
            (matching is a plain substring test). Defaults to ``70``.
        allow_partial:
            Through the controller: when a shard of the namespace does not
            answer, the controller refuses the request (HTTP 429
            ``PARTIAL_RESULTS``, retried automatically) unless this is
            ``True``; then the shards that answered are returned, marked
            ``"partial": True`` with the failed shards under ``"skipped"``.

        Returns
        -------
        dict
            Document information list on success, or a structured error dict
            on failure.

        Examples
        --------
        # All documents
        client.get_docs_information(user_id="u1", vector_lake_description="my_lake")

        # Filtered by keyword
        client.get_docs_information(
            user_id="u1",
            vector_lake_description="my_lake",
            keyword="quarterly",
            threshold=80,
        )
        """
        try:
            payload: Dict[str, Any] = {
                "session_id":              session_id,
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "threshold":               threshold,
            }
            if keyword:
                payload["keyword"] = keyword
            if allow_partial:
                payload["allow_partial"] = True
            if limit:
                payload["limit"] = int(limit)
            return self._make_request(
                self.config.endpoints["get_docs_information"], payload, "get_docs_information"
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def scan(
        self,
        user_id: str,
        vector_lake_description: str,
        keyword: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        count_only: bool = False,
        session_id: Optional[str] = None,
        allow_partial: bool = False,
        from_files: Optional[List[str]] = None,
        describe: bool = False,
        semantic: Optional[str] = None,
        min_sim: Optional[float] = None,
        columns: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        One page of the exact rows that satisfy a CONTAINS filter (``POST /scan``).

        *columns* keeps only those columns in each returned row (the filter still sees the whole row); a node older than
        this option ignores it and returns every column.

        *semantic* is a question in plain words: every returned row then carries ``_sim``, the cosine between the
        question and the row's chunk, computed exactly for every row the filter selects (no top-k cut-off).
        *min_sim* drops rows whose ``_sim`` is lower (it needs *semantic*).

        *keyword* is a filter such as ``"{dept:Sales} and {income:[5000 TO 10000]}"``. The reply content holds
        ``rows``, ``matched_rows``, ``next_cursor`` (pass it back as *cursor* for the next page; ``None`` when
        done), ``complete`` and the ``typed`` columns the node indexes. With *count_only* no rows are returned and
        ``matched_rows`` is the exact count. Needs the node to run with ``TYPED_INDEX=1`` for typed atoms.
        """
        try:
            payload = {
                "session_id":              session_id,
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "keyword":                 keyword,
                "limit":                   limit,
                "cursor":                  cursor,
                "count_only":              bool(count_only),
            }
            if from_files:
                payload["from_files"] = list(from_files)
            if describe:
                payload["describe"] = True
            if semantic is not None:
                payload["semantic"] = semantic
            if min_sim is not None:
                payload["min_sim"] = float(min_sim)
            if columns:
                payload["columns"] = [str(c) for c in columns]
            if allow_partial:
                payload["allow_partial"] = True
            return self._make_request(self.config.endpoints["scan"], payload, "scan")
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}

    def full_corpus_search(
        self,
        user_id: str,
        vector_lake_description: str,
        keyword: str,
        session_id: Optional[str] = None,
        top_docs: int = 10,
        allow_partial: bool = False,
    ) -> Dict[str, Any]:
        """
        Perform a full-text keyword search across the entire indexed corpus.

        Unlike :meth:`get_matching_docs` (which uses vector similarity), this
        method performs a traditional keyword scan over all indexed document
        text.  Useful for exact-match lookups, compliance searches, or when
        semantic search returns noisy results for specific terms.

        Parameters
        ----------
        user_id:
            Caller identity forwarded verbatim to the server.
        vector_lake_description:
            Namespace / lake identifier.
        keyword:
            Search term or phrase to scan for.
        session_id:
            Optional session correlation token.
        top_docs:
            Maximum number of matching documents to return.  Defaults to ``10``.
        allow_partial:
            Through the controller: when a shard of the namespace does not
            answer, the controller refuses the request (HTTP 429
            ``PARTIAL_RESULTS``, retried automatically) unless this is
            ``True``; then the shards that answered are returned, marked
            ``"partial": True`` with the failed shards under ``"skipped"``.

        Returns
        -------
        dict
            Ranked keyword-match results on success, or a structured error dict
            on failure.

        Examples
        --------
        client.full_corpus_search(
            user_id="u1",
            vector_lake_description="my_lake",
            keyword="GDPR",
            top_docs=5,
        )
        """
        try:
            payload = {
                "session_id":              session_id,
                "user_id":                 user_id,
                "vector_lake_description": vector_lake_description,
                "keyword":                 keyword,
                "top_docs":                top_docs,
            }
            if allow_partial:
                payload["allow_partial"] = True
            return self._make_request(
                self.config.endpoints["full_corpus_search"], payload, "full_corpus_search"
            )
        except VectorLakeError as exc:
            return exc.to_response()
        except Exception as exc:
            return {"success": False, "error": type(exc).__name__, "message": str(exc)}