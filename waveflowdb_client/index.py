"""
index.py — Idiomatic, Pinecone/Chroma-style façade over VectorLakeClient.

Most vector DB SDKs (Pinecone, Chroma, Qdrant, Weaviate, ...) converge on the
same two-object shape:

    client = SomeDB(api_key=...)
    index  = client.Index("my-index")     # or .collection(...)
    index.add(...) / .upsert(...)
    index.query(...)
    index.delete(...)

This module gives VectorLake that same shape. It is a thin wrapper — every
method here is a direct pass-through to :class:`~waveflowdb_client.client.VectorLakeClient`
(exposed as ``VectorLake().raw``). Nothing here talks to the network itself,
so it inherits all retry, batching, chunking, and OCR behaviour of the
underlying client for free.

Nothing about the lower-level API changes or is removed — this is purely an
additive convenience layer. Reach for :class:`VectorLakeClient` directly if
you need checkpoint/resume (`start_from_batch`/`end_batch`), streaming
ingestion, or cloud-OCR configuration beyond what's exposed here.
"""
from __future__ import annotations

import logging
import re
from typing import Any, Dict, List, Optional, Union
from .utils import clean_filename
from .client import VectorLakeClient, FilesMetaArg
from .config import Config

logger = logging.getLogger(__name__)

# SELECT followed by what only a VQL query has: a query meant as VQL even when it does not parse
# Text starting with SELECT that is clearly meant as VQL (TOP, FROM, WHERE QUERY or CONTAINS {), so a mistake in it is
# refused here with its position; other text starting with "select" ("select the cheapest plan") is a question.
_VQL_INTENT = re.compile(r"\s*select\s+(top\b|from\s|where\s+query\b|contains\s*\{)|.*\bwhere\s+query\s+is\b|.*\bcontains\s*\{",
                         re.I | re.S)


def _vql_quote(text: str) -> str:
    """The text as the inside of a VQL "..." question (the node reads \\" and \\\\ inside quotes)."""
    return str(text).replace("\\", "\\\\").replace('"', '\\"')



class Index:
    """
    A handle to a single namespace ("vector lake"), bound to a caller identity.

    Don't construct this directly — get one from :meth:`VectorLake.Index`.
    Every method operates on documents within this one namespace, the way
    a Pinecone ``Index`` or Chroma ``Collection`` scopes operations to one
    collection.
    """

    def __init__(self, raw_client: VectorLakeClient, name: str, user_id: Optional[str] = None):
        self._client = raw_client
        self.name = name
        self.user_id = user_id

    def __repr__(self) -> str:
        return f"Index(name={self.name!r}, user_id={self.user_id!r})"

    # ── Write ────────────────────────────────────────────────────────────

    def add(
        self,
        documents: Optional[List[str]] = None,
        ids: Optional[List[str]] = None,
        files: Optional[List[str]] = None,
        metadatas: FilesMetaArg = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Add documents to the index.

        Two ways to call it:

        In-memory text (Chroma-style)::

            index.add(documents=["full text of doc one", "..."], ids=["a.txt", "b.txt"])

        Local files (reads from ``config.vector_lake_path``, chunks, uploads)::

            index.add(files=["report.pdf", "notes.docx"])
            index.add()   # ingest everything under vector_lake_path

        Custom metadata (``metadatas``)
        --------------------------------
        Accepts two shapes, matching :class:`~waveflowdb_client.client.VectorLakeClient`'s
        ``files_meta`` (see ``FilesMetaArg``):

        - **dict**, keyed by original filename — the recommended shape when
          using *files* (path mode), since it's resolved per source file
          regardless of chunk-splitting/batch order::

              index.add(
                  files=["report.pdf", "notes.txt"],
                  metadatas={
                      "report.pdf": {"department": "finance", "year": 2026},
                      "notes.txt":  {"author": "alice"},
                  },
              )

        - **list**, positionally aligned with *documents*/*ids* — the
          original in-memory-mode behaviour, unchanged::

              index.add(
                  documents=["full text one", "full text two"],
                  ids=["a.txt", "b.txt"],
                  metadatas=[{"author": "alice"}, {"author": "bob"}],
              )

          A list is matched to *documents* by position and must be the same
          length as *documents* — it is not supported together with *files*
          (path mode requires the dict shape, since there's no fixed
          per-document ordering to align a list against).

        Any extra keyword (``processing_mode="streaming"``,
        ``intelligent_segmentation=False``, ...) is forwarded to
        :meth:`VectorLakeClient.add_documents`.
        """
        if documents is not None:
            ids = ids or [f"doc_{i}.txt" for i in range(len(documents))]
            if len(ids) != len(documents):
                raise ValueError("ids and documents must be the same length")
            ids = [clean_filename(i) for i in ids]

            if isinstance(metadatas, list) and len(metadatas) != len(documents):
                raise ValueError("metadatas and documents must be the same length")

            return self._client.add_documents(
                user_id=self.user_id,
                vector_lake_description=self.name,
                files_name=ids,
                files_data=documents,
                files_meta=metadatas,
                **kwargs,
            )

        if isinstance(metadatas, list):
            raise ValueError(
                "metadatas must be a dict keyed by filename when using files= "
                "(path mode) — a positional list can't be reliably aligned to "
                "files once the SDK splits/interleaves them into chunks. "
                'Use e.g. metadatas={"report.pdf": {"author": "alice"}} instead.'
            )

        return self._client.add_documents(
            user_id=self.user_id,
            vector_lake_description=self.name,
            files=files,
            files_meta=metadatas,
            **kwargs,
        )

    # add_docs is idempotent on chunk name, so "upsert" is a safe alias for
    # callers coming from Pinecone/Qdrant who expect that name.
    upsert = add

    def update(
        self,
        documents: Optional[List[str]] = None,
        ids: Optional[List[str]] = None,
        files: Optional[List[str]] = None,
        metadatas: FilesMetaArg = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Re-index documents that already exist in this index (explicit refresh
        semantics — stale chunks are purged and regenerated server-side).
        Same calling convention as :meth:`add`, including the ``metadatas``
        dict-vs-list rules documented there.
        """
        if documents is not None:
            ids = ids or []
            if len(ids) != len(documents):
                raise ValueError("ids and documents must be the same length")
            ids = [clean_filename(i) for i in ids]

            if isinstance(metadatas, list) and len(metadatas) != len(documents):
                raise ValueError("metadatas and documents must be the same length")

            return self._client.refresh_documents(
                user_id=self.user_id,
                vector_lake_description=self.name,
                files_name=ids,
                files_data=documents,
                files_meta=metadatas,
                **kwargs,
            )

        if isinstance(metadatas, list):
            raise ValueError(
                "metadatas must be a dict keyed by filename when using files= "
                "(path mode) — a positional list can't be reliably aligned to "
                "files once the SDK splits/interleaves them into chunks. "
                'Use e.g. metadatas={"report.pdf": {"author": "alice"}} instead.'
            )

        return self._client.refresh_documents(
            user_id=self.user_id,
            vector_lake_description=self.name,
            files=files,
            files_meta=metadatas,
            **kwargs,
        )

    def insert(
        self,
        documents: Optional[List[str]] = None,
        ids: Optional[List[str]] = None,
        files: Optional[List[str]] = None,
        metadatas: FilesMetaArg = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Insert documents into the index (server-side ``insert_docs`` semantics —
        distinct from :meth:`add`; see :meth:`VectorLakeClient.run_insert_path`
        / :meth:`VectorLakeClient.run_insert_path_direct` for the underlying
        behaviour).

        Same calling convention as :meth:`add`:

        In-memory text (Chroma-style)::

            index.insert(documents=["full text of doc one", "..."], ids=["a.txt", "b.txt"])

        Local files (reads from ``config.vector_lake_path``, chunks, uploads)::

            index.insert(files=["report.pdf", "notes.docx"])
            index.insert()   # ingest everything under vector_lake_path

        ``metadatas`` follows the same dict-vs-list rules documented on
        :meth:`add`. Any extra keyword (``processing_mode="streaming"``,
        ``intelligent_segmentation=False``, ``start_from_batch``, ``end_batch``,
        ...) is forwarded to the underlying client method.

        Note: unlike :meth:`add`, in-memory mode here requires at least one
        document (there is no batching/progress-bar path for insert) — the
        underlying client raises a ``ValidationError`` response if
        *documents*/*ids* resolve to an empty list.
        """
        if documents is not None:
            ids = ids or [f"doc_{i}.txt" for i in range(len(documents))]
            if len(ids) != len(documents):
                raise ValueError("ids and documents must be the same length")
            ids = [clean_filename(i) for i in ids]

            if isinstance(metadatas, list) and len(metadatas) != len(documents):
                raise ValueError("metadatas and documents must be the same length")

            return self._client.run_insert_path_direct(
                user_id=self.user_id,
                vector_lake_description=self.name,
                files_name=ids,
                files_data=documents,
                files_meta=metadatas,
                **kwargs,
            )

        if isinstance(metadatas, list):
            raise ValueError(
                "metadatas must be a dict keyed by filename when using files= "
                "(path mode) — a positional list can't be reliably aligned to "
                "files once the SDK splits/interleaves them into chunks. "
                'Use e.g. metadatas={"report.pdf": {"author": "alice"}} instead.'
            )

        return self._client.run_insert_path(
            user_id=self.user_id,
            vector_lake_description=self.name,
            files=files,
            files_meta=metadatas,
            **kwargs,
        )

    def delete(self, ids: List[str]) -> Dict[str, Any]:
        """Remove whole documents by name, with or without extension (``faq.pdf`` or ``faq``); a known extension is
        removed before sending. A part name such as ``faq_part2`` is rejected with a ``ValidationError`` before anything is sent."""
        return self._client.delete_documents(
            user_id=self.user_id,
            vector_lake_description=self.name,
            files_name=ids,
        )

    def release(self, ids: List[str]) -> Dict[str, Any]:
        """Discard the unfinished upload of these documents, e.g. one left behind by a run that
        was stopped and whose ``chunks`` folder was deleted, so the documents are no longer
        reported busy. Only an upload that has been idle a few minutes is discarded (the server's
        STAGE_TAKEOVER_IDLE_SEC); stored, searchable documents are never touched.
        Returns ``{"aborted": [...], "refused": [...], "not_staged": [...]}``."""
        return self._client.release_documents(
            user_id=self.user_id,
            vector_lake_description=self.name,
            names=ids,
        )

    # ── Read ─────────────────────────────────────────────────────────────

    def query(
        self,
        query_text: str,
        top_k: int = 10,
        filter: bool = False,
        filters: Optional[List[str]] = None,
        search_type: Optional[str] = None,
        include_data: bool = True,
        documents: Optional[List[str]] = None,
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Search for the *top_k* documents matching *query_text*.

            results = index.query("refund policy", top_k=5)

        Two backend endpoints exist and this method picks between them for
        you via *include_data* (default ``True``):

        - ``top_matching_docs`` (``include_data=False``) — returns matched
          document metadata only.
        - ``top_matching_docs_with_data`` (``include_data=True``, the
          default here) — also returns the underlying chunk text alongside
          each match.

        Pass *documents* + *ids* to search inline text instead of the
        persisted index (the server's "dynamic" pattern). The node does not
        implement inline search yet: it answers from the namespace's stored
        documents, and the SDK logs a warning. More documents than the node's
        ``query_max_docs_per_request`` is rejected with HTTP 413.

        Search kinds
        ------------
        - ``filter=False`` (default) — semantic search: documents ranked by
          meaning across the namespace; documents below the node's
          similarity cut-off are left out. VQL with a ``from`` or
          ``contains`` clause is sent as ``filter=True`` instead (with
          *search_type*, ``flat_filter`` by default), because the node
          ignores both clauses without it; an INFO line is logged.
        - ``filter=True, search_type="flat_filter"`` (the default when
          ``filter=True``) — the ``contains {...}`` keyword filter selects
          the documents first, then semantic search runs only on those and
          ranks them. A document without a filter term is never returned.
        - ``filter=True, search_type="flat"`` — the keyword filter and a
          semantic search over the whole namespace run side by side and are
          merged: documents in both first, then filter matches only, then
          semantic matches only (with their own similarity score), up to
          *top_k*.

        Hybrid filtering needs VQL
        --------------------------
        With ``filter=True`` the node expects VQL with a ``select top k``
        clause. Pass *filters* and it is built for you:

            index.query("refund policy", top_k=5, filter=True, filters=["billing", "payments"])

        sends

            select top 5 where query is "refund policy" contains {billing or payments}

        Filter terms are matched like ``keyword_search``: a plain token or
        ``key:value``. ``filter=True`` with plain text and no *filters* is
        rejected with a ``ValidationError`` before anything is sent. VQL
        without a ``contains {...}`` clause filters nothing and behaves like
        semantic search.

        Incomplete answers (through the controller)
        -------------------------------------------
        A namespace spread over several shards is searched on all of them.
        If one does not answer, the controller refuses the request (HTTP 429
        ``PARTIAL_RESULTS``, naming the shards) and the SDK retries it. Pass
        ``allow_partial=True`` to get the shards that answered instead: the
        result then has ``"partial": True`` and the failed shards under
        ``"skipped"``, and a warning is logged.

        Raw VQL — full control (FROM clauses, multi-term filters, etc.)
        -------------------------------------------------------------------
        *filters* only builds a single ``contains {a or b}`` clause. For
        anything more expressive — a ``from`` clause, multiple conditions,
        VQL your server supports that this wrapper doesn't model — write the
        full VQL string yourself and pass it as *query_text*, leaving
        *filters* unset (``None`` or ``[]``):

            index.query(
                'select top 10 from support_docs where query is "refund policy" contains {billing or payments}',
                filter=True,
            )

        If *query_text* already looks like VQL (starts with ``select``),
        this method treats it as already-complete and passes it through
        as-is — *filters* is ignored for that call even if you also set it,
        to avoid nesting one VQL string inside another (which the server
        rejects with ``400: Only AND/OR allowed outside {} in CONTAINS``).
        A warning is logged if this happens so the ignored *filters* isn't
        a silent surprise.
        """
        q = query_text
        from . import vql as _vq
        looks_like_vql = False
        if _vq.is_vql(query_text):
            # Text starting with SELECT is VQL when it parses, or when it is clearly meant as VQL
            # (SELECT TOP n / FROM / WHERE QUERY / CONTAINS {) - then a mistake is refused here, with
            # the position, before any request. Anything else ("select the cheapest plan") is a question.
            from .exceptions import ValidationError as _VE
            try:
                parsed = _vq.validate(query_text, "hybrid" if filter else "search")
                looks_like_vql = True
            except _vq.VQLSyntaxError as e:
                if _VQL_INTENT.match(query_text):
                    raise _VE(f"invalid VQL: {e.pretty}") from None
            if looks_like_vql and not filter and (parsed.files or parsed.where):
                # Without hybrid_filter the node ignores FROM and CONTAINS and searches every file, so a
                # query naming files or terms would silently return others. Send it as a filtered search.
                logger.info(
                    "VQL has %s with filter=False; sending it with filter=True (search_type=%s) so the "
                    "node applies it. Pass filter=True to make this explicit.",
                    " and ".join(c for c, on in (("FROM", parsed.files), ("CONTAINS", parsed.where)) if on),
                    search_type or "flat_filter",
                )
                filter = True

        if looks_like_vql and filters:
            logger.warning(
                "query_text already looks like raw VQL (starts with 'select') "
                "— ignoring filters=%r to avoid nesting one VQL string inside "
                "another. Pass filters=None when writing VQL by hand, or drop "
                "the hand-written 'select ...' wrapper and pass plain query "
                "text instead.",
                filters,
            )
        elif filter and filters:
            filter_expr = " or ".join(filters)
            q = f'select top {top_k} where query is "{_vql_quote(query_text)}" contains {{{filter_expr}}}'
        elif not filter and not looks_like_vql and _vq.is_vql(query_text):
            # a plain question that happens to start with "select": the node would read it as VQL,
            # so send it as the question of a VQL query instead
            q = f'select top {top_k} where query is "{_vql_quote(query_text)}"'

        resolved_search_type = search_type
        if filter and resolved_search_type is None:
            resolved_search_type = "flat_filter"

        return self._client.get_matching_docs(
            query=q,
            user_id=self.user_id,
            vector_lake_description=self.name,
            top_docs=top_k,
            hybrid_filter=filter,
            search_type=resolved_search_type,
            with_data=include_data,
            files_name=ids,
            files_data=documents,
            **kwargs,
        )

    def keyword_search(self, keyword: str, top_k: int = 10, allow_partial: bool = False) -> Dict[str, Any]:
        """Full-text (non-semantic) keyword search across the whole index.
        *keyword* is a CONTAINS filter such as ``"{refund}"`` or ``"{refund} or {chargeback}"``; plain words with no
        braces, such as ``"refund"`` or ``"brake noise"``, are sent as one group, ``"{brake noise}"``.
        *allow_partial*: see ``query``."""
        if isinstance(keyword, str) and keyword.strip() and "{" not in keyword and "}" not in keyword:
            keyword = "{" + keyword.strip() + "}"
        return self._client.full_corpus_search(
            user_id=self.user_id,
            vector_lake_description=self.name,
            keyword=keyword,
            top_docs=top_k,
            allow_partial=allow_partial,
        )

    def scan(self, keyword: str, limit: Optional[int] = None, cursor: Optional[str] = None,
             count_only: bool = False, allow_partial: bool = False,
             from_files: Optional[List[str]] = None, semantic: Optional[str] = None,
             min_sim: Optional[float] = None, columns: Optional[List[str]] = None) -> Dict[str, Any]:
        """One page of the exact rows matching a CONTAINS filter, e.g. ``"{dept:Sales} and {income:[5000 TO 10000]}"``.
        See ``VectorLakeClient.scan``. *allow_partial*: see ``query``.

        *from_files* works like a SQL table name: ``["emp"]`` means the whole file ``emp`` and every part the node split
        it into (``emp_part1``, ``emp_part2`` ...); ``["emp_part2"]`` means only that part. Several names are a union.

        *semantic* (a question in plain words) adds ``_sim`` to every row: the cosine between the question and the
        row's chunk, computed for every row the filter selects. *min_sim* drops rows with a lower ``_sim``."""
        extra = {}                      # sent only when used, so a client without these options keeps working
        if semantic is not None:
            extra["semantic"] = semantic
        if min_sim is not None:
            extra["min_sim"] = min_sim
        if columns:
            extra["columns"] = list(columns)    # only these columns come back in each row
        return self._client.scan(
            user_id=self.user_id, vector_lake_description=self.name, keyword=keyword,
            limit=limit, cursor=cursor, count_only=count_only, allow_partial=allow_partial,
            from_files=from_files, **extra,
        )

    def typed_columns(self, file: Optional[str] = None) -> Dict[str, Any]:
        """The node's typed (column) index of this namespace, without reading any data:
        ``{"enabled": bool, "columns": {name: {"kind", "scale"}}, "skipped": {name: reason}, "files": {...}}``.
        ``columns`` is the merge over every file; ``files`` has one entry per uploaded file (the parts the node split
        it into share one schema): ``{"sales": {"columns": {...}, "skipped": {...}, "parts": 3}}``.

        *file* returns only that file, by its base name (a part name such as ``sales_part2`` works too):
        ``{"file": "sales", "columns": {...}, "skipped": {...}, "parts": 3}``; ``{"file": ..., "columns": {}, 
        "found": False}`` when the node has no typed schema for it (a text/PDF file, or a name that does not exist)."""
        res = self._client.scan(user_id=self.user_id, vector_lake_description=self.name, keyword="", describe=True)
        info = (self._scan_content(res).get("typed")) or {"enabled": False, "columns": {}}
        if file is None:
            return info
        import re as _re
        want = _re.sub(r"_part\d+$", "", _re.sub(r"\.(txt|csv|tsv|json|jsonl|ndjson|xlsx?|md)$", "", file, flags=_re.I), flags=_re.I)
        files = info.get("files") or {}
        hit = next((k for k in files if k.lower() == want.lower()), None)
        if hit is None:
            return {"file": want, "found": False, "enabled": info.get("enabled", False), "columns": {}, "skipped": {}, "parts": 0}
        return {"file": hit, "found": True, "enabled": info.get("enabled", True), **files[hit]}

    @staticmethod
    def _scan_content(res: Dict[str, Any]) -> Dict[str, Any]:
        content = (res.get("reply") or {}).get("content") if isinstance(res, dict) else None
        if not isinstance(content, dict):
            msg = (res or {}).get("message") if isinstance(res, dict) else None
            from .exceptions import SCAN_TOO_LARGE_TAG, ScanTooLargeError
            if SCAN_TOO_LARGE_TAG in str(msg or res):
                text = str(msg or res)
                raise ScanTooLargeError(text[text.index(SCAN_TOO_LARGE_TAG):])
            raise RuntimeError(f"scan failed: {msg or res}")
        return content

    def count(self, keyword: str, allow_partial: bool = False,
              from_files: Optional[List[str]] = None, semantic: Optional[str] = None,
              min_sim: Optional[float] = None) -> Dict[str, Any]:
        """Exact number of rows matching a CONTAINS filter: ``{"matched_rows": n, "complete": bool, ...}``.
        With *semantic* and *min_sim*: only the rows whose ``_sim`` (cosine to the question) is at least *min_sim*.

        *keyword* may also be a VQL query (``SELECT FROM emp CONTAINS {dept:Sales}``): its FROM and CONTAINS select the
        rows, and its question (WHERE QUERY IS "...") is used when *min_sim* is given.

        Raises ``ScanTooLargeError`` (a ``RuntimeError``) for ``SELECT FROM <table>`` with no CONTAINS filter when the
        table is larger than the node's SCAN_UNFILTERED_MAX_CHUNKS: add a filter, then count that."""
        from . import vql as _vql
        if _vql.is_vql(keyword):
            v = _vql.resolve(keyword)
            keyword, from_files = v.where, (from_files or v.files or None)
            if semantic is None and min_sim is not None:
                semantic = v.question
        out: Dict[str, Any] = {"matched_rows": 0, "complete": True}
        cursor = None
        while True:
            c = self._scan_content(self.scan(keyword, cursor=cursor, count_only=True,
                                             allow_partial=allow_partial, from_files=from_files,
                                             semantic=semantic, min_sim=min_sim))
            out["matched_rows"] += c["matched_rows"]
            out["complete"] = c["complete"]
            out["typed"] = c.get("typed")
            cursor = c.get("next_cursor")
            if cursor is None:
                return out

    def scan_all(self, keyword: str, max_rows: int = 200000, page_size: Optional[int] = None,
                 allow_partial: bool = False, from_files: Optional[List[str]] = None,
                 semantic: Optional[str] = None, min_sim: Optional[float] = None,
                 columns: Optional[List[str]] = None) -> Dict[str, Any]:
        """Every matching row, paging with the cursor until done or *max_rows* (*columns*: keep only these columns)
        (with *semantic*, each row also has ``_sim``; *min_sim* drops the rows below it). *keyword* may be a VQL query
        (see ``rows``):
        ``{"rows": [...], "matched_rows": n, "complete": bool, "truncated": bool, "typed": {...}, "warnings": [...]}``
        (``warnings``: the node's notes on the filter, e.g. a ``column:value`` on a column that is not typed, which is
        matched as words).
        ``complete`` is False when the node could not guarantee every row (see README); ``truncated`` when
        *max_rows* stopped the scan. ``typed`` holds ``enabled``, ``generation``, ``incomplete``, ``columns`` and
        ``skipped``; the schema of each file (``typed["files"]``) comes only from ``typed_columns()``."""
        from . import vql as _vql
        if _vql.is_vql(keyword):
            v = _vql.resolve(keyword)
            keyword, from_files = v.where, (from_files or v.files or None)
            if semantic is None:
                semantic = v.question
        rows: list = []
        cursor, complete, typed, warnings = None, True, None, []
        while True:
            # max_rows + 1: one row more than wanted tells "exactly max_rows" from "more", so the result is the same as
            # with the node's own page size; the node also reads it as "a preview of the table", not a full scan
            res = self.scan(keyword, limit=page_size or (max_rows + 1), cursor=cursor,
                            allow_partial=allow_partial, from_files=from_files,
                            semantic=semantic, min_sim=min_sim, columns=columns)
            c = self._scan_content(res)
            rows.extend(c["rows"])
            # `complete` on a page means "this page ends a full scan" (false on every page that has a next one),
            # so the verdict is the last page's; a sharded scan that lost a shard on an earlier page keeps saying so
            complete, typed = bool(c["complete"]), c.get("typed")
            # the node's notes on the filter, e.g. a column:value on a column that is not typed (matched as words)
            warnings += [w for w in (c.get("warnings") or []) if isinstance(w, str) and w not in warnings]
            cursor = c.get("next_cursor")
            if cursor is None:
                if len(rows) > max_rows:       # one big page can hold more than max_rows
                    return {"rows": rows[:max_rows], "matched_rows": max_rows, "complete": False,
                            "truncated": True, "typed": typed, "warnings": warnings}
                return {"rows": rows, "matched_rows": len(rows), "complete": complete, "truncated": False, "typed": typed,
                        "warnings": warnings}
            if len(rows) >= max_rows:
                return {"rows": rows[:max_rows], "matched_rows": min(len(rows), max_rows), "complete": False,
                        "truncated": True, "typed": typed, "warnings": warnings}

    def rows(self, vql: str, max_rows: int = 200000, allow_partial: bool = False,
             min_sim: Optional[float] = None) -> Dict[str, Any]:
        """Step 1 on its own: the exact rows a VQL query selects.

            index.rows('SELECT FROM autosales WHERE QUERY IS "damaged on delivery" CONTAINS {status:shipped}')

        FROM and CONTAINS choose the rows (exactly, all of them). The question, when there is one, adds ``_sim`` to every
        row (cosine of its chunk to the question); *min_sim* drops rows below it. TOP is ignored: nothing is capped by it.
        Returns ``{"rows": [...], "matched_rows", "complete", "truncated", "typed"}`` like ``scan_all``."""
        from . import vql as _vql
        _vql.resolve(vql)                                   # refuse a query that selects nothing, with a clear message
        return self.scan_all(vql, max_rows=max_rows, allow_partial=allow_partial, min_sim=min_sim)

    def sql(self, query: str, where: Optional[str] = None, max_scan_rows: int = 200000, max_rows: int = 5000,
            allow_incomplete: bool = False, allow_partial: bool = False,
            tables: Optional[Dict[str, Any]] = None, semantic: Optional[str] = None,
            min_sim: Optional[float] = None, vql: Optional[str] = None,
            columns: Optional[List[str]] = None) -> Dict[str, Any]:
        """Exact analytics: fetch the rows that satisfy the CONTAINS filter *where* (checked row by row on the node),
        load them as table ``t`` in an in-memory DuckDB and run one read-only SELECT, e.g.

            index.sql("SELECT department, AVG(monthlyincome) FROM t GROUP BY 1",
                      where="{attrition:Yes} and {monthlyincome:>=5000}")

        *columns* (or ``"columns"`` in a table spec) fetches only those columns from the node: less data to move when the SQL
        reads a few columns of a wide file. The filter still sees the whole row. Name every column the SQL uses.

        Joins: pass *tables* instead of *where*, one entry per table name used in the query. Each value is a CONTAINS
        filter string, or ``{"where": "...", "files": ["emp"]}`` (``files`` = the FROM clause: only rows of those
        files; a base name covers every part of a split file), and the query joins them in DuckDB:

            index.sql("SELECT d.name, AVG(e.monthlyincome) FROM emp e JOIN dept d ON e.deptid = d.id GROUP BY 1",
                      tables={"emp": {"files": ["emp"], "where": "{monthlyincome:>=3000}"},
                              "dept": {"files": ["dept"]}})

        Two steps, VQL first and SQL second: *vql* (or a VQL string as *where*, or as a value in *tables*) says which
        rows, the SQL says what to compute on them:

            index.sql("SELECT PRODUCT, SUM(SALES) FROM t GROUP BY 1 ORDER BY 2 DESC",
                      vql='SELECT FROM autosales CONTAINS {CUSTOMER NAME:"land of toys inc."}')

        FROM and CONTAINS choose the rows; the question (WHERE QUERY IS "...") becomes ``_sim`` when the SQL uses it.

        Meaning as a column: pass *semantic* (a question in plain words) and every row gets ``_sim``, the cosine
        between the question and the row's chunk, computed exactly for every row the filter selects. The SQL then
        decides what counts as relevant, and the threshold stays visible in the query:

            index.sql("SELECT COUNT(*), SUM(sales) FROM t WHERE _sim >= 0.45",
                      where="{customer_name:\"land of toys inc.\"}", semantic="damaged on delivery")

        *min_sim* drops rows below it on the node instead. A table in *tables* may carry its own ``"semantic"`` and
        ``"min_sim"``. ``_sim`` belongs to the chunk, so rows that share a chunk share a value.

        Returns ``{"columns", "rows", "row_count", "truncated", "scanned_rows", "complete", "typed", "warnings"}``. Raises
        ``RuntimeError`` when the scan is not complete (``allow_incomplete=True`` to accept it) and
        ``sql_wrapper.SQLError`` when the query is refused. Needs ``pip install duckdb sqlglot``."""
        from . import sql_wrapper
        if vql is not None:
            if where is not None:
                raise ValueError("pass vql or where, not both")
            where = vql
        if (where is None) == (tables is None):
            raise ValueError("pass exactly one of vql / where (one table, named t) or tables (several tables, for joins)")
        import re as _re
        from . import vql as _vql
        uses_sim = _re.search(r"(?<![\w])_sim(?![\w])", query) is not None
        sql_wrapper.guard_sql(query, tables=list(tables) if tables else None)
        specs = {"t": {"where": where}} if tables is None else {
            n: (s if isinstance(s, dict) else {"where": s}) for n, s in tables.items()}
        loaded: Dict[str, list] = {}
        empty_cols: Dict[str, list] = {}
        complete, typed, scanned, warnings = True, None, 0, []
        for name, spec in specs.items():
            sem = spec.get("semantic", semantic)
            msim = spec.get("min_sim", min_sim)
            w, files = spec.get("where") or "", spec.get("files")
            if _vql.is_vql(w):
                v = _vql.resolve(w)
                w, files = v.where, (files or v.files or None)
                if sem is None and (uses_sim or msim is not None):
                    sem = v.question                        # only costs an embedding when the SQL uses _sim or min_sim is set
            if uses_sim and sem is None:
                raise ValueError(f"the SQL uses _sim but table {name} has no question: add WHERE QUERY IS \"...\" to its VQL, "
                                 "or pass semantic=")
            got = self.scan_all(w, max_rows=max_scan_rows, allow_partial=allow_partial,
                                from_files=files, semantic=sem, min_sim=msim, columns=spec.get("columns", columns))
            if not got["complete"] and not allow_incomplete:
                raise RuntimeError(
                    f"the scan of table {name} is not complete (" + ("stopped at max_scan_rows" if got["truncated"]
                    else "the node reports an incomplete typed index or a scan limit") + "); raise the limit, rebuild "
                    "the typed index, or pass allow_incomplete=True")
            loaded[name] = got["rows"]
            if not got["rows"]:
                # a filter that matches nothing must still give the table its columns, or a join / select on them fails
                try:
                    probe = self.scan_all("", max_rows=1, allow_partial=True, from_files=files,
                                          columns=spec.get("columns", columns))["rows"]
                    if probe:
                        empty_cols[name] = list(probe[0].keys()) + (["_sim"] if sem is not None else [])
                except Exception:  # noqa: BLE001
                    pass
            complete, typed, scanned = complete and got["complete"], got["typed"], scanned + len(got["rows"])
            warnings += [w for w in got.get("warnings") or [] if w not in warnings]
        out = sql_wrapper.run(loaded["t"] if tables is None else [], query, max_rows=max_rows,
                              tables=None if tables is None else loaded, empty_columns=empty_cols)
        out.update(scanned_rows=scanned, complete=complete, typed=typed, warnings=warnings)
        return out

    def get(self, keyword: Optional[str] = None, threshold: int = 70, allow_partial: bool = False,
            limit: Optional[int] = None) -> Dict[str, Any]:
        """List documents currently stored in this index, optionally filtered.
        *allow_partial*: see ``query``. *limit*: how many to list (the node's default is 20; a file split into parts
        counts one per part)."""
        return self._client.get_docs_information(
            user_id=self.user_id,
            vector_lake_description=self.name,
            keyword=keyword,
            threshold=threshold,
            allow_partial=allow_partial,
            limit=limit,
        )

    def describe_index_stats(self) -> Dict[str, Any]:
        """Namespace-level metadata for this index (Pinecone-style name)."""
        return self._client.get_namespace_details(
            user_id=self.user_id,
            vector_lake_description=self.name,
        )


class VectorLake:
    """
    Top-level connection object — the entry point for the idiomatic API.

    Example
    -------
    from waveflowdb_client import VectorLake

    vl = VectorLake(api_key="...")      # the server reads the user from the api key
    index = vl.Index("support_docs")

    # a dev server (ENV=dev) has no key lookup: pass the email as well
    # vl = VectorLake(api_key="<project key>", user_id="demo@acme.com")

    index.add(files=["faq.pdf", "policy.docx"])
    results = index.query("refund policy", top_k=5)
    index.delete(ids=["faq.pdf"])

    Anything accepted by :class:`~waveflowdb_client.config.Config` (host, OCR
    settings, batching, ...) can be passed straight through as a kwarg here,
    or you can build a ``Config`` yourself and pass it as *config*.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        user_id: Optional[str] = None,
        config: Optional[Config] = None,
        **kwargs: Any,
    ):
        self._client = VectorLakeClient(config=config, api_key=api_key, **kwargs)
        self.user_id = user_id

    def Index(self, name: str, user_id: Optional[str] = None) -> Index:
        """
        Get a handle to a namespace. Namespaces are created implicitly the
        first time you ``add()``/``upsert()`` documents into them — there's
        no separate create-index call.
        """
        return Index(self._client, name, user_id or self.user_id)

    # lower-case alias for folks coming from Qdrant/Weaviate-style SDKs
    index = Index

    def list_indexes(self, user_id: Optional[str] = None) -> Dict[str, Any]:
        """List every namespace visible to the api key's user."""
        return self._client.get_namespace_details(user_id=user_id or self.user_id)

    def health(self) -> Dict[str, Any]:
        """Ping the server. Returns ``{"status": "ok", ...}`` when healthy."""
        return self._client.health_check(
            user_id=self.user_id,
            vector_lake_description="__health__",
        )

    @property
    def raw(self) -> VectorLakeClient:
        """
        Escape hatch to the full lower-level :class:`VectorLakeClient` —
        use this for streaming ingestion, checkpoint/resume, or anything
        else not exposed on :class:`Index`.
        """
        return self._client