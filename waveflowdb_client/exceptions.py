"""
exceptions.py — VectorLake SDK exception hierarchy.

"""


from __future__ import annotations

class VectorLakeError(Exception):
    """Base class for all SDK errors."""

    def to_response(self) -> dict:
        return {
            "success": False,
            "error": self.__class__.__name__,
            "message": str(self),
        }


class UploadCancelled(VectorLakeError):
    """Raised when the caller's optional ``client.cancel_check`` asks an upload to stop."""


# ── Configuration ─────────────────────────────────────────────────────────────

class ConfigError(VectorLakeError):
    """Raised when the SDK cannot be initialised due to bad config."""


# ── Validation ────────────────────────────────────────────────────────────────

class ValidationError(VectorLakeError):
    """Raised when caller-supplied arguments fail pre-flight checks."""


class InvalidSearchTypeError(ValidationError):
    """
    Raised when search_type is not one of the accepted values.

    Valid values
    ────────────
    "flat"        — the keyword filter and a semantic search over ALL documents
                    run side by side and are merged: in both first, then filter
                    matches only, then semantic matches only.
    "flat_filter" — the keyword filter selects the documents; semantic search
                    runs ONLY on those and ranks them.

    hybrid_filter (bool) is ALWAYS required alongside search_type.
    """
    VALID = ("flat", "flat_filter")

    def __init__(self, value: str):
        super().__init__(
            f"Invalid search_type={value!r}. "
            f"Must be one of: {', '.join(repr(v) for v in self.VALID)}"
        )
        self.value = value


# ── File handling ─────────────────────────────────────────────────────────────

class FileProcessingError(VectorLakeError):
    """Raised for any file I/O, encoding, or parsing failure."""


class UnsupportedFileTypeError(FileProcessingError):
    """Raised when a file extension is not in the allowed list."""

    def __init__(self, filename: str, allowed: list[str]):
        ext = filename.rsplit(".", 1)[-1] if "." in filename else "(none)"
        super().__init__(
            f"File '{filename}' has unsupported extension '.{ext}'. "
            f"Allowed: {', '.join(f'.{e}' for e in allowed)}"
        )
        self.filename = filename
        self.allowed = allowed


# ── Network ───────────────────────────────────────────────────────────────────

class APIError(VectorLakeError):
    """Raised when the server returns an HTTP error or network failure occurs."""

    def __init__(
        self,
        message: str,
        status_code: int | None = None,
        response_text: str | None = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text

    def to_response(self) -> dict:
        return {
            "success": False,
            "error": "APIError",
            "message": str(self),
            "status_code": self.status_code,
            "response_text": self.response_text,
        }


class ThrottleError(APIError):
    """HTTP 429 — server is rate-limiting the client."""

    def __init__(self, retry_after: int | None = None, message: str | None = None):
        super().__init__(message or "Request throttled (HTTP 429)", status_code=429)
        self.retry_after = retry_after


# ── Document mutation ─────────────────────────────────────────────────────────

class DocumentNotFoundError(ValidationError):
    """
    Raised when a filename supplied to delete_documents or insert_documents
    cannot be resolved to a known document in the index.
    """

    def __init__(self, filename: str):
        super().__init__(
            f"Document '{filename}' was not found in the index. "
            "Verify the filename and try again."
        )
        self.filename = filename


# Tag the node puts at the start of its message when it refuses an unfiltered FROM scan of a table that is too large.
SCAN_TOO_LARGE_TAG = "[SCAN_TOO_LARGE]"


class ScanTooLargeError(RuntimeError):
    """The node refused ``SELECT FROM <table>`` without a CONTAINS filter because the table is too large to read in one
    call (``count``, ``rows``, ``scan_all`` and ``sql`` all raise it). Add a CONTAINS filter to narrow the rows, then
    count, sum or fetch those. A ``RuntimeError``, so code that catches ``RuntimeError`` keeps working.

    ``chunks`` and ``limit`` are read from the node's message when it carries them (``None`` otherwise)."""

    def __init__(self, message: str):
        super().__init__(message)
        import re as _re
        m = _re.search(r"about ([\d,]+) chunks, more than the ([\d,]+)", message or "")
        self.chunks = int(m.group(1).replace(",", "")) if m else None
        self.limit = int(m.group(2).replace(",", "")) if m else None
