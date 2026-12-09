# Troubleshooting

Find your problem and try the suggested fix.

| Problem | Fix |
|---|---|
| Missing PDF, Office, image or SQL dependency | Install `pip install "waveflowdb-client[extract]"` for extraction or `pip install "waveflowdb-client[sql]"` for SQL. |
| Tesseract missing or scanned pages have no text | Install Tesseract and language data separately, add it to `PATH`, enable OCR and inspect `upload/chunks/`. See [document processing](document-processing.md). |
| Cloud OCR has no effect | Cloud OCR is not active in 1.1.0; the setting is ignored and local extraction is used. |
| 400 invalid request | Read the message and fix the input, such as a part name in `delete` or malformed hybrid search. |
| 401 unauthorized | Check `VECTOR_LAKE_API_KEY`, host and account. `user_id` is needed only on development servers. |
| 404 not found | Check the whole document name and server host. |
| 409 conflict or busy upload | Use `update` for changed content. Let an active upload finish; release an unfinished idle upload with `index.release(["faq.pdf"])`, subject to the server's idle threshold. |
| 413 request too large | Reduce the request size or document count. |
| 429 rate limit or `PARTIAL_RESULTS` | The SDK retries 429 responses. If it still fails, inspect the server reason; a shard may not have answered. |
| 500 or `WRITE_FAILED` | Read the cause and contact support if it persists. |
| 503 embedding service busy | No change was made. Retry later; a controller can relay this as 429 with `Retry-After`. |
| 507 store full | Delete unneeded documents. If delete also fails because storage is completely full, a self-hosted administrator must expand storage and restart first. |
| File not found | Put it in `upload` or your configured source folder. Pass its name to `files=` and check whether it was renamed. |
| `File not found, skipping: upload\chunks` | When building `files=`, include files only, not folders. The SDK creates `upload/chunks/` itself. |
| Upload finished but a document is missing or unchanged | Check `failed_documents`, `incomplete_documents` and `failure_reasons`. For `documents=`, check `reply.docs.conflicts`. `success` appears only when a file run failed or had nothing to do. See [checking uploads](document-management.md#check-that-an-upload-succeeded). |
| File could not be read or split | Nothing from it was sent; fix the file and upload again. Oversized prose splits automatically, but oversized JSONL lines and JSON elements fail. `resume=True` cannot finish a file that was never staged. |
| Changed content conflicts with `add` | Use `index.update(files=["faq.pdf"])` to replace it. |
| Deleted file is skipped by resume | `delete` clears its local checkpoint. If deletion happened outside this SDK or from another source folder, use `resume=False` or `update`. Resume also skips completed files that later changed; use `update`. |
| `delete` rejects `faq_part1.txt` | Delete the whole document with `index.delete(ids=["faq.pdf"])` or `index.delete(ids=["faq"])`. |
| Upload interrupted | Keep `chunks/` and resume with the same operation, namespace, files and source path. `on_incomplete="keep"` retains failed staged parts; the default `discard` removes them. See [advanced ingestion](advanced-ingestion.md). |
| Unexpected search matches | For strict hybrid filtering use `filter=True, search_type="flat_filter"`; `flat` can include semantic-only matches. Check your namespace, filters and [VQL](VQL_DOCUMENTATION.md). Inline `documents=` search is not implemented; queries search stored documents. |
| Incomplete scan or SQL result | Check `complete`, `truncated` and `warnings`. Narrow the filter, increase the row cap or retry after concurrent changes settle. `allow_incomplete=True` can give incomplete totals; semantic ranking is not an exhaustive count. |
| Column not found or spaced filter matches incorrectly | Headers are cleaned on upload: use `customer_name` instead of `CUSTOMER NAME` or `customer name`. A spaced name is not a column filter. See [column names](vql-and-sql.md#column-names-are-cleaned-on-upload). |
| Comma in a file name is refused | Rename the file without a comma and upload again. |
| Two names are treated as one document | Names differing only by case, spaces versus `_`, accents or extension identify the same document. Rename one. |
| `FROM` does not find a file | Use its stored name without extension, such as `sales_q1` for `Sales Q1.csv`. See [file names in FROM](VQL_DOCUMENTATION.md#file-names-in-from). |
| SQL runs longer than 10 seconds or runs out of memory | Narrow the selection, or fetch with `index.rows()` and use `sql_wrapper.run(rows, sql, timeout_s=60, memory_limit="6GB")`. `index.sql` has 10-second and 2-GB limits. |
| `scan(limit=N)` returns a different page size | `limit` is a hint. Follow `next_cursor` until `None`, or use `scan_all()`. |
| `ScanTooLargeError` | Add a selective `CONTAINS` filter; the unfiltered file exceeds the scan limit. |
| Range filter rejected | Check `index.typed_columns(file="your_file")` and use a typed numeric or date column, or filter in SQL. Quote multiword category values. |
| XLSX columns look wrong | Complex workbooks flatten differently from simple tables. Inspect the extracted text; see [document processing](document-processing.md). |

## Errors

Most methods return an error dictionary; some validation, exact-read and SQL operations raise exceptions.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")
result = index.query("refund policy")
print(result)  # On error: {"success": False, "error": "...", "message": "...", "request_id": "..."}
```

- Each HTTP request has an `X-Request-ID`; its retries use the same ID. Response dictionaries and warning/error logs include it. Upload failure reasons may include it too.
- `VectorLakeError` includes `ConfigError`, `ValidationError` (including `InvalidSearchTypeError` and `DocumentNotFoundError`), `FileProcessingError` (including `UnsupportedFileTypeError`), `APIError` (including `ThrottleError`) and `UploadCancelled` (importable from `waveflowdb_client.exceptions`).
- `ScanTooLargeError` is a separate `RuntimeError`; SQL `SQLError` and VQL `VQLSyntaxError` are `ValueError` types. Missing optional dependencies can raise `ImportError`.
- Logs `skipped_files.csv`, `api_errors.csv` and `performance.csv` go to `logs` by default; change it with `log_dir` or `VECTOR_LAKE_LOG_DIR`. Other messages use Python logging. Checkpoints and staged-run metadata are in `upload/chunks/` or your configured source folder.
- See the [error example](../examples/13_error_handling.py). For help, open an [issue](https://github.com/agentanalyticsai/waveflowdb-client/issues) with SDK and Python versions, a minimal sanitized example, status, request ID and redacted logs. Never share credentials or sensitive document contents.
