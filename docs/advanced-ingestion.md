# Advanced ingestion

Use these options for large uploads and recovery. Set your key in `.env` and create the namespace as shown in [getting started](getting-started.md).
```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload", on_incomplete="keep")
index = vl.Index("sdk_examples")
result = index.add(files=["faq.txt"], processing_mode="streaming", resume=True)
print(result)
# {"failed_documents": [], "incomplete_documents": [], ...}
```
## Sequential and streaming

Choose streaming to start uploading while files are still being read.
```python
result = index.add(files=["faq.txt"], processing_mode="streaming", max_concurrent_batches=2)
print(result)
```

- Sequential mode is the default and extracts every file before uploading. Both modes support path-mode `resume=True`; more concurrent requests use more memory and server capacity.
- The default streaming concurrency is 1. See [configuration](configuration.md) and [11_streaming_and_resume.py](../examples/11_streaming_and_resume.py).

Use a callback to see which chunk names completed after a successful batch.
```python
def batch_done(chunk_names):
    print(chunk_names)

result = index.add(files=["faq.txt"], on_batch_success=batch_done)
print(result)
```

`on_batch_success` works in sequential and streaming mode. Documents completed by the end-of-run retry are reported again at the end.
## Failures and resume

Resume an interrupted upload with the same namespace, source folder, files and operation.
```python
result = index.add(files=["faq.txt"], processing_mode="streaming", resume=True)
print(result)
# {"failed_documents": [], "incomplete_documents": [], ...}
```

- Check `failed_documents`, `failure_reasons`, `incomplete_documents` and `recovered_parts`, plus extraction warnings. Unreadable files appear in `failed_documents` and logs say `nothing sent`.
- Keep the entire `upload/chunks/` folder: its checkpoint and run files let the SDK reuse the upload ID and ask the server which parts it has. Do not remove checkpoints during an active run.
- Finished documents are skipped even if their source changed; use `update` for those. A changed, unfinished document starts again.
- Failed parts are retried up to three rounds; busy documents and remaining unsent parts are also retried. Invalid parts are not retried. `on_incomplete="discard"` drops staged parts after final failure; `"keep"` retains them. Interrupted or batch-limited runs retain them.
- `resume=False` starts a new run and tries to discard the prior staged upload. Failed discards appear under `pending_discards` and are retried later.

If the run files are lost, release an idle unfinished upload without deleting the stored document.
```python
print(index.release(ids=["faq.txt"]))
# {"aborted": [...], "refused": [...], "not_staged": [...]} (possibly wrapped)
```

Active uploads are refused until idle long enough. Abandoned stages expire after 48 hours by default; self-hosted servers can change the expiry and release delay. See [delete and release](document-management.md#delete-and-release).
## Details

The SDK extracts files, splits them into parts, and uploads batches before completed documents become searchable.

| Stage | What to know |
| --- | --- |
| Discovery | `add()` finds supported files; `files=[...]` selects names. Source files are renamed on disk. Commas, reserved `_partN` names and names that identify the same document are refused. See [names](document-management.md#names-results-and-logs). |
| Extraction | PDF, DOCX, PPTX and images are extracted as text; scanned content needs OCR. Image OCR text is stored once in an `IMAGE_EXTRACT` block. CSV and XLSX split by rows with headers; multiple sheets or blocks are flattened. JSON arrays split by element, JSONL by line, and text by blank lines. |
| Large content | Long paragraphs split further at whitespace-only lines, line breaks, spaces, then inside words. Oversized CSV/XLSX rows split as text. Oversized JSONL lines and JSON elements fail the size check. Every JSONL line must be valid JSON. |
| Parts | Parts and source information are saved in `upload/chunks/`. The size uses `max_batch_size_mb`, capped by the server limit. Excess old parts are removed; streaming can reuse matching cached parts, while sequential mode rechecks sources. |
| Batches | Parts of different documents can be interleaved. Requests follow server size and file-count limits; the fallback file limit is 30. A manifest records the upload ID, part counts and hashes. |

A server can split parts further for search. To keep record-shaped text whole, use its configured delimiter (for example `--- New Entry ---`) before each record and separate records with blank lines. Without delimiter mode, rows can be split or merged; use delimiter-formatted `.txt` rather than JSONL when records must stay whole. See [document processing](document-processing.md).

These options apply to `add`, `update` and path-mode `insert`.

| Option | Default | Use |
| --- | --- | --- |
| `processing_mode` | `"sequential"` | Choose `"sequential"` or `"streaming"`. |
| `resume` | `False` | Continue a saved path-mode run. |
| `start_from_batch`, `end_batch` | `1`, `None` | Set 1-based batch boundaries. Use `resume` instead for recovery; manual boundaries are intended for sequential mode. |
| `on_batch_success` | `None` | Call a function with completed chunk names. |
| `max_concurrent_batches` | `None` | Override streaming concurrency from configuration. |
| `batch_delay` | `None` | Wait this many seconds between requests. |
| `intelligent_segmentation` | `True` | Ask the server to use intelligent segmentation. |
| `session_id` | `None` | Set an optional correlation token. |

Direct in-memory insert accepts only `intelligent_segmentation` and `session_id` from this list and sends one request. Direct add and update do not use path-mode chunking or resume. See [API reference](api-reference.md).

Documents normally become visible only after all parts arrive; self-hosted servers can change this setting. `add` skips identical content, keeps an unchanged source with different chunking, and conflicts on different content. `update` keeps the old version searchable until replacement completes and rejects unknown names. `insert` appends parts, with numbering fixed by its first batch. Retrying the same staged upload ID is safe, but an insert with an unknown network outcome is not automatically retried because it could append twice.

A full store can reject uploads with HTTP 507. Delete unneeded documents; if even deletion fails with `STORE_FULL`, a self-hosted administrator must increase store size and restart, while hosted users should contact their service administrator. Every HTTP request has an `X-Request-ID`, reused for retries; save it and the error message for support. An earlier failed batch count can remain nonzero after a successful retry. See [troubleshooting](troubleshooting.md).
