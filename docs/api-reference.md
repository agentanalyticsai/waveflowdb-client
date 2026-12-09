# Python API reference

Use this page to find method signatures and examples. Install `pip install waveflowdb-client` with Python 3.9 or later.

Create an API key and the `sdk_examples` namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) first. `Index` selects an existing namespace; it does not create one.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()  # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")
print(vl.health())  # {"status_code": 200, "message": "Health check successful", ...}
```

Most methods return dictionaries, including errors such as `{"success": False, "error": "ValidationError", "message": "..."}`. Each request has a `request_id`. Some invalid input and scan or SQL failures raise exceptions instead. `user_id` is needed only on development servers.

## VectorLake

Use `VectorLake` to connect and select a namespace.

| Method or property | What it does | Example |
|---|---|---|
| `VectorLake(api_key=None, user_id=None, config=None, **kwargs)` | Connect using a key, `Config`, or settings. Invalid settings can raise `ConfigError`. | `vl = VectorLake()` |
| `Index(name, user_id=None)` | Return an index handle. `index` is an alias. | `index = vl.Index("sdk_examples")` |
| `list_indexes(user_id=None)` | List namespaces. | `print(vl.list_indexes())` |
| `health()` | Check the server. | `print(vl.health())` |
| `raw` | Access the low-level client. | `raw = vl.raw` |

## Index

Use an index to upload, search, and manage documents.

```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
result = index.add(files=["faq.pdf"])
print(result)
```

| Method | What it does | Example |
|---|---|---|
| `add(documents=None, ids=None, files=None, metadatas=None, **kwargs)` | Add files or text; `upsert` is an alias. With no files or documents, upload supported files from the configured folder. | `index.add(files=["faq.pdf"])` |
| `update(documents=None, ids=None, files=None, metadatas=None, **kwargs)` | Replace existing content. The old version remains searchable until the replacement completes. | `index.update(files=["faq.pdf"])` |
| `insert(documents=None, ids=None, files=None, metadatas=None, **kwargs)` | Append content without replacing existing parts. | `index.insert(documents=["more"], ids=["faq.txt"])` |
| `delete(ids)` | Delete whole documents; clears their local resume checkpoints. | `index.delete(ids=["faq.pdf"])` |
| `release(ids)` | Discard unfinished, idle uploads without deleting live documents. | `index.release(ids=["faq"])` |
| `query(query_text, top_k=10, filter=False, filters=None, search_type=None, include_data=True, documents=None, ids=None, **kwargs)` | Search by meaning, VQL, or hybrid filter. | `index.query("refund", filter=True, filters=["billing"])` |
| `keyword_search(keyword, top_k=10, allow_partial=False)` | Search for a keyword; braces are added automatically. | `index.keyword_search("refund")` |
| `get(keyword=None, threshold=70, allow_partial=False, limit=None)` | List documents, optionally using a fuzzy name filter. | `index.get(keyword="faq")` |
| `describe_index_stats()` | Get namespace details. | `index.describe_index_stats()` |
| `scan(keyword, limit=None, cursor=None, count_only=False, allow_partial=False, from_files=None, semantic=None, min_sim=None, columns=None)` | Read one page of matching rows. | `index.scan("{status:shipped}", from_files=["sales"])` |
| `count(keyword, allow_partial=False, from_files=None, semantic=None, min_sim=None)` | Count matching rows. | `index.count("SELECT FROM sales CONTAINS {status:shipped}")` |
| `scan_all(keyword, max_rows=200000, page_size=None, allow_partial=False, from_files=None, semantic=None, min_sim=None, columns=None)` | Collect matching rows up to a cap. | `index.scan_all("{status:shipped}", from_files=["sales"])` |
| `rows(vql, max_rows=200000, allow_partial=False, min_sim=None)` | Collect rows selected by VQL. | `index.rows("SELECT FROM sales")` |
| `typed_columns(file=None)` | Inspect columns available for typed filters. | `index.typed_columns(file="sales")` |
| `sql(query, where=None, max_scan_rows=200000, max_rows=5000, allow_incomplete=False, allow_partial=False, tables=None, semantic=None, min_sim=None, vql=None, columns=None)` | Run one read-only SQL SELECT; provide exactly one of `where`, `vql`, or `tables`. | `index.sql("SELECT COUNT(*) FROM t", vql="SELECT FROM sales")` |

- Names are stored in lower case; spaces and `< > : " / \ | ? *` become `_`. Commas are refused, as are names that differ only by case, spaces, accents, or extension. Path uploads rename source files on disk. `FROM` uses the stored name without its extension, ignoring case.
- When building a `files` list, skip folders: the SDK creates `upload/chunks/`. Unreadable files appear in `failed_documents` with nothing sent. Long prose paragraphs split automatically; oversized JSONL lines and JSON elements fail.

- A file upload returns a run summary with `batches`, `failed_documents`, `failure_reasons`, and `incomplete_documents`. Check both failure lists are empty; `success` appears only when a run failed or had nothing to do. Text uploads return the server reply; name conflicts are in `reply.docs.conflicts`.
- `add` skips identical content and reports a conflict for changed content under an existing name. Use `update` to replace it. Text and ID lists must align; file metadata is keyed by file name, while text metadata is an aligned list.
- Delete accepts names with or without a known extension. `faq.pdf` and `faq.csv` refer to the same document; part names such as `faq_part1.txt` are rejected. After deletion, `add(resume=True)` uploads the file again.
- `scan`, `scan_all`, `rows`, `count`, and `sql` read tabular CSV, XLSX, and JSON rows, not plain text documents or memories. `scan(limit=...)` is a page-size hint: follow `next_cursor` until it is `None`.
- Column headers are cleaned on upload: `CUSTOMER NAME` becomes `customer_name`. Use cleaned names in SQL and filters; a spaced name in a filter is not a column filter.
- Malformed VQL raises `ValidationError` before sending. Text containing `WHERE QUERY IS` or `CONTAINS {` is treated as VQL. `allow_partial=True` may return `partial: true` and skipped shards.

See [document management](document-management.md), [search](search-and-retrieval.md), [VQL](VQL_DOCUMENTATION.md), and [SQL](vql-and-sql.md).

## SQL wrapper

Use the SQL wrapper to query rows already in Python. Install `pip install "waveflowdb-client[sql]"` first.

```python
from waveflowdb_client import sql_wrapper

rows = [{"amount": 10}, {"amount": 20}]
result = sql_wrapper.run(rows, "SELECT SUM(amount) FROM t", timeout_s=60, memory_limit="6GB")
print(result)
```

| Method | What it does | Example |
|---|---|---|
| `run(rows, sql, max_rows=5000, timeout_s=10.0, memory_limit="2GB", tables=None, empty_columns=None)` | Run one read-only SELECT on rows in `t`, or named `tables`. Returns columns, rows, counts and timing. | `sql_wrapper.run(rows, "SELECT COUNT(*) FROM t")` |
| `guard_sql(sql, table="t", tables=None)` | Check SQL without running it; raises `SQLError` if refused. | `sql_wrapper.guard_sql("SELECT * FROM t")` |

`index.sql` has a 10-second and 2-GB limit. Use `sql_wrapper.run` to set larger limits; it does not check whether a scan was complete. `SQLError` is a `ValueError`.

## MemoryStore

Use a memory store to save and recall short notes. See the [memory guide](memory.md) for setup and consistency details.

```python
from waveflowdb_client import VectorLake
from waveflowdb_client.memory import MemoryStore

vl = VectorLake()
index = vl.Index("sdk_examples")
store = MemoryStore(index)
result = store.remember("Deploy Tuesday", project="ops")
print(result)
```

| Method | What it does | Example |
|---|---|---|
| `MemoryStore(index, api_key="", ledger=None, max_chars=8000, truncate=False, verify_tries=4, verify_delay=0.25, verify_cap=2.0, record_delimiter="", quiet=None)` | Create a store; pass the key for secret checks. | `store = MemoryStore(index)` |
| `remember(content, project="general", topic="", tags=None)` | Save a note. | `store.remember("Deploy Tuesday", project="ops")` |
| `recall(query, project="", topic="", limit=5, tag="")` | Search notes by meaning. | `store.recall("deploy", project="ops")` |
| `update(memory_id, content="", project="", topic="", tags=None)` | Replace text or labels. | `store.update(memory_id, content="Deploy Wednesday")` |
| `forget(memory_id)` | Delete and confirm absence. | `store.forget(memory_id)` |
| `list(project="", topic="", limit=20, tag="")` | List matching notes, newest first. | `store.list(project="ops")` |
| `read(memory_id, strict=False)` | Read a note or return `None`; strict mode refuses an incomplete read. | `store.read(memory_id, strict=True)` |
| `check_id(memory_id)` | Validate a memory ID. | `store.check_id(memory_id)` |

Writes are checked by reading them back; failures and unconfirmed outcomes raise `MemoryStoreError`. `FileLedger(path)` persists revisions and deletions in JSON (use one file per namespace); `ProcessLedger(scope="", revs=None, gone=None, lock=None)` keeps them in process. Both offer `rev(mid)`, `deleted()`, `saved(mid, rev)`, and `forgot(mid)`. Helpers `label(v)`, `contains(project="", topic="", tag="")`, `check_secret(text, api_key="")`, and `check_labels(project, topic, tags, api_key="")` normalize labels, build filters, or check for credentials; secret checks are heuristic.

## VQL module

Use VQL helpers to check a query before sending it.

```python
from waveflowdb_client import vql

result = vql.check("SELECT FROM sales", profile="rows")
print(result)  # None when valid
```

| Method | What it does | Example |
|---|---|---|
| `validate(text, profile="search")` | Return parsed VQL or raise `VQLSyntaxError`. | `vql.validate("SELECT FROM sales", profile="rows")` |
| `check(text, profile="search")` | Return `None` or error details. | `vql.check("SELECT FROM sales", profile="rows")` |
| `is_vql(text)` | Check whether text starts with `SELECT`. | `vql.is_vql("SELECT FROM sales")` |
| `parse(text)` | Parse VQL. | `vql.parse("SELECT FROM sales")` |
| `resolve(text)` | Parse VQL requiring files or a filter. | `vql.resolve("SELECT FROM sales")` |

Profiles are `search`, `hybrid`, and `rows`. Parsed `VQL` objects have `where`, `files`, `question`, and `top`. `VQLSyntaxError` is a `ValueError` with `message`, `pos`, `hint`, `pretty`, and `as_dict()`.

## Advanced

### Configuration

Use `Config` to set connection, upload, and extraction options. See [configuration](configuration.md) for environment variables and provider settings.

```python
from waveflowdb_client import Config, VectorLake

cfg = Config(max_batch_size_mb=0.5)
vl = VectorLake(config=cfg)
print(cfg.endpoints)
```

| Method or property | What it does | Example |
|---|---|---|
| `Config(api_key=None, host=None, service_port=None, timeout=None, max_retries=None, max_files_per_batch=None, max_batch_size_mb=None, split_ports=None, streaming_minibatch_files=None, streaming_minibatch_size_mb=None, extraction_workers=None, streaming_max_concurrent_batches=None, on_incomplete=None, vector_lake_path=None, log_dir=None, allowed_extensions=None, enable_ocr=None, ocr_lang=None, cloud_ocr_provider=None, cloud_ocr_strategy=None, cloud_ocr_threshold=None, aws_region=None, aws_textract_mode=None, aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None, aws_s3_bucket=None, gcp_vision_mode=None, gcp_credentials_json=None, gcp_language_hints=None, azure_endpoint=None, azure_api_key=None, azure_model_id=None, azure_include_tables=None, mathpix_app_id=None, mathpix_app_key=None, mathpix_output_format=None, llama_parse_api_key=None, llama_parse_result_type=None, llama_parse_language=None)` | Configure the client; invalid settings raise `ConfigError`. | `cfg = Config(max_batch_size_mb=0.5)` |
| `base_url_query`, `base_url_upload`, `endpoints` | Read query and upload URLs and endpoint paths. | `print(cfg.endpoints)` |

Path upload options include `processing_mode`, `resume`, `start_from_batch`, `end_batch`, `intelligent_segmentation`, `session_id`, `on_batch_success`, `max_concurrent_batches`, and `batch_delay`. The callback works in sequential and streaming mode. Resume needs the same namespace, files, and local chunks. `on_incomplete="keep"` retains failed stages; the default is `discard`. Check an insert with an unknown outcome before retrying. See [advanced ingestion](advanced-ingestion.md).

### VectorLakeClient

Use `vl.raw` for low-level calls. Its methods take the identity and namespace explicitly; prefer `Index` for normal use. See the [low-level example](../examples/14_low_level_client.py).

```python
from waveflowdb_client import VectorLake

vl = VectorLake()
raw = vl.raw
result = raw.get_namespace_details(None, "sdk_examples")
print(result)
```

| Method | What it does | Example |
|---|---|---|
| `VectorLakeClient(config=None, **kwargs)` | Create a low-level client. | `raw = vl.raw` |
| `add_documents(user_id, vector_lake_description, start_from_batch=1, end_batch=None, intelligent_segmentation=True, session_id=None, files=None, files_name=None, files_data=None, files_meta=None, processing_mode="sequential", on_batch_success=None, resume=False, max_concurrent_batches=None, batch_delay=None)` | Add path files or aligned names and text. | `raw.add_documents(None, "sdk_examples", files_name=["a.txt"], files_data=["hello"])` |
| `refresh_documents(user_id, vector_lake_description, start_from_batch=1, end_batch=None, intelligent_segmentation=True, session_id=None, files=None, files_name=None, files_data=None, files_meta=None, processing_mode="sequential", on_batch_success=None, resume=False, max_concurrent_batches=None, batch_delay=None)` | Replace existing content. | `raw.refresh_documents(None, "sdk_examples", files=["a.txt"])` |
| `run_insert_path(user_id, vector_lake_description, start_from_batch=1, end_batch=None, intelligent_segmentation=True, session_id=None, files=None, files_meta=None, processing_mode="sequential", on_batch_success=None, max_concurrent_batches=None, batch_delay=None, resume=False)` | Append path files. | `raw.run_insert_path(None, "sdk_examples", files=["a.txt"])` |
| `run_insert_path_direct(user_id, vector_lake_description, files_name, files_data, intelligent_segmentation=True, session_id=None, files_meta=None)` | Append aligned names and text. | `raw.run_insert_path_direct(None, "sdk_examples", ["a.txt"], ["more"])` |
| `delete_documents(user_id, vector_lake_description, files_name, session_id=None)` | Delete whole documents. | `raw.delete_documents(None, "sdk_examples", ["a.txt"])` |
| `release_documents(user_id, vector_lake_description, names)` | Release abandoned staged uploads. | `raw.release_documents(None, "sdk_examples", ["a.txt"])` |
| `abort_uploads(user_id, vector_lake_description, stems, upload_id, operation="add_docs", force=False)` | Abort a specific staged upload. | `raw.abort_uploads(None, "sdk_examples", ["a"], "upload-id")` |
| `get_matching_docs(query, user_id, vector_lake_description, pattern="static", session_id=None, hybrid_filter=False, search_type=None, top_docs=10, files_name=None, files_data=None, with_data=False, allow_partial=False)` | Search text or VQL. Inline dynamic search is not implemented on the node. | `raw.get_matching_docs("refund", None, "sdk_examples")` |
| `full_corpus_search(user_id, vector_lake_description, keyword, session_id=None, top_docs=10, allow_partial=False)` | Search by keyword. | `raw.full_corpus_search(None, "sdk_examples", "{refund}")` |
| `get_docs_information(user_id, vector_lake_description, session_id=None, keyword=None, threshold=70, allow_partial=False, limit=None)` | List documents. | `raw.get_docs_information(None, "sdk_examples")` |
| `get_namespace_details(user_id, vector_lake_description=None, session_id=None)` | Get one namespace or all namespaces. | `raw.get_namespace_details(None)` |
| `health_check(user_id, vector_lake_description, session_id=None)` | Check server health. | `raw.health_check(None, "sdk_examples")` |
| `scan(user_id, vector_lake_description, keyword, limit=None, cursor=None, count_only=False, session_id=None, allow_partial=False, from_files=None, describe=False, semantic=None, min_sim=None, columns=None)` | Read a row page or typed schema. | `raw.scan(None, "sdk_examples", "{refund}")` |

### Extraction and OCR

Use extraction helpers to read supported files. Install `waveflowdb-client[extract]`; local OCR also requires the Tesseract program. See [document processing](document-processing.md) and the [OCR example](../examples/10_ocr.py).

```python
from pathlib import Path
from waveflowdb_client import ExtractorFactory

result = ExtractorFactory.extract(Path("upload/faq.pdf"))
print(result.full_text)
```

| Method or class | What it does | Example |
|---|---|---|
| `strip_image_markers(text)` | Remove OCR marker delimiters, keeping text. | `strip_image_markers(text)` |
| `list_image_regions(text)` | List image sources, page numbers, methods, and OCR text. | `list_image_regions(text)` |
| `ExtractedContent(text, images_text=field(default_factory=list), metadata=field(default_factory=dict))` | Holds extracted content; `full_text` and `image_region_count` describe it. | `result.full_text` |
| `ExtractorFactory.get_extractor(file_path, **kwargs)` | Select an extractor. | `ExtractorFactory.get_extractor(Path("upload/faq.pdf"))` |
| `ExtractorFactory.extract(file_path, **kwargs)` | Extract a file. | `ExtractorFactory.extract(Path("upload/faq.pdf"))` |
| `PDFExtractor(enable_ocr=True, ocr_lang="eng", ocr_dpi=300, min_text_threshold=50)` | Extract PDF text and images. | `PDFExtractor().extract(Path("upload/faq.pdf"))` |
| `DOCXExtractor(enable_ocr=True, ocr_lang="eng")` | Extract Word content. | `DOCXExtractor().extract(Path("upload/faq.docx"))` |
| `PPTXExtractor(enable_ocr=True, ocr_lang="eng")` | Extract PowerPoint content. | `PPTXExtractor().extract(Path("upload/slides.pptx"))` |
| `ImageFileExtractor(enable_ocr=True, ocr_lang="eng")` | Extract image text. | `ImageFileExtractor().extract(Path("upload/image.png"))` |
| `XLSXExtractor(enable_ocr=False, ocr_lang="eng", row_dilation=1, col_dilation=1, simple_mode=True)` | Extract spreadsheet content. | `XLSXExtractor().extract(Path("upload/sales.xlsx"))` |
| `flatten_workbook(path, row_dilation=1, col_dilation=1)` | Flatten workbook sheets to text. | `flatten_workbook("upload/sales.xlsx")` |
| `CloudOCRExtractor` | Abstract interface with `extract(path)` and `extract_text(path)`. | `extractor.extract(Path("upload/image.png"))` |
| `AWSTextractExtractor(region_name="us-east-1", mode="text", aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None, s3_bucket=None, poll_interval=5)` | AWS Textract. | `AWSTextractExtractor().extract(Path("upload/faq.pdf"))` |
| `GCPVisionExtractor(mode="document", credentials_json=None, credentials_dict=None, language_hints=None)` | Google Cloud Vision. | `GCPVisionExtractor().extract(Path("upload/image.png"))` |
| `AzureDocIntelligenceExtractor(endpoint=None, api_key=None, model_id="prebuilt-read", include_tables=True)` | Azure Document Intelligence. | `AzureDocIntelligenceExtractor().extract(Path("upload/faq.pdf"))` |
| `MathpixExtractor(app_id=None, app_key=None, output_format="markdown", poll_interval=3, max_wait=300)` | Mathpix extraction. | `MathpixExtractor().extract(Path("upload/faq.pdf"))` |
| `LlamaParseExtractor(api_key=None, result_type="markdown", language="en", poll_interval=3, max_wait=300, skip_diagonal_text=False, do_not_unroll_columns=False)` | LlamaParse extraction. | `LlamaParseExtractor().extract(Path("upload/faq.pdf"))` |
| `HybridExtractor(local_extractor, cloud_extractor=None, quality_threshold=100)` | Local extraction with cloud fallback. | `HybridExtractor(local_extractor).extract(Path("upload/faq.pdf"))` |
| `CloudOCRFactory.build(config)` | Build a configured cloud extractor, or return none when disabled. | `CloudOCRFactory.build(cfg)` |

Cloud OCR via `cloud_ocr_provider` is not active in 1.1.0: the setting is ignored and local extraction is used. Direct provider classes need credentials and their dependencies; AWS, GCP, and Azure have matching extras. Keep credentials secret and inspect OCR results. Image OCR text is stored once in an `IMAGE_EXTRACT` block.

### Models and errors

These optional value objects do not automatically replace response dictionaries.

| Class | What it holds | Example |
|---|---|---|
| `DocumentInfo(filename, content, size, modified_time=None)` | Document snapshot. | `DocumentInfo("a.txt", "hi", 2)` |
| `MatchingDocsResponse(status, query, response, with_data, session_id, user_id, timestamp)` | Search response fields. | `MatchingDocsResponse(...)` |
| `HealthResponse(status, message, timestamp, details=None)` | Health snapshot. | `HealthResponse(...)` |
| `BatchResult(batch_number, response, files_processed, success, error_message=None, processing_time=None)` | One batch outcome. | `BatchResult(...)` |
| `VersionedChunkName(stem, part, ext=".txt", version=1)` | Chunk name; version is not encoded. `parse(filename)` returns an object or `None`; `is_versioned(filename)` returns a bool. | `VersionedChunkName.build("a.pdf", 1).filename` |

`VectorLakeError` is the base for `ConfigError`, `ValidationError`, `FileProcessingError`, and `APIError`. `InvalidSearchTypeError` and `DocumentNotFoundError` derive from `ValidationError`; `UnsupportedFileTypeError` derives from `FileProcessingError`; `ThrottleError` derives from `APIError`. `ScanTooLargeError` derives from `RuntimeError`. `VectorLakeError.to_response()` returns an error dictionary; `APIError` carries HTTP status and response details, and `ThrottleError` also carries retry timing. See the [errors example](../examples/13_error_handling.py).
