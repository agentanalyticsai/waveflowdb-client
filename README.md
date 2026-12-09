<div align="center">

# WaveflowDB Client

The official Python SDK for [WaveflowDB](https://db.agentanalytics.ai/)

[![PyPI](https://img.shields.io/pypi/v/waveflowdb-client)](https://pypi.org/project/waveflowdb-client/)
[![Docs](https://img.shields.io/badge/docs-GitHub-success)](https://github.com/agentanalyticsai/waveflowdb-client/tree/main/docs)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/LICENSE)

</div>

Upload documents and search them by meaning, keyword, or both. You can also count rows and run SQL on tabular data.

## Install

Install the SDK with Python 3.9 or later.

```bash
pip install waveflowdb-client
```

| Extra | Adds |
|---|---|
| `aws`, `gcp`, `azure` | Dependencies for the respective cloud OCR providers |

For example, install `pip install "waveflowdb-client[extract,sql]"`. Local OCR also requires the Tesseract program, installed separately. In 1.1.0, `cloud_ocr_provider` is ignored and local extraction is used instead.

## Quick start

Create an API key and a namespace named `sdk_examples` in the [WaveflowDB UI](https://db.agentanalytics.ai/). A namespace is a named collection of documents; `vl.Index(...)` selects it, but does not create it.

Put your key in a `.env` file in the folder where you run your script, and keep that file out of version control.

```dotenv
VECTOR_LAKE_API_KEY=your-api-key
```

Add a document and search it by meaning.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()  # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")

result = index.add(documents=["Refunds are available within 30 days."], ids=["refunds.txt"])
print(result)
result = index.query("How long do I have to ask for a refund?", top_k=3)
print(result)
```

## Upgrading from 1.0.x

- `user_id` is optional: the server identifies you from your API key.
- `index.delete()` takes whole document names (`"faq.pdf"` or `"faq"`); part names like `"faq_part1.txt"` are rejected.
- File and column names are stored in lower case with spaces as `_` (`CUSTOMER NAME` becomes `customer_name`).

## Upload files

Put files in an `upload` folder and add them to your namespace.

```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
result = index.add(files=["faq.pdf", "sales.csv"])
print(result)
print(result.get("failed_documents"))
print(result.get("incomplete_documents"))
```

- Install the `extract` extra for PDF and other supported office files.
- Check that both failure lists are empty. A file upload returns a run summary; `success` appears only if the run failed or had nothing to do. Text uploads return the server reply; check `reply.docs.conflicts` for name conflicts.
- `add` skips identical content and reports a conflict for changed content under the same name. Use `update` to replace it; the old version stays searchable until the new one completes. `insert` appends only.
- Delete whole documents with `index.delete(ids=["faq.pdf"])`; `faq` also works, but part names such as `faq_part1.txt` do not. `release` discards an unfinished, idle upload.

## Search

Search by meaning, keyword, or a combination of both.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")
print(index.query("refund policy"))
print(index.keyword_search("refund"))
print(index.query("refund policy", filter=True, filters=["billing"]))
```

`keyword_search` adds the required braces for you. See [search and retrieval](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/search-and-retrieval.md) and [VQL](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/VQL_DOCUMENTATION.md) for more options.

## Exact rows and SQL

Count or analyse matching rows from CSV, XLSX and JSON files.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")
print(index.count("SELECT FROM sales CONTAINS {status:shipped}"))
print(index.sql("SELECT COUNT(*) FROM t", vql="SELECT FROM sales"))
```

- Install `pip install "waveflowdb-client[sql]"` for SQL. These methods read tabular rows, not plain text documents or memories.
- Column names are cleaned on upload: `CUSTOMER NAME` becomes `customer_name`. Use the cleaned name in SQL and filters; inspect names with `index.typed_columns(file="sales")`.
- File names are stored in lower case with spaces replaced by underscores. Use the stored name without its extension in `FROM`.

## More guides

Use these guides for the full set of options and runnable examples.

| Guide | What it covers |
|---|---|
| [Examples](https://github.com/agentanalyticsai/waveflowdb-client/tree/main/examples) | Runnable scripts for each feature |
| [Getting started](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/getting-started.md) | Your first upload and search |
| [Configuration](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/configuration.md) | Settings and environment variables |
| [Document management](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/document-management.md) | Add, update, insert and delete |
| [Advanced ingestion](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/advanced-ingestion.md) | Batching, streaming and resume |
| [Search and retrieval](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/search-and-retrieval.md) | Search options |
| [VQL](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/VQL_DOCUMENTATION.md) | Queries and filters |
| [VQL and SQL analytics](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/vql-and-sql.md) | Exact rows, counts and SQL |
| [Document processing and OCR](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/document-processing.md) | File formats and OCR |
| [Long-term memory](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/memory.md) | Save and recall notes |
| [API reference](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/api-reference.md) | Classes and methods |
| [Troubleshooting](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/docs/troubleshooting.md) | Errors and common fixes |

Most methods return an error dictionary such as `{"success": False, "error": "ValidationError", "message": "..."}` instead of raising. Requests have a `request_id` to help support find them.

For help, visit the [platform documentation](https://www.agentanalytics.ai/docs/waveflow-db) or open a [GitHub issue](https://github.com/agentanalyticsai/waveflowdb-client/issues).

## License

MIT. Copyright (c) 2026 agentanalytics.ai. See [LICENSE](https://github.com/agentanalyticsai/waveflowdb-client/blob/main/LICENSE).
