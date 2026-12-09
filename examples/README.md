# Examples

Short scripts you can copy and run. Each one shows one feature.

## Setup

1. `pip install waveflowdb-client`
2. Create an API key and a namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/).
3. Copy `.env.example` to `.env` in this folder and put your API key in it.
4. In each script, change `"sdk_examples"` to your namespace name.
5. Run a script from this folder: `python 01_quickstart.py`

The scripts write sample files to an `upload/` folder here and add or delete sample documents in your namespace, so use a test namespace.

| Script | Shows | Extra install |
| --- | --- | --- |
| [01_quickstart.py](01_quickstart.py) | Add a document and search it | |
| [02_upload_files.py](02_upload_files.py) | Upload files, with metadata | |
| [03_in_memory_text_and_metadata.py](03_in_memory_text_and_metadata.py) | Upload text without files | |
| [04_update_insert_delete_release.py](04_update_insert_delete_release.py) | Update, insert, delete, release | |
| [05_semantic_and_hybrid_search.py](05_semantic_and_hybrid_search.py) | Search by meaning, with a keyword filter | |
| [06_keyword_search.py](06_keyword_search.py) | Exact keyword search | |
| [07_vql_queries.py](07_vql_queries.py) | Check and run a VQL query | |
| [08_exact_rows_and_counts.py](08_exact_rows_and_counts.py) | Exact rows and counts from a CSV | |
| [09_sql_analytics.py](09_sql_analytics.py) | SQL on CSV rows | `pip install "waveflowdb-client[sql]"` |
| [10_ocr.py](10_ocr.py) | Text from images (OCR) | `pip install "waveflowdb-client[extract]"` and Tesseract |
| [11_streaming_and_resume.py](11_streaming_and_resume.py) | Large uploads, resume after a stop | |
| [12_namespaces_and_health.py](12_namespaces_and_health.py) | Server health, namespaces, documents | |
| [13_error_handling.py](13_error_handling.py) | Handle errors | |
| [14_low_level_client.py](14_low_level_client.py) | The low-level client | |
| [15_memory.py](15_memory.py) | Long-term notes with `MemoryStore` | |

More detail is in the [docs](../docs/README.md).
