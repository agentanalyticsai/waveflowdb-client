# Configuration

`VectorLake()` reads your API key from `.env` in the working directory and uses defaults for other settings.

```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
print(vl.health())
# {"status_code": 200, "message": "Health check successful", ...}
```

Create the key and namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) first; `Index` selects an existing namespace. Keep `.env` and credentials out of version control. A `user_id` is needed only on development servers. See [12_namespaces_and_health.py](../examples/12_namespaces_and_health.py).
## Common settings

Pass options to `VectorLake` to change where files are read or how uploads run.

```python
vl = VectorLake(vector_lake_path="upload", max_batch_size_mb=0.5, extraction_workers=2)
index = vl.Index("sdk_examples")
result = index.add(files=["faq.txt"], processing_mode="streaming")
print(result)
```

| Keyword | Environment variable | Default | Use |
| --- | --- | --- | --- |
| `api_key` | `VECTOR_LAKE_API_KEY` | required | Account API key; missing key raises `ConfigError`. |
| `host` | `VECTOR_LAKE_HOST` | `https://waveflow-analytics.com` | Server URL. |
| `vector_lake_path` | `VECTOR_LAKE_PATH` | `upload` | Source folder and parent of `chunks/`. |
| `log_dir` | `VECTOR_LAKE_LOG_DIR` | `logs` | Log folder. |
| `timeout` | `VECTOR_LAKE_TIMEOUT` | `300` | Request timeout in seconds. |
| `max_retries` | `VECTOR_LAKE_MAX_RETRIES` | `2` | Transport retry count. |
| `max_batch_size_mb` | `VECTOR_LAKE_MAX_BATCH_SIZE_MB` | `0.25` | Request and source part size, capped by the server limit. |
| `extraction_workers` | `VECTOR_LAKE_EXTRACTION_WORKERS` | `4` | Parallel extraction threads. |
| `on_incomplete` | `VECTOR_LAKE_ON_INCOMPLETE` | `discard` | `discard` drops failed staged parts after final retry; `keep` retains them for resume. Interrupted or batch-limited runs retain them. |

### Folders the SDK creates

`VectorLake()` creates two folders in the directory you run your script from, even if the script only searches:

- `upload/` (`vector_lake_path`): where the SDK reads your files from. It also holds `upload/chunks/`, the split parts and resume checkpoints.
- `logs/` (`log_dir`): `skipped_files.csv`, `api_errors.csv` and `performance.csv`.

Add both to your `.gitignore`, or point them elsewhere with `vector_lake_path=` / `log_dir=` (or `VECTOR_LAKE_PATH` / `VECTOR_LAKE_LOG_DIR`). See [advanced ingestion](advanced-ingestion.md) for resume and batching.

## Local OCR

Enable OCR to read text from images and scanned pages.

```python
vl = VectorLake(vector_lake_path="upload", enable_ocr=True, ocr_lang="eng")
index = vl.Index("sdk_examples")
result = index.add(files=["scan.pdf"])
print(result)
```

Install `waveflowdb-client[extract]` and the Tesseract program separately. `enable_ocr` / `VECTOR_LAKE_ENABLE_OCR` defaults to `True`; `ocr_lang` / `VECTOR_LAKE_OCR_LANG` defaults to `eng`. Cloud OCR is not active in 1.1.0: `cloud_ocr_provider` is ignored and local extraction is used. See [document processing](document-processing.md) and [10_ocr.py](../examples/10_ocr.py).
## Details

Explicit nonempty options normally override environment variables, which override `.env`, then defaults. Some settings use truthiness: `0`, an empty string or an empty list can fall back; for example `max_retries=0` falls back. Boolean environment values `1`, `true` and `yes` are true regardless of case; other values are false.

To supply a `Config` object, set its options on the object rather than relying on other `VectorLake` settings to override it.

```python
from waveflowdb_client import VectorLake
from waveflowdb_client.config import Config

config = Config(vector_lake_path="upload")
vl = VectorLake(config=config)
index = vl.Index("sdk_examples")
print(vl.health())
```
### Self-hosted routing

Set the host and port separately to use split ports.

```python
vl = VectorLake(host="http://127.0.0.1", service_port=8030, split_ports=True)
print(vl.health())
```

| Setting | Environment variable | Default | Use |
| --- | --- | --- | --- |
| `service_port` | `VECTOR_LAKE_PORT` | none | Port for a self-hosted server. A raw IP without a port defaults to 8030 with a warning. |
| `split_ports` | `VECTOR_LAKE_SPLIT_PORTS` | `True` | With a separate port, use query port 8030 and upload port 8031 in the example above, without path prefixes. |

With `split_ports=False`, both use the given port and `/query` or `/upload` paths. A domain without `service_port` also uses those paths. A port embedded in `host` overrides and clears `service_port`, so path routing is used even when `split_ports=True`.
### More upload settings

Use these settings when the defaults do not suit your files.

| Keyword | Environment variable | Default | Use |
| --- | --- | --- | --- |
| `max_files_per_batch` | none | server limit | Lower the per-request chunk count; fallback is 30 if limits are unavailable. |
| `streaming_minibatch_files` | none | derived | Streaming flush count, normally twice the request file limit. |
| `streaming_minibatch_size_mb` | none | derived | Streaming flush size, normally twice the request size and never below it. |
| `streaming_max_concurrent_batches` | `VECTOR_LAKE_STREAMING_MAX_CONCURRENT_BATCHES` | `1` | Maximum requests in flight; at least 1. Higher values use more memory and server capacity. |
| `allowed_extensions` | `VECTOR_LAKE_ALLOWED_EXTENSIONS` | `txt,csv,xlsx,json,jsonl,py,docx,pdf,pptx,png,jpg,jpeg,tiff,tif,bmp,webp` | Restrict discovery; environment value is comma-separated. |
### Cloud OCR settings

These settings exist but cloud OCR is not active in 1.1.0. Provider credentials should stay out of version control and logs.

| Keyword | Environment variable | Default |
| --- | --- | --- |
| `cloud_ocr_provider` | `VECTOR_LAKE_CLOUD_OCR_PROVIDER` | none (`aws`, `gcp`, `azure`, `mathpix`, `llama_parse` available as settings) |
| `cloud_ocr_strategy` | `VECTOR_LAKE_CLOUD_OCR_STRATEGY` | `hybrid` (local first); `cloud` selects cloud only |
| `cloud_ocr_threshold` | `VECTOR_LAKE_CLOUD_OCR_THRESHOLD` | `100` local text characters |
| `aws_region` | `AWS_DEFAULT_REGION` | `us-east-1` |
| `aws_textract_mode` | `VECTOR_LAKE_AWS_MODE` | `text` |
| `aws_access_key_id` | `AWS_ACCESS_KEY_ID` | none |
| `aws_secret_access_key` | `AWS_SECRET_ACCESS_KEY` | none |
| `aws_session_token` | `AWS_SESSION_TOKEN` | none |
| `aws_s3_bucket` | `VECTOR_LAKE_AWS_S3_BUCKET` | none |
| `gcp_vision_mode` | `VECTOR_LAKE_GCP_MODE` | `document` |
| `gcp_credentials_json` | `GOOGLE_APPLICATION_CREDENTIALS` | none |
| `gcp_language_hints` | `VECTOR_LAKE_GCP_LANGUAGE_HINTS` | none; comma-separated in environment |
| `azure_endpoint` | `AZURE_FORM_RECOGNIZER_ENDPOINT` | none |
| `azure_api_key` | `AZURE_FORM_RECOGNIZER_KEY` | none |
| `azure_model_id` | `VECTOR_LAKE_AZURE_MODEL_ID` | `prebuilt-read` |
| `azure_include_tables` | `VECTOR_LAKE_AZURE_INCLUDE_TABLES` | `True` |
| `mathpix_app_id` | `MATHPIX_APP_ID` | none |
| `mathpix_app_key` | `MATHPIX_APP_KEY` | none |
| `mathpix_output_format` | `VECTOR_LAKE_MATHPIX_FORMAT` | `markdown` |
| `llama_parse_api_key` | `LLAMA_CLOUD_API_KEY` | none |
| `llama_parse_result_type` | `VECTOR_LAKE_LLAMA_RESULT_TYPE` | `markdown` |
| `llama_parse_language` | `VECTOR_LAKE_LLAMA_LANGUAGE` | `en` |

The AWS and GCP mode settings currently have no effect. Mathpix and LlamaParse use the core `requests` dependency; the other providers have optional extras. See [troubleshooting](troubleshooting.md).
