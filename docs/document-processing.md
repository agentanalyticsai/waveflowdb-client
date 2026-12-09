# Document processing and OCR

The SDK extracts text and splits files before uploading them. See the [upload example](../examples/02_upload_files.py).

```bash
pip install "waveflowdb-client[extract]"
```

The SDK writes parts to `upload/chunks/` by default. The server then splits them into searchable chunks. Check `failed_documents` and `incomplete_documents` in the upload result; see [document management](document-management.md).

## Supported files

These file types are supported by default.

| Files | What is extracted |
|---|---|
| `.txt`, `.py` | Text, split at blank lines. |
| `.pdf` | Page text and embedded images; pages with fewer than 50 characters are rendered for OCR. PDFium reads text, with PyPDF2 as a fallback. |
| `.docx` | Paragraphs and embedded images. |
| `.pptx` | Slide text, tables, notes and embedded images. |
| `.png`, `.jpg`, `.jpeg`, `.tiff`, `.tif`, `.bmp`, `.webp` | Text read by OCR. |
| `.csv`, `.xlsx` | Rows with headers repeated in each part. |
| `.json` | Small files stay whole; large top-level arrays split into whole elements. Other oversized JSON fails. |
| `.jsonl` | Complete JSON records, one per line. |

Use `allowed_extensions` to add text extensions. Install the extraction extra for PDF, Office files and images.

## Local OCR

OCR reads text in images and scanned pages. Install Tesseract and its language data separately from the Python package.

| System | Installation |
|---|---|
| Windows | Install a [Tesseract build](https://github.com/UB-Mannheim/tesseract/wiki) and add its folder to `PATH`. |
| macOS | `brew install tesseract` |
| Ubuntu/Debian | `sudo apt install tesseract-ocr` and the language packages you need. |

Check `tesseract --version`, then upload your file:

```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload", enable_ocr=True, ocr_lang="eng")
index = vl.Index("sdk_examples")
result = index.add(files=["scan.pdf"])
print(result)
```

- OCR is enabled by default and uses English (`eng`). You can also set `VECTOR_LAKE_ENABLE_OCR` and `VECTOR_LAKE_OCR_LANG`.
- Image OCR text appears once in an `IMAGE_EXTRACT` block. Quality depends on the image and installed language data.
- Check extraction warnings and the files in `upload/chunks/`. See the [OCR example](../examples/10_ocr.py).

## Image markers

Use these helpers to remove image markers or inspect where OCR text came from.

```python
from waveflowdb_client import strip_image_markers, list_image_regions

text = '''<<<IMAGE_EXTRACT source="scan.pdf" page=2 image_index=1 method="embedded_image_ocr">>>
Refund within 30 days.
<<<END_IMAGE_EXTRACT>>>'''
print(strip_image_markers(text))
print(list_image_regions(text))
```

The first result is the text without markers. The second lists the source, page, image index, method and OCR text. These helpers do not run OCR.

## Details

- Long prose paragraphs split automatically, first at blank lines, then line breaks, spaces and finally inside words. OCR blocks stay whole.
- An oversized JSONL line or JSON array element fails rather than splitting. Split the source or raise `max_batch_size_mb` within the server request limit.
- A file that cannot be read or split appears in `failed_documents` with a reason; nothing from it is sent.
- An oversized CSV row is split as text with its header and a note. It stays searchable but is no longer a structured row. Extra fields join the last column with a warning; fix the source quoting.
- A simple XLSX sheet with one table behaves like CSV. Multiple sheets or blocks flatten to `sheet,table,row`, so original columns are not separate values. Inspect the extracted text before filtering; server chunking can also split or merge rows.
- **Cloud OCR is not active in 1.1.0.** `cloud_ocr_provider` is ignored and local extraction is used. Cloud OCR can send files to a provider and incur charges when available.
- Cloud configuration supports `hybrid` (local first, then cloud below `cloud_ocr_threshold`, default 100 characters) or `cloud`. Settings also have `VECTOR_LAKE_CLOUD_OCR_PROVIDER`, `VECTOR_LAKE_CLOUD_OCR_STRATEGY` and `VECTOR_LAKE_CLOUD_OCR_THRESHOLD` environment variables.
- Provider options: AWS uses the `aws` extra, AWS credentials, `aws_region` or `AWS_DEFAULT_REGION`, and `aws_s3_bucket` or `VECTOR_LAKE_AWS_S3_BUCKET` for files over 5 MB. GCP uses the `gcp` extra, application-default credentials or `GOOGLE_APPLICATION_CREDENTIALS` / `gcp_credentials_json`, and optional `gcp_language_hints`. Azure uses the `azure` extra, `AZURE_FORM_RECOGNIZER_ENDPOINT` / `azure_endpoint`, `AZURE_FORM_RECOGNIZER_KEY` / `azure_api_key`, and optional `azure_model_id` and `azure_include_tables`.
- Mathpix uses `MATHPIX_APP_ID` / `mathpix_app_id` and `MATHPIX_APP_KEY` / `mathpix_app_key`, with optional `mathpix_output_format`. LlamaParse uses `LLAMA_CLOUD_API_KEY` / `llama_parse_api_key`, with optional `llama_parse_result_type` and `llama_parse_language`. Both use core `requests`; hybrid also needs `extract`.
- `aws_textract_mode` and `gcp_vision_mode` have no effect through `Config`: AWS uses text mode and GCP document mode. Keep credentials out of code and version control.
