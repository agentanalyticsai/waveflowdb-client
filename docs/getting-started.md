# Getting started

WaveflowDB stores and searches documents in a namespace, a named collection of documents.

## 1. Prepare access

Create an API key and a namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) before using the SDK. `vl.Index(name)` selects a namespace; it does not create one. Python 3.9 or newer is required.

## 2. Install

Install the SDK with pip.

```bash
pip install waveflowdb-client
```

Add extras when needed, for example `pip install "waveflowdb-client[extract,sql]"`.

| Extra | Use |
| --- | --- |
| `extract` | Read PDF, DOCX, PPTX, XLSX and images, including local OCR (reading text from images). Install the Tesseract program separately for OCR. |
| `sql` | Run `index.sql`. |
| `aws`, `gcp`, `azure` | Install the respective cloud provider libraries. |
| `all` | Install all extras. |

Cloud OCR settings are ignored in version 1.1.0; local extraction is used instead. See [document processing](document-processing.md).

## 3. Set your API key

Create a `.env` file in your working directory with your key.

```dotenv
VECTOR_LAKE_API_KEY=your-api-key
```

`VectorLake()` reads this file automatically. Keep it out of version control. `VectorLake()` also creates an `upload/` and a `logs/` folder where you run your script; add `.env`, `upload/` and `logs/` to your `.gitignore` (see [folders the SDK creates](configuration.md#folders-the-sdk-creates)). See [configuration](configuration.md) for a self-hosted server and other settings.

## 4. Add and search a document

Replace `sdk_examples` with the namespace you created, then run this Python code.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")
result = index.add(documents=["Refunds are available within 30 days."], ids=["refunds.txt"])
print(result)
result = index.query("How long do I have to ask for a refund?", top_k=3)
print(result)
```

- Check the upload result for errors and `reply.docs.conflicts`. Use `update` to replace different content under an existing name.
- Search finds passages by meaning. An empty result can mean no match met the similarity threshold.
- See [01_quickstart.py](../examples/01_quickstart.py) and [document management](document-management.md) for file uploads.

## Next steps

- [Search and retrieval](search-and-retrieval.md)
- [Advanced ingestion](advanced-ingestion.md)
- [VQL and SQL](vql-and-sql.md)
- [Troubleshooting](troubleshooting.md) and [API reference](api-reference.md)
