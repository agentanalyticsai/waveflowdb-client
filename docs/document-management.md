# Document management

Create your API key and namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) first. Put files in `upload/` and set your key in `.env` as shown in [getting started](getting-started.md).

```python
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
```

## Add files or text

Use `add` to upload new documents.

```python
result = index.add(files=["faq.txt"], metadatas={"faq.txt": {"department": "support"}})
print(result)
# Or upload every supported file in upload/: result = index.add()
```

- `upsert` is an alias for `add`; it does not overwrite. Identical content is skipped as `already_stored`. Different content under an existing name conflicts; use `update`.
- If the source is unchanged but its chunk size differs, the existing copy is `kept_existing`; use `update` to re-chunk it.
- File metadata is a dictionary keyed by original filename. Missing keys use default metadata; a positional list is rejected.
- If you build `files` yourself, include files only. The SDK creates `upload/chunks/`, and passing a folder causes the call to fail.

Upload text directly when you do not have a file.

```python
result = index.add(documents=["Refunds are available within 30 days."],
                   ids=["refund.txt"], metadatas=[{"category": "billing"}])
print(result)
```

IDs and metadata lists must match the document count. Omitted IDs for `add` become `doc_0.txt`, `doc_1.txt`, and so on. Direct text does not use file chunking or checkpoints. See [02_upload_files.py](../examples/02_upload_files.py) and [03_in_memory_text_and_metadata.py](../examples/03_in_memory_text_and_metadata.py).

### Check that an upload succeeded

Check the result before relying on uploaded content.

```python
result = index.add(files=["faq.txt"])
print(result)
if result.get("error") or result.get("success") is False or result.get("failed_documents") or result.get("incomplete_documents"):
    raise RuntimeError(result)
```

- A `files=` upload returns a run summary including `batches`, `failed_documents`, `failure_reasons` and `incomplete_documents`. Check that both document lists are empty. The `success` key appears only when a run failed or had nothing to do.
- A `documents=` upload returns the server reply. Also check `result.get("reply", {}).get("docs", {}).get("conflicts")`: a name with different content appears there as `name_exists_different_content`.

## Update and insert

Use `update` to replace an existing document, or `insert` to append only new content.

```python
print(index.update(files=["faq.txt"]))
print(index.update(documents=["Refunds are available within 45 days."], ids=["refund.txt"]))
print(index.insert(documents=["Holiday purchases have an extended deadline."], ids=["refund.txt"]))
```

- The old version remains searchable until the replacement finishes. Updating an unknown name is rejected; text updates need IDs.
- Insert only the new content, or you may duplicate existing content. An insert with an uncertain network outcome is not automatically retried because it could append twice; inspect the result first.
- See [04_update_insert_delete_release.py](../examples/04_update_insert_delete_release.py).

## Delete and release

Delete removes a whole document and all its parts.

```python
print(index.delete(ids=["faq.pdf"]))  # ids=["faq"] means the same document
```

- The SDK removes known extensions before sending. `faq.pdf` and `faq.csv` refer to the same document; an unknown extension such as `.v2` is retained. Part names such as `faq_part1.txt` raise `ValidationError` before sending. Keep your source files; deletion cannot be undone through the SDK.
- Deleting through the SDK clears that document from the local resume checkpoint, so `add(resume=True)` uploads it again. Use the same `vector_lake_path`. If deletion happened elsewhere, use `resume=False` (the default) instead.

Release discards an unfinished, idle upload without deleting the searchable document.

```python
print(index.release(ids=["faq.txt"]))
# {"aborted": [...], "refused": [...], "not_staged": [...]} (possibly wrapped)
```

An active upload is refused until it has been idle long enough. See [failures and resume](advanced-ingestion.md#failures-and-resume).

## Inspect documents and namespaces

Use `get` to list documents, and `list_indexes` to list namespaces.

```python
print(index.get())
print(index.get(keyword="faq", threshold=70, limit=50))
print(index.describe_index_stats())
print(vl.list_indexes())
```

`get` defaults to threshold 70 and a server limit of 20; each part counts toward the limit. `allow_partial=True` accepts results from responsive shards if another fails. Results are server dictionaries, often with `reply.content`; part names are not IDs to delete. See [12_namespaces_and_health.py](../examples/12_namespaces_and_health.py).

## Names, results and logs

Stored names are lower case and cleaned before upload.

```python
# "My Report (v2).PDF" becomes "my_report_(v2).pdf" on disk.
# Use my_report_(v2) in FROM, or either form with delete.
```

- Spaces and `< > : " / \ | ? *` become `_`; repeated underscores are collapsed, and `.`, `_`, `-` and spaces are trimmed from the ends. Accented letters use a standard form. Other characters stay. `FROM` uses the stored name without its extension and is case-insensitive.
- In path mode, the SDK renames the source file on disk. Back it up if its original name matters.
- Commas and names ending in `_part` followed by digits are refused. Names differing only by case, spaces versus underscores, accent form or extension identify the same document and cannot be uploaded together.
- A file that cannot be read or split is listed in `failed_documents` and marked `nothing sent` in logs. Check `failure_reasons` and request IDs for help.

## Details

Use the full result and final log summary to investigate a run.

```python
# {"failed_documents": ["faq"], "failure_reasons": {"faq": "..."},
#  "incomplete_documents": [], "discarded_documents": ["faq"], "recovered_parts": {}}
```

An earlier failed batch count can remain nonzero after a successful retry. Server replies can include `promoted_files`, `staged_files`, `skipped_files`, `conflicts`, `failed_files`, `key_mapping` and `sync_error` under `reply.docs`. Most methods return errors such as `{"success": False, "error": "APIError", "message": "..."}`; every request has a request ID. See [advanced ingestion](advanced-ingestion.md) and [troubleshooting](troubleshooting.md).
