# Long-term memory

`MemoryStore` saves searchable notes in a namespace. Create your API key and namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) first, and put `VECTOR_LAKE_API_KEY` in `.env`.

## Save and find a note

Save a note and search for it by meaning.

```python
from waveflowdb_client import VectorLake
from waveflowdb_client.memory import MemoryStore

vl = VectorLake()
index = vl.Index("sdk_examples")
store = MemoryStore(index)
result = store.remember("Deploys go out on Tuesdays", project="ops", topic="deploy", tags=["release"])
memory_id = result["memory_id"]
print(result)  # {"memory_id": "mem_...", "saved": True, ...}
print(store.recall("when do we deploy?", project="ops"))
```

- Notes must not be empty. Search results can lag behind a confirmed save.
- `recall` accepts `project`, `topic`, `tag` and `limit`; the limit is 1–20. It returns a list or `[]`.
- `MemoryStore` does not get the API key from the client. To check notes and labels against your exact key, pass it explicitly as `api_key` without putting the key in shared code.

## Change, list and delete

Use the ID returned by `remember` to manage a note.

```python
print(store.update(memory_id, content="Deploys go out on Wednesdays", tags=["release", "schedule"]))
print(store.list(project="ops", tag="release", limit=10))
print(store.read(memory_id, strict=True))
print(store.forget(memory_id))  # {"memory_id": "mem_...", "deleted": True}
```

- `update` replaces text or labels. Empty content, project or topic keeps the old value; `tags=None` keeps tags and `tags=[]` clears them. The save date changes.
- `list` returns newest first, with a limit of 1–50. It considers up to 500 matches, so it is not a full export.
- `read` returns a note or `None`; `strict=True` raises `MemoryStoreError` for an incomplete copy. It returns the parsed document without ledger filtering or label redaction.
- `forget` confirms deletion. An ID already deleted according to the ledger may return `note: "already deleted"`; an unknown ID raises `MemoryStoreError`.

## Search memory documents directly

Use normal search when you need the raw document instead of a parsed memory.

```python
print(index.keyword_search("type:memory and project:ops"))
print(index.query("deploy schedule", top_k=5, filter=True, filters=["type:memory and project:ops"]))
```

Memory headers contain indexed labels such as `type:memory` and `project:ops`. Raw search skips memory ledger checks and redaction. `scan`, `rows`, `count` and `sql` read tabular rows, not memories.

## Details

- All writes are read back before success. `MemoryStoreError` means a call failed or could not be confirmed; check storage before retrying an uncertain write. Saves and updates may include a `warning` if search has not caught up.
- Recall and list return `id`, `project`, `topic`, `tags`, `date`, `updated`, `rev` and `content`; partial reads may include a warning. Direct reads also include `sha`, `words` and `complete`.
- Labels are lowercased, spaces become `_`, and characters outside letters, digits, `_`, `.` and `-` are removed. Labels have a 60-character limit; tags are sorted and deduplicated. An empty project becomes `general`.
- Do not store secrets. `check_secret` and `check_labels` reject the supplied API key and some credential-like values, but these checks cannot find every secret. Older credential-like labels are redacted in list and recall, not in direct reads or raw search.
- A ledger tracks saved revisions and deleted IDs to detect stale results; it is not a backup. The default `ProcessLedger` lasts only for the process. It is not shared by separate stores unless they share state. Use a separate `FileLedger` per namespace for persistence:

```python
from waveflowdb_client.memory import FileLedger

store = MemoryStore(index, ledger=FileLedger("~/.waveflowdb-memory/sdk_examples.json"))
```

- `ProcessLedger(scope="sdk_examples", revs=..., gone=..., lock=...)` can share a revision dictionary, deletion set and lock. Use a distinct scope per namespace. Ledgers only know writes made through stores using them; coordinate concurrent writers separately.
- `MemoryStore` accepts `max_chars` (default 8000), `truncate` (default false), `verify_tries` (default 4, minimum 1), `verify_delay` (0.25 seconds), and `verify_cap` (2 seconds) for read-back retries. `record_delimiter` can precede each memory; `quiet` can be a zero-argument context-manager factory around SDK calls.
- Updates refuse incomplete or known older copies. Other WaveflowDB tools can use the same memory documents.

See the [memory example](../examples/15_memory.py). It creates, updates and deletes a note, so run it in a dedicated namespace.
