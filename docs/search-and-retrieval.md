# Search and retrieval

Search finds passages in documents you have uploaded to a namespace. Create the namespace and API key in the [WaveflowDB UI](https://db.agentanalytics.ai/) first; `Index` does not create it.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()  # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")
```

See [getting started](getting-started.md) to upload your first document.

## Choose a search

Use the method that fits the answer you need.

| Need | Method |
| --- | --- |
| Passages ranked by meaning | `query` |
| Matches for specific words or fields | `keyword_search` |
| All matching structured rows or their count | `rows`, `count` |
| Totals, groups, or joins on structured rows | `sql` |

Search returns ranked matches, not an exact count. For complete row reads, see [VQL and SQL](vql-and-sql.md).

## Search by meaning

Use `query` to find passages with similar meaning, even when the words differ.

```python
result = index.query("How do I return a damaged item?", top_k=5)
print(result)
# {"status_code": 200, "reply": {"content": [...]}, "request_id": "..."}
```

- `top_k` defaults to 10; the server may return fewer matches because of its similarity cutoff.
- `include_data=True` includes chunk text. Set it to `False` for metadata only.
- Results are ranked. See the [search example](../examples/05_semantic_and_hybrid_search.py).

## Combine meaning and filters

Use a filter to require a term before ranking passages by meaning.

```python
result = index.query("refund policy", top_k=5, filter=True,
                     filters=["billing", "payments"])
print(result)
```

- The terms are joined with OR. For field conditions or specific files, use [VQL](VQL_DOCUMENTATION.md).
- `filter=True` uses `flat_filter` by default: it filters first, then ranks matches. `search_type="flat"` also returns semantic-only results that can fail the filter.
- Plain text with `filter=True` needs `filters`. Full VQL needs `FROM` or `CONTAINS`; `filters` is ignored for VQL. Set both VQL `TOP` and `top_k` as needed: one does not rewrite the other.
- VQL with `FROM` or `CONTAINS` is always sent as a filtered search: with `filter=False`, `index.query` switches to `filter=True` (and `flat_filter`, unless you pass `search_type`) and logs it at INFO, because servers ignore both clauses in a plain semantic search. The raw `get_matching_docs` sends what you pass.

## Search for words

Use keyword search when the actual terms matter more than meaning.

```python
result = index.keyword_search("refund", top_k=5)
print(result)
# Combine terms: index.keyword_search("{refund} OR {chargeback}", top_k=5)
```

- The SDK adds braces around plain terms. See [filter syntax](VQL_DOCUMENTATION.md) and the [keyword example](../examples/06_keyword_search.py).
- Inspect `reply` for matches. This is not an exhaustive row export, and short tokens may not be indexed.

## Details

Use these options when you need to handle partial results or interpret scores.

```python
result = index.query("returns", allow_partial=True)
print(result.get("partial"), result.get("skipped"))
```

- By default, a missing shard produces HTTP 429 `PARTIAL_RESULTS` and the SDK retries. `allow_partial=True` also works with `keyword_search` and `get`; a partial response identifies skipped shards and is not complete.
- A search response may contain `reply.content` with `file_name`, `doc_score`, and `chunks`, plus `reply.docs.filter_stats`. Fields vary by server and search mode.
- **How completely a hybrid search looked.** With `filter=True`, `reply.docs.filter_stats` has `mode`, `coverage`, `matches` and `shown`. `coverage` is `full` (every matching chunk was examined), `partial` (`TOP` or a node limit cut it), `approximate` (only very common words and no `FROM`: best matches by meaning, not every match) or `no_match`. `matches` can be a lower bound such as `"25+"`. `docs.warnings` gives the reason. `filter_coverage(reply)` reads all of this and returns `None` when the reply has no `filter_stats`:

```python
from waveflowdb_client import filter_coverage
c = filter_coverage(index.query(vql, top_k=10, filter=True))
if c and not c["full"]:
    print(c["coverage"], c["at_least"], c["warnings"])  # raise TOP, add FROM, or use a rarer word
```

  Besides the four keys, it returns `full`, `total_known` (False for `"25+"`), `at_least` (an int) and `warnings`.
- With `FROM` or `CONTAINS`, `chunks.similarities` are cosine similarities; `doc_score` is a 0–100 filter score, normally 100 for a passing document with default weights. Pure semantic search uses a cosine-based score. A score of 100 does not mean perfect semantic relevance. Older servers can report an internal value of 2.0 for a `FROM`-only search.
- Ordinary text beginning with `select` can still be a question. Text that parses as VQL, starts with `SELECT TOP`, `SELECT FROM`, `SELECT WHERE QUERY`, or `SELECT CONTAINS {`, or contains `WHERE QUERY IS` or `CONTAINS {` is treated as VQL. Malformed intended VQL raises `ValidationError` before sending, with the error position.
- `documents=` and `ids=` on `query` do not yet search inline text: the server searches stored documents and the SDK warns. Too many inline documents can still cause HTTP 413. Upload the text first; see the [in-memory example](../examples/03_in_memory_text_and_metadata.py).
- See [troubleshooting](troubleshooting.md) for errors.
