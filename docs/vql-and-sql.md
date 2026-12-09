# Exact rows, VQL, and SQL

Use exact row reads for structured CSV, XLSX, and JSON data when you need every match or a count. Search returns ranked passages instead; use it for plain text documents and memories.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()  # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")
result = index.count('SELECT FROM autosales CONTAINS {status:shipped}')
print(result)  # {"matched_rows": 42, "complete": True, ...}
```

Create your API key and namespace in the [WaveflowDB UI](https://db.agentanalytics.ai/) first. Upload the structured files before running these examples; `Index` does not create a namespace. See the [rows example](../examples/08_exact_rows_and_counts.py) and [SQL example](../examples/09_sql_analytics.py).

## Column names are cleaned on upload

Use cleaned column names in SQL, filters, and returned row dictionaries.

```python
result = index.rows('SELECT FROM autosales CONTAINS {customer_name:"land of toys inc."}')
print(result)
```

| CSV or XLSX header | Stored column |
| --- | --- |
| `ORDER NUMBER` | `order_number` |
| `CUSTOMER NAME` | `customer_name` |
| `Sales/Region` | `sales_region` |
| `Préço (R$)` | `préço_r$` |
| `Sales` and `SALES` in one file | `sales` and `sales_2` |

- Cleaning always happens: names are lowercased and accents normalized. Spaces, `< > : " / \ | ? *` and filter characters `{ } [ ] ( ) , ~ = ! '`, and backtick become `_`; repeated underscores collapse and edge underscores are trimmed.
- Other characters, including letters, digits, `$`, `%`, `-`, and `.`, remain. Duplicate names get `_2`, `_3`, and so on; empty headers become `col_<n>`.
- Names are case-insensitive in SQL and filters, but a spaced name like `{CUSTOMER NAME:"..."}` is not a column filter. SQL also needs the cleaned name. Check `typed_columns()` or a returned row's keys.

## Inspect typed columns

Check which columns the server can filter by value or range.

```python
result = index.typed_columns(file="autosales")
print(result)
# {"file": "autosales", "found": True, "enabled": True,
#  "columns": {"sales": {"kind": "number", "scale": 2}}, ...}
```

- Without `file=`, the result includes merged `columns`, `skipped`, and per-file `files`. A missing schema has `found: False`.
- Free text, high-cardinality, and ID-like columns may not be typed. Untyped fields may fall back to word matching with a warning; ranges without an index can be refused.

## Page through rows

Use `scan` to process one page at a time without keeping all rows in memory.

```python
cursor = None
while True:
    result = index.scan("{status:shipped}", from_files=["autosales"],
                        limit=1000, cursor=cursor, columns=["product", "sales"])
    if result.get("success") is False:
        raise RuntimeError(result.get("message", str(result)))
    page = result["reply"]["content"]
    print(page["rows"])
    cursor = page.get("next_cursor")
    if cursor is None:
        print(page["complete"], page.get("warnings", []))
        break
```

- `limit` is a hint, not a page-size guarantee. Follow `next_cursor` until `None` to receive each matching row exactly once.
- A page with a next cursor reports `complete=False`; check the final page for the completeness verdict. A cursor can become invalid when data changes; restart the scan.
- `from_files` accepts base names or individual parts. `columns` limits returned columns, not fields available to the filter; older servers may ignore it.

## Count and collect rows

Use `count` for a count, or `rows` to collect matching rows with VQL.

```python
vql = 'SELECT FROM autosales CONTAINS {status:shipped}'
result = index.rows(vql, max_rows=10000)
print(result)  # {"rows": [...], "matched_rows": 42, "complete": True, "truncated": False, ...}
print(index.count(vql))
```

- `scan_all("{status:shipped}", from_files=["autosales"])` handles cursors and returns the same shape as `rows`. VQL `TOP` does not cap these reads.
- The default `max_rows` is 200,000. If more rows exist, the result has `truncated=True` and `complete=False`. Check both before reporting totals. `count` pages automatically and reports `complete`, without `truncated`.
- Unavailable shards, incomplete indexes, or concurrent changes can make results incomplete. Retry after data stabilizes or narrow the selection. `allow_partial=True` permits unavailable shards; do not treat the result as complete.
- An unfiltered file exceeding the server scan limit can raise `ScanTooLargeError`. Add a `CONTAINS` filter; self-hosted administrators can adjust the server setting. See [VQL syntax](VQL_DOCUMENTATION.md).
- **`complete` and `truncated` are separate questions.** `truncated` says your cap (`max_rows`, `max_scan_rows`) stopped the read. `complete` says the node can vouch for every row it read. A read can be truncated and complete, or not truncated and incomplete. Check both.
- If `complete` is false, look at `typed.incomplete` (the column index is not up to date, so a filter on a typed column may miss rows) and `vanished_chunks` (a document was deleted during the scan; rerun it). `warnings` lists filter words that were ignored, such as words of two letters or fewer.
- A cursor issued before a write is refused with `the index changed since this cursor was issued; restart the scan`. Start again from the first page.
- For a hybrid `query`, a `docs.filter_stats.coverage` other than `full` means the search did not see every matching passage; see [search and retrieval](search-and-retrieval.md).

## Run SQL

Install SQL support to calculate totals and groups on rows fetched to your machine.

```bash
pip install "waveflowdb-client[sql]"
```

```python
result = index.sql(
    'SELECT product, SUM(sales) AS total FROM t GROUP BY product ORDER BY total DESC',
    vql='SELECT FROM autosales CONTAINS {status:shipped}',
    columns=["product", "sales"])
print(result)  # {"columns": ["product", "total"], "rows": [["Ships", 1200.0]], "complete": True, ...}
```

- The single input table is `t`. Include every SQL column in `columns`; the filter can still inspect the whole row. Values are inferred as numbers, dates, or text; mixed values can become text.
- Use `where="{status:shipped}"` to filter across the namespace instead of `vql`. Pass one or the other. `FROM` and `CONTAINS` select rows; `TOP` is ignored.
- `max_scan_rows=200000` limits input per table; `max_rows=5000` limits output rows, not aggregation input. Output `truncated` and input `complete` are independent.
- Incomplete scans raise `RuntimeError` by default. `allow_incomplete=True` computes on partial input and sets `complete=False`; do not report its totals as exact. Check `warnings` for filter caveats.

## Join files

Give each SQL table its own selection to join rows from different files.

```python
result = index.sql(
    'SELECT c.segment, SUM(o.sales) AS total '
    'FROM o JOIN c ON o.customer_name = c.name GROUP BY c.segment',
    tables={
        "o": {"files": ["autosales"], "where": "{status:shipped}",
              "columns": ["customer_name", "sales"]},
        "c": 'SELECT FROM customers',
    })
print(result)
```

Each input is fetched separately, so large joins use network bandwidth and client memory. Use comparable keys and narrow filters. A table value can also be a brace filter; `tables` cannot be combined with top-level `where` or `vql`.

## Filter by meaning in SQL

Use `_sim` to compare each selected row's chunk with a question.

```python
result = index.sql(
    'SELECT COUNT(*) AS n, SUM(sales) AS total FROM t WHERE _sim >= 0.45',
    vql='SELECT FROM autosales WHERE QUERY IS "damaged on delivery" CONTAINS {status:shipped}')
print(result)
```

- SQL uses the VQL question when `_sim` is referenced or `min_sim` is set. Alternatively pass `semantic="damaged on delivery"`; individual `tables` specifications can provide `semantic` and `min_sim`.
- `min_sim=0.45` filters on the server and also works with `scan`, `scan_all`, `count`, and `rows` with a VQL question. Rows in one chunk share a similarity. Validate your threshold against examples; it expresses your relevance criterion, not an objectively exact topic count. Older servers may not provide `_sim`.

## Details

Use the SQL wrapper when you need larger execution limits or already have rows.

```python
from waveflowdb_client import sql_wrapper

result = index.rows('SELECT FROM autosales CONTAINS {status:shipped}')
if result["complete"] and not result["truncated"]:
    output = sql_wrapper.run(result["rows"],
        "SELECT product, SUM(sales) AS total FROM t GROUP BY 1",
        timeout_s=60, memory_limit="6GB")
    print(output)
```

- `index.sql` limits DuckDB to 10 seconds and 2 GB of working memory; fetched Python rows also use memory. `sql_wrapper.run(rows, sql, max_rows=5000, timeout_s=10.0, memory_limit="2GB", tables=None)` lets you change these limits. It does not check scan completeness.
- For joins with the wrapper, pass `tables={"o": order_rows, "c": customer_rows}` and use those names in SQL. `sql_wrapper.guard_sql(sql)` checks SQL without running it.
- SQL accepts one read-only SELECT, including joins, subqueries, CTEs, and window functions. Writes, multiple statements, external file reads, and table functions are refused.
- Invalid or forbidden SQL, bad tables or columns, and DuckDB failures raise `waveflowdb_client.sql_wrapper.SQLError`. Missing DuckDB or sqlglot raises `ImportError`; install the SQL extra. Scan failures or incomplete scans can raise `RuntimeError`, including `ScanTooLargeError`. See [troubleshooting](troubleshooting.md).
