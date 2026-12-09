# VQL: Vector Query Language

VQL combines a question with file names and filters. The question ranks passages by meaning; filters select terms or structured values.

```python
from waveflowdb_client import VectorLake

vl = VectorLake()  # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")
result = index.query(
    'SELECT TOP 5 FROM support WHERE QUERY IS "parcel arrived damaged" '
    'CONTAINS {status:open and region:emea}',
    top_k=5, filter=True)
print(result)
```

Use `filter=True` with the default `flat_filter` for a strict filter. See the [VQL examples](../examples/07_vql_queries.py), [search scores](search-and-retrieval.md), and [exact rows and SQL](vql-and-sql.md).

## Write a query

Use these clauses to choose what to search.

```text
SELECT TOP 5 FROM support WHERE QUERY IS "damaged parcel" CONTAINS {status:open}
SELECT FROM orders CONTAINS {status:shipped}
SELECT FROM orders
```

| Clause | Purpose |
| --- | --- |
| `SELECT TOP 5` | Up to five ranked search matches; ignored by exact reads. |
| `FROM support, faq` | Select either file. A base name covers its parts; `support_part2` selects one part. Unknown names are rejected. |
| `WHERE QUERY IS "..."` | Rank by meaning; the question's words are not hard conditions. |
| `CONTAINS {...}` | Select matching terms or fields. |

- Keywords are case-insensitive. Search requires a positive `TOP` and a nonempty quoted question; hybrid search also requires `FROM` or `CONTAINS`.
- For `rows`, `count`, `scan_all`, and `sql`, `TOP` is ignored and the question is optional. Select at least a file or a filter. `scan` accepts a filter instead of VQL.
- Without `FROM`, search uses the namespace. See [search and retrieval](search-and-retrieval.md) for search modes and result scores.

### File names in FROM

Use the stored file name without its extension, regardless of case.

```text
SELECT FROM sales, new_text_document
```

| Uploaded file | Name for `FROM` |
| --- | --- |
| `Sales.csv` | `sales` |
| `Report (v2).PDF` | `report_(v2)` |
| `New Text Document.txt` | `new_text_document` |
| `Préço Final.xlsx` | `préço_final` |

Names are stored in lower case with accented letters normalized. Spaces and `< > : " / \ | ? *` become `_`; repeated underscores collapse, and `.`, `_`, `-`, and spaces are trimmed from the ends. Other characters are kept. A comma separates names in `FROM`, so file names with commas are refused at upload.

## Filter values

Use `CONTAINS` to match words, whole field values, or ranges.

```text
SELECT FROM orders CONTAINS {status:shipped and sales:>=5000}
```

| Filter | Matches |
| --- | --- |
| `{refund}` | Word in row or passage text |
| `{status:shipped}` | Whole category value, ignoring case |
| `{customer_name:"land of toys inc."}` | Whole value containing spaces |
| `{sales:>=7000}` | Numeric or date comparison (`>`, `>=`, `<`, `<=`) |
| `{sales:[5000 TO 10000]}` | Inclusive range |
| `{sales:[7000 TO *]}` | Open-ended range; `[* TO 10000]` also works |
| `{created:[2026-01-01 TO 2026-12-31]}` | Inclusive ISO date range |

- Quote multiword values and use the entire category value. Words of two characters or fewer may not be indexed.
- Use cleaned column names: `Customer Name` becomes `customer_name`. A spaced name such as `{customer name:...}` is not a column filter. See [column names](vql-and-sql.md#column-names-are-cleaned-on-upload).
- Numeric and date ranges need a typed column. A date without a year may remain text; an untyped field can fall back to word matching with a warning. See [typed columns](vql-and-sql.md#inspect-typed-columns).

## Combine conditions

Use `and`, `or`, `not`, and parentheses inside a group.

```text
{status:shipped and sales:>=5000}
{(status:shipped or status:cancelled) and country:usa}
{status:shipped and not country:usa}
{a} OR {b} AND {c}
```

- Inside a group, `and` binds more tightly than `or`; `not` must follow `and`.
- Between groups, use `AND` or `OR`; adjacent groups imply AND. Groups are evaluated left to right, so the last example means `({a} OR {b}) AND {c}`.
- Put precedence inside one group, as in `{a or (b and c)}`. Do not nest braces or put parentheses or NOT between groups.

## Validate a query

Use `check` to show a syntax problem without raising an exception.

```python
from waveflowdb_client import vql

text = 'SELECT TOP 5 FROM support WHERE QUERY IS "damaged parcel" CONTAINS {status:open}'
result = vql.check(text, "hybrid")
print(result)  # None when valid
```

- `vql.validate(text, "hybrid")` returns a parsed object with `files`, `question`, `where`, and `top`; invalid input raises `vql.VQLSyntaxError`, a `ValueError`.
- On invalid input, `check` returns `message`, `pos`, `hint`, and `pretty` with a caret. Validation checks syntax, not whether the file or typed column exists.
- The `search` profile requires `TOP` and a question; `hybrid` also needs a file or filter. The `rows` grammar permits a bare `SELECT`, but exact read methods still require a file or filter.
- Common mistakes include `TOP 0`, missing `TOP`, unclosed quotes or braces, empty or nested groups, dangling `AND`, parentheses between groups, and hybrid search without a filter. See [troubleshooting](troubleshooting.md).

## Details

Escape quotes and backslashes when writing them inside a question.

```python
query = r'''SELECT TOP 5 WHERE QUERY IS "a \"quoted\" phrase and C:\\docs"'''
result = index.query(query)
print(result)
```

Questions accept single or double quotes. Escape the matching quote and backslash with a backslash; use `\'` for an apostrophe inside a single-quoted question. The SDK escapes the question for you when you use `filters=` with plain text.
