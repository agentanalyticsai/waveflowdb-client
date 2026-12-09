"""
vql.py: read a VQL query on the client side, so SQL can take it as its input.

    SELECT [TOP k] [FROM a, b] [WHERE QUERY IS "question"] [CONTAINS {filter} AND {filter} ...]

Step 1 is a VQL query (which files, which rows, optionally a question in plain words); step 2 is SQL over the rows
it selects:

    rows = index.rows('SELECT FROM autosales CONTAINS {status:shipped}')
    index.sql("SELECT SUM(SALES) FROM t", vql='SELECT FROM autosales CONTAINS {status:shipped}')

FROM and CONTAINS select the rows. The question (QUERY IS) becomes the column ``_sim`` (cosine of each row's chunk to the
question), and only when it is used: ``rows`` always adds it, ``sql`` adds it when the SQL mentions ``_sim``.
TOP is read for compatibility and ignored: scans are not capped by it.

The grammar itself is vql_grammar.py: the node's file, carried here unchanged, so the SDK reads a query exactly as the
node does. This module is its public face (validate, check, parse, resolve, is_vql, VQL, VQLSyntaxError, parse_atom).
"""
from .vql_grammar import (VQL, VQLSyntaxError, Atom, validate, check, is_vql, parse, resolve, parse_atom,  # noqa: F401
                          _QUESTION, _START, _unquote, _EXAMPLE)
