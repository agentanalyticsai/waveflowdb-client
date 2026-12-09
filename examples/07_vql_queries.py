"""Search with VQL (Vector Query Language).

Run: python 07_vql_queries.py
"""
from waveflowdb_client import VectorLake, vql

vl = VectorLake()
index = vl.Index("sdk_examples")

index.add(documents=["Billing refunds are available within 30 days."], ids=["billing.txt"])

query = 'SELECT TOP 5 FROM billing WHERE QUERY IS "refund policy" CONTAINS {billing}'

# Check the query before sending it: None means it is valid
print(vql.check(query, "hybrid"))

# Run it
print(index.query(query, filter=True))
