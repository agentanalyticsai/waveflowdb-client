"""Search by meaning, or by meaning inside a keyword filter.

Run: python 05_semantic_and_hybrid_search.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")

index.add(
    documents=["Billing refunds are available within 30 days.", "Shipping takes five days."],
    ids=["billing.txt", "shipping.txt"],
)

# Semantic search: ranked by meaning
print(index.query("refund policy", top_k=5))

# Hybrid search: only documents containing "billing", ranked by meaning
print(index.query("refund policy", top_k=5, filter=True, filters=["billing"]))

# Without the chunk text (metadata only)
print(index.query("refund policy", top_k=5, include_data=False))
