"""Upload text directly, without files.

Run: python 03_in_memory_text_and_metadata.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")

# One id per text, same order
result = index.add(
    documents=["Billing questions go to support.", "Shipping takes five days."],
    ids=["billing.txt", "shipping.txt"],
)
print(result)

# With metadata: one dict per text, same order
result = index.add(
    documents=["Returns are free for 30 days."],
    ids=["returns.txt"],
    metadatas=[{"team": "support"}],
)
print(result)
