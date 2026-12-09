"""Quick start: add a document and search it.

Before you run: put VECTOR_LAKE_API_KEY=your-key in a .env file in this folder.
Run: python 01_quickstart.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake()                   # reads VECTOR_LAKE_API_KEY from .env
index = vl.Index("sdk_examples")    # your namespace name

# Add a document
index.add(documents=["Refunds are available within 30 days."], ids=["refunds.txt"])

# Search by meaning
results = index.query("How long do I have to ask for a refund?", top_k=3)
print(results)
