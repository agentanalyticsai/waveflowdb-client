"""Find documents that contain exact words (no meaning search).

Run: python 06_keyword_search.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")

index.add(documents=["Refund requests go to billing support."], ids=["refunds.txt"])

# One word
print(index.keyword_search("refund"))

# Both words
print(index.keyword_search("{refund} AND {billing}"))
