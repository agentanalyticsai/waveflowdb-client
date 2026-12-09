"""Update, insert and delete documents.

Run: python 04_update_insert_delete_release.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake()
index = vl.Index("sdk_examples")

# Add a document
print(index.add(documents=["Refunds within 30 days."], ids=["policy.txt"]))

# Update: replace the document with new text
print(index.update(documents=["Refunds within 45 days."], ids=["policy.txt"]))

# Insert: append more text to the document
print(index.insert(documents=["Holiday orders: 60 days."], ids=["policy.txt"]))

# Delete the whole document ("policy" works too)
print(index.delete(ids=["policy.txt"]))

# Release: discard an unfinished upload that is stuck (stored documents are not touched)
print(index.release(ids=["policy.txt"]))
