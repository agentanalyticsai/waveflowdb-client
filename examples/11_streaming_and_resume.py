"""Upload a large folder in streaming mode, and resume if it stops.

Run: python 11_streaming_and_resume.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")

# Streaming uploads while it reads the files; resume=True continues an interrupted run
result = index.add(processing_mode="streaming", resume=True)
print(result)

# Empty lists mean every document finished
print("Failed:", result.get("failed_documents"))
print("Incomplete:", result.get("incomplete_documents"))
