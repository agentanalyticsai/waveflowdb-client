"""Upload files from your upload folder.

Run: python 02_upload_files.py
"""
from pathlib import Path
from waveflowdb_client import VectorLake

# Two sample files in the upload folder
Path("upload").mkdir(exist_ok=True)
Path("upload/faq.txt").write_text("Refunds are available within 30 days.")
Path("upload/policy.txt").write_text("Contact support for billing questions.")

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")

# Upload chosen files
result = index.add(files=["faq.txt", "policy.txt"])
print(result)

# Upload a file with metadata
result = index.add(files=["faq.txt"], metadatas={"faq.txt": {"department": "support"}})
print(result)

# Upload every supported file in the upload folder
result = index.add()
print(result)

# Check the result: these lists are empty when everything worked
print("Failed:", result.get("failed_documents"))
print("Incomplete:", result.get("incomplete_documents"))
