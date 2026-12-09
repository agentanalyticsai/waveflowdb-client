"""Get exact rows and counts from a CSV file.

Run: python 08_exact_rows_and_counts.py
"""
from pathlib import Path
from waveflowdb_client import VectorLake

Path("upload").mkdir(exist_ok=True)
Path("upload/sales.csv").write_text(
    "product,status,amount\n"
    "Widget,shipped,10\n"
    "Gadget,pending,20\n"
    "Widget,shipped,30\n"
)

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
index.add(files=["sales.csv"])

# Which columns can be filtered exactly
print(index.typed_columns(file="sales"))

# How many rows are shipped
print(index.count("SELECT FROM sales CONTAINS {status:shipped}"))

# All shipped rows
result = index.rows("SELECT FROM sales CONTAINS {status:shipped}")
for row in result["rows"]:
    print(row)

# Page through rows yourself with a cursor
cursor = None
while True:
    page = index.scan("{status:shipped}", from_files=["sales"], cursor=cursor)
    content = page["reply"]["content"]
    print(content["rows"])
    cursor = content.get("next_cursor")
    if cursor is None:
        break
