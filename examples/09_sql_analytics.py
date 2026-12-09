"""Run SQL on the rows of your CSV files.

Install: pip install "waveflowdb-client[sql]"
Run: python 09_sql_analytics.py
"""
from pathlib import Path
from waveflowdb_client import VectorLake

Path("upload").mkdir(exist_ok=True)
Path("upload/sales.csv").write_text(
    "Product Name,status,amount\n"
    "Widget,shipped,10\n"
    "Gadget,pending,20\n"
    "Widget,shipped,30\n"
)

vl = VectorLake(vector_lake_path="upload")
index = vl.Index("sdk_examples")
index.add(files=["sales.csv"])

# Column names are cleaned on upload: "Product Name" becomes product_name.
# The rows chosen by the VQL are the SQL table t.
result = index.sql(
    "SELECT product_name, SUM(amount) AS total FROM t GROUP BY product_name",
    vql="SELECT FROM sales CONTAINS {status:shipped}",
)
print(result["columns"])
print(result["rows"])

# Total of all shipped rows
result = index.sql("SELECT SUM(amount) FROM t", vql="SELECT FROM sales CONTAINS {status:shipped}")
print(result["rows"])
