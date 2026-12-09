"""Handle errors.

Run: python 13_error_handling.py
"""
from waveflowdb_client import VectorLake, ValidationError

vl = VectorLake()
index = vl.Index("sdk_examples")

# Most methods return an error dict instead of raising
result = index.delete(ids=["faq_part1.txt"])    # a part name is not allowed
if result.get("error"):
    print("Error:", result["message"])

# Invalid VQL raises ValidationError before anything is sent
try:
    index.query('SELECT TOP 5 WHERE QUERY IS "refund" CONTAINS {')
except ValidationError as e:
    print("Invalid query:", e)
