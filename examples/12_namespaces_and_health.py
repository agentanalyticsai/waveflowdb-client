"""Check the server and look at your namespaces and documents.

Run: python 12_namespaces_and_health.py
"""
import waveflowdb_client
from waveflowdb_client import VectorLake

print("SDK version:", waveflowdb_client.__version__)

vl = VectorLake()
index = vl.Index("sdk_examples")

print(vl.health())                    # is the server reachable?
print(vl.list_indexes())              # all your namespaces
print(index.describe_index_stats())   # details of this namespace
print(index.get())                    # documents in this namespace
