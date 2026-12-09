"""Save and recall long-term notes with MemoryStore.

Run: python 15_memory.py
"""
import os
from waveflowdb_client import VectorLake
from waveflowdb_client.memory import MemoryStore

vl = VectorLake()
index = vl.Index("sdk_memory")      # use a namespace just for memories
store = MemoryStore(index, api_key=os.getenv("VECTOR_LAKE_API_KEY", ""))

# Save a note
saved = store.remember("Deploys go out on Tuesdays", project="ops", topic="deploy")
memory_id = saved["memory_id"]
print(saved)

# Find notes by meaning
print(store.recall("when do we deploy?", project="ops"))

# Change, list and delete
print(store.update(memory_id, content="Deploys go out on Wednesdays"))
print(store.list(project="ops"))
print(store.forget(memory_id))
