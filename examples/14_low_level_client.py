"""Use the low-level client directly.

Run: python 14_low_level_client.py
"""
from waveflowdb_client import VectorLake

client = VectorLake().raw      # the VectorLakeClient behind VectorLake
ns = "sdk_examples"            # your namespace name

# user_id=None on hosted servers: the API key identifies you
print(client.add_documents(user_id=None, vector_lake_description=ns,
                           files_name=["raw.txt"], files_data=["Refunds within 30 days."]))
print(client.get_matching_docs(query="refund policy", user_id=None, vector_lake_description=ns, top_docs=3))
print(client.full_corpus_search(user_id=None, vector_lake_description=ns, keyword="{refund}"))
print(client.delete_documents(user_id=None, vector_lake_description=ns, files_name=["raw.txt"]))
