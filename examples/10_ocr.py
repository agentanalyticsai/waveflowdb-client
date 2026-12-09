"""Read text from images and scanned PDFs (OCR).

Install: pip install "waveflowdb-client[extract]" and the Tesseract program.
Before you run: put an image with text at upload/scan.png
Run: python 10_ocr.py
"""
from waveflowdb_client import VectorLake

vl = VectorLake(vector_lake_path="upload", enable_ocr=True, ocr_lang="eng")
index = vl.Index("sdk_examples")

# The text in the image is read with OCR and uploaded
print(index.add(files=["scan.png"]))

# Search the text that was in the image
print(index.query("invoice total", top_k=3))
