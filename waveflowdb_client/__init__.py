"""
waveflowdb_client — Python SDK for WaveflowDB.
"""

from __future__ import annotations

__version__ = "1.1.0"  # keep in sync with pyproject.toml (checked by tests/test_import.py)

from .client import VectorLakeClient
from .config import Config
from .index import VectorLake, Index
from .utils import filter_coverage
from .exceptions import (
    VectorLakeError,
    ConfigError,
    ValidationError,
    InvalidSearchTypeError,
    FileProcessingError,
    UnsupportedFileTypeError,
    APIError,
    ThrottleError,
    DocumentNotFoundError,
    ScanTooLargeError,
    UploadCancelled,
)
from .models import (
    DocumentInfo,
    MatchingDocsResponse,
    HealthResponse,
    BatchResult,
    VersionedChunkName,
)

# ── Local image-tracking helpers (require pypdfium2 + pytesseract) ──────────────
try:
    from .extractors import (
        strip_image_markers,
        list_image_regions,
        ExtractorFactory,
        PDFExtractor,
        DOCXExtractor,
        PPTXExtractor,
        ImageFileExtractor,
        XLSXExtractor,
        flatten_workbook,
        ExtractedContent,
    )
    _IMAGE_SUPPORT = True
except ImportError:
    _IMAGE_SUPPORT = False

# ── Cloud OCR engines + factory (each engine's SDK is optional) ───────────────
try:
    from .cloud_extractors import (
        CloudOCRExtractor,
        AWSTextractExtractor,
        GCPVisionExtractor,
        AzureDocIntelligenceExtractor,
        MathpixExtractor,
        LlamaParseExtractor,
        HybridExtractor,
        CloudOCRFactory,
    )
    _CLOUD_SUPPORT = True
except ImportError:
    _CLOUD_SUPPORT = False


__all__ = [
    # Core
    "filter_coverage",
    "VectorLakeClient",
    "Config",
    # Idiomatic façade (Pinecone/Chroma-style)
    "VectorLake",
    "Index",
    # Exceptions
    "VectorLakeError",
    "ConfigError",
    "ValidationError",
    "InvalidSearchTypeError",
    "FileProcessingError",
    "UnsupportedFileTypeError",
    "APIError",
    "ThrottleError",
    "DocumentNotFoundError",
    "ScanTooLargeError",
    "UploadCancelled",
    # Models
    "DocumentInfo",
    "MatchingDocsResponse",
    "HealthResponse",
    "BatchResult",
    "VersionedChunkName",
    # Local image tracking (conditionally available)
    "strip_image_markers",
    "list_image_regions",
    "ExtractorFactory",
    "PDFExtractor",
    "DOCXExtractor",
    "PPTXExtractor",
    "ImageFileExtractor",
    "XLSXExtractor",
    "flatten_workbook",
    "ExtractedContent",
    # Cloud OCR (conditionally available)
    "CloudOCRExtractor",
    "AWSTextractExtractor",
    "GCPVisionExtractor",
    "AzureDocIntelligenceExtractor",
    "MathpixExtractor",
    "LlamaParseExtractor",
    "HybridExtractor",
    "CloudOCRFactory",
]

# Optional helpers above may be missing; keep `from waveflowdb_client import *` working without them.
__all__ = [name for name in __all__ if name in globals()]