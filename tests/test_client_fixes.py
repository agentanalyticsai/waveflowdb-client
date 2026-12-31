"""Offline regression tests for client fixes: no server, HTTP calls are replaced."""
from waveflowdb_client import VectorLakeClient


def _client(tmp_path, **kw):
    return VectorLakeClient(api_key="test-key", vector_lake_path=str(tmp_path), log_dir=str(tmp_path / "logs"), **kw)


def _capture(client, monkeypatch):
    sent = []
    monkeypatch.setattr(client, "_make_request", lambda endpoint, payload, *a, **k: sent.append(payload) or {"message": "ok"})
    return sent


def test_delete_sends_names_without_known_extension(tmp_path, monkeypatch):
    client = _client(tmp_path, allowed_extensions=["txt", "pdf"])
    sent = _capture(client, monkeypatch)
    client.delete_documents(None, "ns", ["faq.pdf", "dir/Notes.TXT", "report", "notes.v2", "slides.pptx"])
    # known extensions removed (defaults count too); a bare name or a dotted stem is sent unchanged
    assert sent[0]["files_name"] == ["faq", "Notes", "report", "notes.v2", "slides"]


def test_delete_refuses_part_names_before_sending(tmp_path, monkeypatch):
    client = _client(tmp_path)
    sent = _capture(client, monkeypatch)
    res = client.delete_documents(None, "ns", ["faq_part1.txt"])
    assert res["error"] == "ValidationError"
    assert sent == []


def test_list_metadata_is_merged_onto_defaults(tmp_path, monkeypatch):
    client = _client(tmp_path)
    sent = []
    monkeypatch.setattr(client, "_make_request", lambda endpoint, payload, *a, **k: sent.append(payload) or {"message": "ok"})
    client.add_documents(None, "ns", files_name=["a.txt", "b.txt"], files_data=["one", "two"],
                         files_meta=[{"author": "alice"}, {"author": "bob", "extension": "md"}])
    meta = next(p for p in sent if "files_meta" in p)["files_meta"]
    assert meta[0]["author"] == "alice" and meta[0]["extension"] == "txt" and "timestamp" in meta[0]
    assert meta[1]["extension"] == "md"                                  # caller's value wins over the default


def test_sequential_upload_calls_on_batch_success(tmp_path, monkeypatch):
    (tmp_path / "doc.txt").write_text("hello world", encoding="utf-8")
    client = _client(tmp_path)
    monkeypatch.setattr(client, "_apply_server_limits", lambda: {})
    monkeypatch.setattr(client, "_make_request", lambda *a, **k: {"message": "ok"})

    def fake_send(endpoint, payload, operation, batch_num):
        stems = sorted({n.rsplit("_part", 1)[0] for n in payload["files_name"]})
        return {"message": "ok", "_outcome": {"promoted": stems, "skipped": {}, "staged": {}, "conflicts": [],
                                               "failed": [], "unsent": [], "hard_error": None}}

    monkeypatch.setattr(client, "_send_batch", fake_send)
    calls = []
    client.add_documents(None, "ns", files=["doc.txt"], processing_mode="sequential", batch_delay=0,
                         on_batch_success=calls.append)
    assert calls and any(n.startswith("doc_part") for n in calls[0])


def test_image_ocr_text_is_uploaded_once(monkeypatch, tmp_path):
    from pathlib import Path
    from types import SimpleNamespace
    from waveflowdb_client import extractors

    # stand-ins for Pillow and pytesseract: the test checks how the result is assembled, not OCR itself
    monkeypatch.setattr(extractors, "Image", SimpleNamespace(open=lambda p: SimpleNamespace(format="PNG", size=(1, 1))))
    monkeypatch.setattr(extractors, "pytesseract", object())
    monkeypatch.setattr(extractors.ImageFileExtractor, "_ocr_image", lambda self, img: "INVOICE 42")
    result = extractors.ImageFileExtractor(enable_ocr=True).extract(Path(tmp_path / "scan.png"))
    assert result.full_text.count("INVOICE 42") == 1
    assert extractors.list_image_regions(result.full_text)[0]["source"] == "scan.png"


# ── Index.query: VQL FROM / CONTAINS with filter=False is sent as a filtered search ──

import logging

import pytest

from waveflowdb_client.index import Index


def _query_sent(tmp_path, monkeypatch, text, **kw):
    client = _client(tmp_path)
    sent = []
    monkeypatch.setattr(client, "get_matching_docs", lambda **k: sent.append(k) or {"message": "ok"})
    Index(client, "ns").query(text, **kw)
    return sent[0]


@pytest.mark.parametrize("text", [
    'SELECT TOP 5 FROM girlshostel_part1 WHERE QUERY IS "attendance"',
    'SELECT TOP 5 WHERE QUERY IS "attendance" CONTAINS {biometric}',
    'SELECT TOP 5 FROM girlshostel_part1 WHERE QUERY IS "attendance" CONTAINS {biometric}',
])
def test_query_from_or_contains_switches_to_filtered_search(tmp_path, monkeypatch, caplog, text):
    with caplog.at_level(logging.INFO, logger="waveflowdb_client.index"):
        sent = _query_sent(tmp_path, monkeypatch, text, top_k=5)
    assert sent["hybrid_filter"] is True
    assert sent["search_type"] == "flat_filter"
    assert sent["query"] == text                                           # the VQL itself is sent unchanged
    assert any("filter=True" in r.getMessage() for r in caplog.records)


def test_query_from_keeps_callers_search_type(tmp_path, monkeypatch):
    sent = _query_sent(tmp_path, monkeypatch, 'SELECT TOP 5 FROM girlshostel_part1 WHERE QUERY IS "attendance"',
                       search_type="flat")
    assert sent["hybrid_filter"] is True and sent["search_type"] == "flat"


@pytest.mark.parametrize("text", [
    'SELECT TOP 5 WHERE QUERY IS "attendance"',                            # VQL with neither clause
    "When do I record biometric attendance?",                              # a plain question
])
def test_query_without_from_or_contains_is_unchanged(tmp_path, monkeypatch, caplog, text):
    with caplog.at_level(logging.INFO, logger="waveflowdb_client.index"):
        sent = _query_sent(tmp_path, monkeypatch, text)
    assert sent["hybrid_filter"] is False and sent["search_type"] is None
    assert not any("filter=True" in r.getMessage() for r in caplog.records)
