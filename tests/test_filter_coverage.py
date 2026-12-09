from waveflowdb_client import UploadCancelled, filter_coverage


def _reply(**stats):
    return {"reply": {"docs": {"filter_stats": stats, "warnings": ["raise TOP"]}}}


def test_none_without_stats():
    assert filter_coverage(None) is None
    assert filter_coverage({"reply": {"docs": {}}}) is None


def test_full_with_int_matches():
    c = filter_coverage(_reply(mode="filter_then_rank", coverage="full", matches=3, shown=3))
    assert c["full"] and c["total_known"] and c["at_least"] == 3


def test_lower_bound_matches():
    c = filter_coverage(_reply(coverage="approximate", matches="25+", shown=25))
    assert not c["full"] and not c["total_known"] and c["at_least"] == 25
    assert c["warnings"] == ["raise TOP"]


def test_upload_cancelled_exported():
    assert issubclass(UploadCancelled, Exception)
