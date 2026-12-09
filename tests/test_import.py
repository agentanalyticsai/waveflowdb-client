import re
from pathlib import Path


def test_package_imports():
    import waveflowdb_client
    from waveflowdb_client import VectorLake, VectorLakeClient, Config, VectorLakeError  # noqa: F401

    assert waveflowdb_client.VectorLake is VectorLake


def test_version_matches_pyproject():
    # The release workflow tags from pyproject.toml; a stale __version__ would ship the wrong number.
    import waveflowdb_client

    pyproject = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    version = re.search(r'^version\s*=\s*"([^"]+)"', pyproject, re.M).group(1)
    assert waveflowdb_client.__version__ == version
