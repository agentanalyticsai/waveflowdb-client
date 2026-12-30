"""The guard must block the December 2026 attack pattern and leave normal code alone."""
import subprocess
import sys
from pathlib import Path

import pytest

GUARD = Path(__file__).resolve().parents[1] / "scripts" / "repo_guard.py"
IGNORES = ".env\n.vscode/\n"


def _git(repo, *args):
    identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
    return subprocess.run(["git", *identity, *args], cwd=str(repo), check=True, stdout=subprocess.PIPE).stdout.decode().strip()


def _commit(repo, files, remove=()):
    for name, text in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    for name in remove:
        (repo / name).unlink()
    _git(repo, "add", "-A", "-f")
    _git(repo, "commit", "-q", "-m", "change")
    return _git(repo, "rev-parse", "HEAD")


def _guard(repo, *args):
    done = subprocess.run([sys.executable, str(GUARD), *args], cwd=str(repo), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return done.returncode, done.stdout.decode()


@pytest.fixture
def repo(tmp_path):
    _git(tmp_path, "init", "-q")
    _commit(tmp_path, {".gitignore": IGNORES, "app.py": "print('hello')\n"})
    return tmp_path


def test_clean_repo_passes(repo):
    _commit(repo, {"examples/.env.example": "API_KEY=\n", "pkg/environment.py": "x = 1\n"})
    code, out = _guard(repo)
    assert code == 0, out


@pytest.mark.parametrize("name", [
    ".vscode/tasks.json", "sub/.vscode/settings.json", ".idea/x.xml", ".env", ".env.production", "certs/server.pem",
    "id_rsa", "config.bat", "node_modules/a/index.js", "public/fa-solid-400.woff2", "app.log",
])
def test_unwanted_files_are_blocked(repo, name):
    _commit(repo, {name: "x\n"})
    code, out = _guard(repo)
    assert code == 1 and name in out


@pytest.mark.parametrize("text", [
    '"runOn": "folder' + 'Open"', "method = 'eth_get" + "TransactionByHash'", "\t" * 300 + "run()", "x" * 6000,
    "-----BEGIN RSA PRIVATE" + " KEY-----", "token = 'gh" + "p_" + "a" * 36 + "'", "a\0b",
])
def test_suspicious_content_is_blocked(repo, text):
    _commit(repo, {"helper.py": text + "\n"})
    code, out = _guard(repo)
    assert code == 1 and "helper.py" in out


def test_malware_added_then_deleted_is_still_found(repo):
    base = _git(repo, "rev-parse", "HEAD")
    _commit(repo, {".vscode/tasks.json": "{}\n"})
    _commit(repo, {"app.py": "print('bye')\n"}, remove=[".vscode/tasks.json"])
    assert _guard(repo)[0] == 0
    assert _guard(repo, "--base", base)[0] == 1


def test_gitignore_rules_cannot_be_removed(repo):
    _commit(repo, {".gitignore": ".vscode/\n"})
    code, out = _guard(repo)
    assert code == 1 and "must contain .env" in out


def test_bad_base_does_not_pass(repo):
    assert _guard(repo, "--base", "0" * 40)[0] == 2
