#!/usr/bin/env python3
"""Block unwanted files and known malware patterns before they reach a shared branch.

Reads committed files through git and never runs them. Same input, same result:
no network, no AI, no scoring. Uses only the Python standard library.

    python scripts/repo_guard.py                    check every file in HEAD
    python scripts/repo_guard.py --base origin/main also check each new commit

Exit code: 0 = clean, 1 = problem found, 2 = the check itself could not run.
"""
import argparse
import re
import subprocess
import sys

# Folders that must never be committed, at any depth.
BLOCKED_DIRS = {
    ".vscode": "editor settings can run commands when the folder is opened",
    ".cursor": "editor settings",
    ".idea": "editor settings",
    ".devcontainer": "can run commands when the folder is opened",
    "node_modules": "installed packages",
    "__pycache__": "Python cache",
    ".venv": "virtual environment",
    "venv": "virtual environment",
    "dist": "build output",
    "build": "build output",
    "logs": "log files",
}
# File names that must never be committed.
BLOCKED_FILES = [
    (r"\.env(\..+)?", "may contain secrets"),
    (r".+\.(pem|key|p12|pfx)|id_(rsa|dsa|ecdsa|ed25519)", "private key"),
    (r".+\.(exe|dll|so|dylib|bat|cmd|ps1|vbs|scr)", "executable or system script"),
    (r".+\.(woff2?|ttf|otf|eot)", "font file; used elsewhere to hide malware"),
    (r".+\.(pyc|pyo|log)|\.DS_Store|Thumbs\.db", "generated file"),
]
ALLOWED_FILES = {".env.example", ".env.sample", ".env.template"}

# Split strings stop this file from matching its own rules.
BLOCKED_TEXT = [
    (r"folder" r"Open", "runs a task when the folder is opened"),
    (r"eth_get" r"TransactionByHash|ethp" r"lorer\.io|ethereum\.public" r"node", "reads code from a blockchain"),
    (r"0x87eeaf7a915e82e91c2" r"06a8d27621ae8f63eb1da", "wallet used in the December 2026 attack"),
    (r"-----BEGIN [A-Z ]*PRIVATE" r" KEY-----", "private key"),
    (r"\b(gh[pousr]_[A-Za-z0-9]{36}|github_" r"pat_[A-Za-z0-9_]{40,})", "GitHub token"),
    (r"\bAKIA[0-9A-Z]{16}\b", "AWS access key"),
    (r"\bpypi-AgE[A-Za-z0-9_-]{40,}", "PyPI token"),
    (r"[ \t]{200,}\S", "code hidden behind a long run of spaces or tabs"),
]
TEXT_RULES = [(re.compile(p.encode(), re.I if "folder" in p else 0), why) for p, why in BLOCKED_TEXT]
FILE_RULES = [(re.compile(p, re.I), why) for p, why in BLOCKED_FILES]
MAX_LINE = 5000  # longest line today is about 1,000 characters
REQUIRED_IGNORES = (".env", ".vscode/")


def git(*args):
    return subprocess.run(["git", *args], check=True, stdout=subprocess.PIPE).stdout


def check_path(path):
    *dirs, name = path.split("/")
    for d in dirs:
        if d.lower() in BLOCKED_DIRS:
            yield "blocked folder %s/ (%s)" % (d, BLOCKED_DIRS[d.lower()])
    if name.lower() in BLOCKED_DIRS:
        yield "blocked name %s (%s)" % (name, BLOCKED_DIRS[name.lower()])
    if name.lower() not in ALLOWED_FILES:
        for rule, why in FILE_RULES:
            if rule.fullmatch(name):
                yield "blocked file (%s)" % why


def check_content(data):
    if b"\0" in data:
        yield "binary file"
        return
    for number, line in enumerate(data.splitlines(), 1):
        if len(line) > MAX_LINE:
            yield "line %d: %d characters long, likely hidden or generated code" % (number, len(line))
        for rule, why in TEXT_RULES:
            if rule.search(line):
                yield "line %d: %s" % (number, why)


def files_in(commit):
    """Every (mode, blob, path) in a commit."""
    for entry in git("ls-tree", "-r", "-z", commit).split(b"\0"):
        if entry:
            meta, path = entry.split(b"\t", 1)
            mode, _, blob = meta.decode().split()
            yield mode, blob, path.decode("utf-8", "replace")


def check_commit(commit, seen):
    problems = []
    for mode, blob, path in files_in(commit):
        if (mode, blob, path) in seen:
            continue
        seen.add((mode, blob, path))
        found = list(check_path(path))
        if mode == "120000":
            found.append("symbolic link")
        elif mode == "160000":
            found.append("git submodule")
        else:
            found += check_content(git("cat-file", "blob", blob))
        problems += ["%s  %s: %s" % (commit[:7], path, p) for p in found]
    return problems


def check_ignores(commit):
    try:
        lines = git("show", commit + ":.gitignore").decode("utf-8", "replace").splitlines()
    except subprocess.CalledProcessError:
        lines = []
    present = {line.strip() for line in lines}
    return ["%s  .gitignore: must contain %s" % (commit[:7], r) for r in REQUIRED_IGNORES if r not in present]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", help="also check every commit after this one")
    parser.add_argument("--head", default="HEAD")
    args = parser.parse_args(argv)
    try:
        head = git("rev-parse", "--verify", args.head + "^{commit}").decode().strip()
        commits = [head]
        if args.base:
            # Malware added in one commit and deleted in the next stays in history, so check each one.
            commits += git("rev-list", args.base + ".." + head).decode().split()
        seen, problems = set(), check_ignores(head)
        for commit in dict.fromkeys(commits):
            problems += check_commit(commit, seen)
    except (subprocess.CalledProcessError, OSError) as error:
        print("repo guard could not run: %s" % error, file=sys.stderr)
        return 2
    if problems:
        print("Repo guard found %d problem(s):" % len(problems))
        print("\n".join("  " + p for p in problems))
        return 1
    print("Repo guard passed: %d commit(s), %d file version(s) checked." % (len(set(commits)), len(seen)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
