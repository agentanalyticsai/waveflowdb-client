"""File names: the one rule for the names the node stores and the names FROM accepts.

A stored name is the uploaded name cleaned by stored_name(): lower case, accents in NFC form; the characters a file system forbids
(< > : " / \\ | ? * and control characters) become _, spaces become _. Every other character is kept:
letters in any language, digits, . - ( ) & # + ' and so on. FROM takes exactly those names.

Refused at upload: a name holding a comma (the separator of FROM names), and two different names of one upload
that are the same document (document_key: same stored name without extension, case ignored, accents in NFC form).

The SDK carries this file as waveflowdb_client/names.py; a test checks the two behave the same.
"""
import os
import re
import unicodedata

UNSAFE_CLASS = r'<>:"/\\|?*\x00-\x1F'                      # replaced by _ when a name is stored
FROM_SEPARATOR = ","
FROM_NAME_RE = re.compile(r'[^\s,' + UNSAFE_CLASS + r']+')  # one FROM name: a stored name
WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
_PART = re.compile(r"(.+)_part\d+", re.IGNORECASE)


def stored_name(fname: str, max_len: int = 255) -> str:
    """The name a file is stored under: lower case, accents in one form (Unicode NFC), characters a file system forbids
    and spaces become _, runs of _ become one, . _ - and spaces are trimmed from the ends, a Windows device name
    (con, nul, com1 ...) gets a leading _. So Report.txt and report.txt, or an accented name typed on Windows and on a
    Mac, are one name."""
    name = unicodedata.normalize("NFC", str(fname)).lower().strip()
    if not name:
        return "unnamed_file"
    name = re.sub("[" + UNSAFE_CLASS + "]", "_", name)
    name = re.sub(r"\s+", "_", name)
    name = re.sub(r"_+", "_", name)
    stem, ext = os.path.splitext(name.strip("._- "))
    name = stem.strip("._- ") + ext                      # "-draft plan-.txt" -> "draft_plan.txt": the name's own ends
    if not stem.strip("._- "):
        return "unnamed_file"
    if os.path.splitext(name)[0].upper() in WINDOWS_RESERVED:
        name = f"_{name}"
    return name[:max_len]


def document_key(fname: str) -> str:
    """Two files are the same document when their keys are equal: the stored name without extension and without a
    _partN suffix, compared the way FROM finds it (case ignored) and with accents in one form (Unicode NFC, so an
    accented letter typed on Windows and the same letter from a Mac compare equal)."""
    stem = os.path.splitext(stored_name(os.path.basename(str(fname))))[0]
    m = _PART.fullmatch(stem)
    if m:
        stem = m.group(1)
    return unicodedata.normalize("NFC", stem).casefold()


# Column names (CSV / XLSX headers): the same rule, plus the characters a filter uses as syntax
# ({sales:>=1000}, {qty:[1 TO 5]}, {a:x} AND {b:y}), so any stored column can be named in a filter.
COLUMN_UNSAFE_CLASS = UNSAFE_CLASS + r"\s{}\[\](),~=!'`"
COLUMN_NAME_RE = re.compile(r"[^:" + COLUMN_UNSAFE_CLASS + r"]+")   # one column name in a filter


_COLUMN_UNSAFE_RUN = re.compile("[" + COLUMN_UNSAFE_CLASS + "]+")
_UNDERSCORES = re.compile(r"_+")


def column_name(raw) -> str:
    """The name a column is stored under: lower case, accents in NFC, unsafe and filter-syntax characters and runs of
    spaces become one _, _ trimmed at the ends ("ORDER NUMBER" -> "order_number", "Préço (R$)" -> "préço_r$").
    Every other character is kept, letters in any language included. "" when nothing is left."""
    s = unicodedata.normalize("NFC", str(raw)).lower()
    s = _COLUMN_UNSAFE_RUN.sub("_", s)
    return _UNDERSCORES.sub("_", s).strip("_")


def name_problem(stored: str):
    """Why a stored (cleaned) name could not be used in FROM, or None."""
    if FROM_SEPARATOR in str(stored):
        return "a comma separates names in FROM, so a file name cannot hold one"
    return None


def duplicate_names(names):
    """{document key: [the different names that share it]} for names of one upload that would be stored as, or found
    by FROM as, the same document. Parts of one document (report_part1.txt, report_part2.txt) are not duplicates."""
    groups, parts_seen = {}, set()
    for n in names:
        b = os.path.basename(str(n))
        m = _PART.fullmatch(os.path.splitext(b)[0])
        g = groups.setdefault(document_key(b), [])
        if m:
            part = unicodedata.normalize("NFC", os.path.splitext(stored_name(b))[0]).casefold()
            if part in parts_seen:               # the same part twice: two documents sent under one name
                g.append(m.group(1))
            else:
                parts_seen.add(part)
                if m.group(1) not in g:          # the other parts of one document count once
                    g.append(m.group(1))
        else:
            g.append(b)                          # the same name twice is a duplicate too
    return {k: sorted(v) for k, v in groups.items() if len(v) > 1}
