"""Stable IDs for todo/answers entries (the hash of the normalised source).

Java snippet normalisation is the contract given to Gemini in TASK-002
(gemini/TASK.md); keep both implementations identical.
"""
from __future__ import annotations

import hashlib
import re

_FLOW = re.compile(r"\b(row|copyOfrow)\d+\b")


def _strip_java(code: str) -> str:
    """Remove comments and collapse whitespace outside string/char literals; replace flow names."""
    out, i, n = [], 0, len(code)
    while i < n:
        ch = code[i]
        if ch in "\"'":
            j = i + 1
            while j < n and code[j] != ch:
                j += 2 if code[j] == "\\" else 1
            out.append(("L", code[i:j + 1]))
            i = j + 1
        elif code.startswith("//", i):
            j = code.find("\n", i)
            i = n if j < 0 else j
        elif code.startswith("/*", i):
            j = code.find("*/", i + 2)
            i = n if j < 0 else j + 2
        else:
            j = i
            while j < n and code[j] not in "\"'" and not code.startswith("//", j) and not code.startswith("/*", j):
                j += 1
            out.append(("C", code[i:j]))
            i = j
    text = []
    for kind, part in out:
        if kind == "C":
            part = _FLOW.sub("ROW", part)
            part = re.sub(r"\s+", " ", part)
        text.append(part)
    return re.sub(r"\s+", " ", "".join(text)).strip() if not any(k == "L" for k, _ in out) else \
        _collapse_outside_literals(out)


def _collapse_outside_literals(parts) -> str:
    buf = []
    for kind, part in parts:
        if kind == "C":
            part = re.sub(r"\s+", " ", _FLOW.sub("ROW", part))
        buf.append(part)
    s = "".join(buf)
    # trim spaces at the very ends only (spaces next to literals are already single)
    return s.strip()


def normalize_java(code: str) -> str:
    return _strip_java(code or "")


def snippet_id(code: str) -> str:
    norm = normalize_java(code)
    return "J_EMPTY" if not norm else "J" + hashlib.sha1(norm.encode("utf-8")).hexdigest()[:10]


def expr_id(expr: str) -> str:
    norm = normalize_java(expr)
    return "E" + hashlib.sha1(norm.encode("utf-8")).hexdigest()[:10]


def sql_id(template: str) -> str:
    norm = re.sub(r"\s+", " ", template).strip()
    return "S" + hashlib.sha1(norm.encode("utf-8")).hexdigest()[:10]


def node_id(job_file: str, node: str) -> str:
    return "N" + hashlib.sha1(("%s#%s" % (job_file, node)).encode("utf-8")).hexdigest()[:10]
