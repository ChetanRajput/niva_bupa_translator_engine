"""Talend settings the translator never looks at: back-test for silently dropped behaviour.

  conda run -p .conda python tools/inventory/ignored_settings.py [--all]

For every component type the translator converts, lists each parameter / table that (a) is set to something
other than its most common value in at least one job and (b) is not named in that component's writer (the w_ / it_
function, the codegen functions it calls, and the shared model / sql / java modules). Those are the places where
a Talend job can behave differently from its notebook without a stub or todo entry (like ADD_COLS was).
Writes build/ignored_settings.json; prints the list sorted by how many jobs set it. Params that only affect
Talend's runtime or UI are listed in NOT_BEHAVIOUR (hidden unless --all); review that list, not just the output.
"""
import ast
import collections
import inspect
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
import translator.codegen as cg  # noqa: E402
from translator.codegen import ITERATORS, NON_DELTA, NOOP, WRITERS  # noqa: E402
from translator.model import load_jobs  # noqa: E402

SHARED = ("model.py", "sql.py", "java_expr.py", "java_stmt.py")

# Settings that do not change what a job reads, writes or computes (Talend runtime/UI/connection plumbing)
NOT_BEHAVIOUR = re.compile(
    r"^(UNIQUE_NAME|LABEL|CONNECTION_FORMAT|PROPERTY|PROPERTY_TYPE|REPOSITORY_.*|SCHEMA|SCHEMA_TYPE|SCHEMA_REJECT|"
    r"TSTATCATCHER_STATS|START|STARTABLE|SUBTREE_START|END_OF_FLOW|ACTIVATE|DUMMY|INFORMATION|COMMENT|"
    r"HOST|PORT|DBNAME|DB_VERSION|USER|PASS|JDBC_URL|DRIVER.*|ENCODING|PROPERTIES|USE_EXISTING_CONNECTION|"
    r"CONNECTION|TYPE|DBTYPE|NOTE|HINT|HELP|LOG4J_.*|PARALLELIZE.*|USE_HINT_OPTIONS|HINTS|"
    r"COMMIT_EVERY|BATCH_SIZE|USE_BATCH_SIZE|USE_CURSOR|CURSOR_SIZE|"
    r"LINK_STYLE|PREVIOUS_.*|UPDATE_COMPONENTS|MEMO_.*|.*_SHOW|VERSION|FAMILY)$")
NAME = re.compile(r"[A-Z][A-Z0-9_]{2,}")


def reachable_source(fn):
    """Source of fn plus every codegen function it calls, transitively."""
    seen, todo, parts = set(), [fn], []
    while todo:
        f = todo.pop()
        if f.__name__ in seen:
            continue
        seen.add(f.__name__)
        src = inspect.getsource(f)
        parts.append(src)
        for n in ast.walk(ast.parse(src)):
            if isinstance(n, ast.Name) and callable(getattr(cg, n.id, None)) and inspect.isfunction(getattr(cg, n.id)) \
                    and getattr(cg, n.id).__module__ == cg.__name__:
                todo.append(getattr(cg, n.id))
    return "\n".join(parts)


def main(argv):
    shared = set(NAME.findall("\n".join((ROOT / "translator" / f).read_text(encoding="utf-8") for f in SHARED)))
    named = {t: set(NAME.findall(reachable_source(w))) | shared for t, w in {**WRITERS, **ITERATORS}.items()}
    values = collections.defaultdict(collections.Counter)      # (type, key) -> value counts
    jobs_with = collections.defaultdict(set)
    for job in load_jobs():
        for node in job["nodes"].values():
            t = node["type"]
            if t not in named:      # no writer: already a stub (or a NOOP / non-Delta component)
                continue
            for k, v in (node.get("params") or {}).items():
                values[(t, k)][json.dumps(v, sort_keys=True)] += 1
                jobs_with[(t, k, json.dumps(v, sort_keys=True))].add(job["file"])
            for k, rows in (node.get("tables") or {}).items():
                v = json.dumps(rows, sort_keys=True) if rows else "[]"
                values[(t, "table:" + k)][v] += 1
                jobs_with[(t, "table:" + k, v)].add(job["file"])
    out = []
    for (t, k), counts in values.items():
        bare = k.split(":", 1)[-1]
        if bare in named[t] or (NOT_BEHAVIOUR.match(bare) and "--all" not in argv):
            continue
        common, _ = counts.most_common(1)[0]
        if k.startswith("table:"):
            common = "[]"
        off = {v: n for v, n in counts.items() if v != common}
        if not off:
            continue
        jobs = set().union(*[jobs_with[(t, k, v)] for v in off])
        out.append({"component": t, "setting": k, "usual": common[:80], "jobs": len(jobs),
                    "examples": [v[:160] for v, _ in sorted(off.items(), key=lambda x: -x[1])[:3]],
                    "job_files": sorted(jobs)[:10]})
    out.sort(key=lambda r: (-r["jobs"], r["component"], r["setting"]))
    (ROOT / "build" / "ignored_settings.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    for r in out:
        print("%4d jobs  %-24s %-34s usual=%s  e.g. %s" % (r["jobs"], r["component"], r["setting"], r["usual"][:30],
                                                          r["examples"][0][:70]))
    print(len(out), "settings never read by the translator")


if __name__ == "__main__":
    main(sys.argv[1:])
