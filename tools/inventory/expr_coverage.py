"""How many tMap expressions the Java expression converter handles, and why the rest fail.

Usage (from the repo root, after `python -m translator.extract`):
    .venv/Scripts/python tools/inventory/expr_coverage.py [--examples N]

Writes metadata/expr_coverage.json (every failing expression with its job/node).
"""
import collections
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from translator.java_expr import Env, Unsupported, to_column  # noqa: E402
from translator.model import flow_schemas, load_jobs  # noqa: E402


def main(examples=1):
    total, ok = 0, 0
    reasons = collections.Counter()
    failures = []
    for job in load_jobs():
        flows = flow_schemas(job)
        for name, node in job["nodes"].items():
            if "mapper" not in node or not node["active"]:
                continue
            mp = node["mapper"]
            env = Env(flows={i["name"]: flows.get(i["name"], {c: None for c in i["columns"]}) for i in mp["inputs"]},
                      vars={v["name"]: v["type"] for v in mp["vars"]}, context_types=job["context_types"])
            exprs = [("col", o["name"] + "." + c["name"], c["expr"]) for o in mp["outputs"] for c in o["columns"] if "expr" in c]
            exprs += [("var", v["name"], v["expr"]) for v in mp["vars"] if "expr" in v]
            exprs += [("filter", t["name"], t["expressionFilter"]) for t in mp["outputs"] + mp["inputs"] if t.get("expressionFilter")]
            exprs += [("key", i["name"] + "." + k["col"], k["expr"]) for i in mp["inputs"] for k in i["join_keys"]]
            for kind, where, expr in exprs:
                total += 1
                try:
                    to_column(expr, env)
                    ok += 1
                except Unsupported as exc:
                    reason = re.sub(r"'.*?'|\".*?\"", "...", str(exc))
                    reasons[(kind, reason)] += 1
                    failures.append({"job": job["file"], "node": name, "kind": kind, "where": where,
                                     "reason": str(exc), "expr": expr})
    out = {"total": total, "ok": ok, "pct": round(100 * ok / max(total, 1), 2),
           "reasons": [{"kind": k, "reason": r, "count": c} for (k, r), c in reasons.most_common()],
           "failures": failures}
    (ROOT / "metadata" / "expr_coverage.json").write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    print("total %d ok %d (%.2f%%)" % (total, ok, out["pct"]))
    shown = collections.Counter()
    for r in out["reasons"]:
        print("%5d  %-7s %s" % (r["count"], r["kind"], r["reason"]))
        for f in failures:
            if (f["kind"], re.sub(r"'.*?'|\".*?\"", "...", f["reason"])) == (r["kind"], r["reason"]) and shown[(r["kind"], r["reason"])] < examples:
                shown[(r["kind"], r["reason"])] += 1
                print("         e.g. %s %s: %s" % (f["job"].split("/")[0], f["node"], f["expr"][:140].replace("\n", " ")))


if __name__ == "__main__":
    main(int(sys.argv[sys.argv.index("--examples") + 1]) if "--examples" in sys.argv else 1)
