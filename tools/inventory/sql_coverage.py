"""How many source queries translator.sql converts, why the rest fail, and which UC tables they map to.

Usage (repo root, after `python -m translator.extract`):
    .venv/Scripts/python tools/inventory/sql_coverage.py
Writes metadata/sql_coverage.json and metadata/schema_usage.json.
"""
import collections
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from translator.java_expr import Env  # noqa: E402
from translator.model import connection_schema, context_values, load_jobs  # noqa: E402
from translator.sql import SqlUnsupported, convert, uc_location  # noqa: E402


def main():
    total = ok = 0
    reasons, schemas, failures = collections.Counter(), collections.Counter(), []
    for job in load_jobs():
        ctx = context_values(job)
        env = Env(context_types=job["context_types"])
        for name, node in job["nodes"].items():
            if not node["active"] or not node["type"].startswith("tPostgresql"):
                continue
            for q in node.get("queries", {}).values():
                total += 1
                schema_expr = connection_schema(job, node)
                default_schema = None
                if schema_expr:
                    m = re.fullmatch(r"\s*context\.(\w+)\s*", schema_expr)
                    default_schema = ctx.get(m.group(1)) if m else schema_expr.strip().strip('"') or None
                try:
                    r = convert(q["parts"], env, ctx, default_schema)
                    ok += 1
                    for t in r.tables:
                        schemas[t["pg"].split(".")[0].lower()] += 1
                except SqlUnsupported as exc:
                    reason = re.sub(r"'.*?'|\".*?\"|\b(Line|Col)[: ]+\d+", "...", str(exc))[:120]
                    reasons[reason] += 1
                    failures.append({"job": job["file"], "node": name, "reason": str(exc), "sql": q["template"][:2000]})
    out = {"total": total, "ok": ok, "pct": round(100 * ok / max(total, 1), 2),
           "reasons": reasons.most_common(), "failures": failures}
    (ROOT / "metadata" / "sql_coverage.json").write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    usage = []
    for s, n in schemas.most_common():
        try:
            cat, sch, status = uc_location(s)
        except SqlUnsupported:
            cat = sch = status = None
        usage.append({"pg_schema": s, "table_refs": n, "uc_catalog": cat, "uc_schema": sch, "rule": status})
    (ROOT / "metadata" / "schema_usage.json").write_text(json.dumps(usage, indent=1), encoding="utf-8")
    print("queries %d converted %d (%.2f%%)" % (total, ok, out["pct"]))
    for r, n in reasons.most_common(25):
        print("%5d  %s" % (n, r))
    print("schemas:", ", ".join("%s(%d)" % (u["pg_schema"], u["table_refs"]) for u in usage))


if __name__ == "__main__":
    main()
