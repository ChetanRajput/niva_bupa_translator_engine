"""Parse every converted query with Spark's own SQL parser (catches dialect errors sqlglot lets through).

Usage (repo root):  conda run -p .conda python tools/inventory/spark_parse_check.py
Runtime values ({context.x}, {env}, ...) are replaced by dummy text before parsing.
Writes metadata/spark_parse_check.json.
"""
import ast
import collections
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from translator.java_expr import Env  # noqa: E402
from translator.model import connection_schema, context_values, load_jobs  # noqa: E402
from translator.sql import SqlUnsupported, convert  # noqa: E402


def concrete(code: str) -> str:
    """f-string source -> SQL text with every runtime field replaced by a dummy identifier."""
    body = ast.literal_eval(re.sub(r"\{(?!\{)[^{}]*\}(?!\})", "x0", code[1:]))
    return body.replace("{{", "{").replace("}}", "}")


def main():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    parser = spark._jsparkSession.sessionState().sqlParser()
    total = ok = 0
    reasons, failures = collections.Counter(), []
    for job in load_jobs():
        ctx = context_values(job)
        for name, node in job["nodes"].items():
            if not node["active"] or not node["type"].startswith("tPostgresql"):
                continue
            for q in node.get("queries", {}).values():
                schema_expr = connection_schema(job, node)
                default_schema = None
                if schema_expr:
                    m = re.fullmatch(r"\s*context\.(\w+)\s*", schema_expr)
                    default_schema = ctx.get(m.group(1)) if m else schema_expr.strip().strip('"') or None
                try:
                    code = convert(q["parts"], Env(context_types=job["context_types"]), ctx, default_schema).code
                except SqlUnsupported:
                    continue        # already a stub
                total += 1
                try:
                    parser.parsePlan(concrete(code))
                    ok += 1
                except Exception as exc:
                    msg = " ".join(str(exc).split())[:300]
                    key = re.sub(r"'[^']*'|\(line \d+, pos \d+\)", "...", msg)
                    reasons[key] += 1
                    failures.append({"job": job["file"], "node": name, "error": msg, "sql": concrete(code)[:3000]})
    out = {"parsed": total, "ok": ok, "reasons": reasons.most_common(), "failures": failures}
    (ROOT / "metadata" / "spark_parse_check.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    print("converted queries %d, Spark parser accepts %d" % (total, ok))
    for r, n in reasons.most_common(15):
        print("%5d  %s" % (n, r))


if __name__ == "__main__":
    main()
