"""Find where a converted query stops matching Postgres: run a job's input queries in Postgres (as Talend
sends them) and in Spark (as translated) on the same generated data, and for a query that differs, each of
its CTEs in turn, so the first differing CTE is named.

  conda run -p .conda python tests/sql_diff.py <unit job> [node ids, comma separated]
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from conftest import ROOT, strip_catalog  # noqa: E402  (sets sys.path)

import sqlglot  # noqa: E402
from sqlglot import exp  # noqa: E402

import run_side_by_side_batch as batch  # noqa: E402
import synth  # noqa: E402
from sbs_harness import SideBySide, _rows, lt  # noqa: E402
from translator.java_expr import Env  # noqa: E402
from translator.sql import SqlUnsupported, convert  # noqa: E402

WATERMARK = "2020-01-01 00:00:00.000"


def spark_sql(pg_sql):
    """Postgres text -> the Spark SQL our notebook would run (catalog stripped for the local metastore)."""
    r = convert([{"s": pg_sql}], Env(), {})
    return strip_catalog(eval(r.code, {"env": "local"}))      # noqa: S307 - our own generated f-string


def compare(spark, pg_sql, label):
    try:
        a = lt.psql(pg_sql, csv_out=True)
    except RuntimeError as exc:
        print("  %-40s postgres error: %s" % (label, str(exc).splitlines()[0][:150]))
        return None
    try:
        b = [r.asDict() for r in spark.sql(spark_sql(pg_sql)).collect()]
    except (SqlUnsupported, Exception) as exc:              # noqa: BLE001
        print("  %-40s spark error: %s" % (label, str(exc).splitlines()[0][:150]))
        return None
    cols = list(a[0]) if a else (list(b[0]) if b else [])
    ra, rb = _rows(a, cols), _rows([dict(zip(cols, r.values())) for r in b], cols)
    same = ra == rb
    print("  %-40s %s  (postgres %d rows, spark %d rows)" % (label, "same" if same else "DIFFERENT", len(ra), len(rb)))
    if not same:
        for x in ra[:3]:
            print("      pg   ", str(x)[:260])
        for x in rb[:3]:
            print("      spark", str(x)[:260])
    return same


def main(job, nodes=None):
    units = {u["job"]: u for u in json.loads((ROOT / "build/sbs/units_wave_0.json").read_text())["units"]}
    spark = batch.spark_session()
    sbs = SideBySide(spark, None, None, units[job]["jobs"])
    batch.seed_previous_run(sbs)
    sbs.create()
    types = {k: t for j in sbs.jobs.values() for k, t in j["context_types"].items()}
    ctx = {k: (sbs.ctx.get(k) if sbs.ctx.get(k) not in (None, "") else
               (WATERMARK if "Date" in str(types.get(k)) or "date" in k.lower() else "0"))
           for k in set(sbs.ctx) | set(types)}
    for jn, j in sbs.jobs.items():
        for name, node in j["nodes"].items():
            if not node["active"] or node["type"] != "tPostgresqlInput" or (nodes and name not in nodes):
                continue
            for q in node.get("queries", {}).values():
                sql = synth.fill(q["parts"], ctx, jn, {})
                print("%s %s" % (jn, name))
                if compare(spark, sql, "whole query") is not False:
                    continue
                tree = sqlglot.parse_one(sql, read="postgres")
                if isinstance(tree, exp.Union):
                    branches, u = [], tree
                    while isinstance(u, exp.Union):
                        branches.insert(0, u.expression)
                        u = u.this
                    branches.insert(0, u)
                    for i, b in enumerate(branches, 1):
                        compare(spark, b.sql(dialect="postgres"), "UNION branch %d" % i)
                    continue
                with_ = tree.args.get("with_") or tree.args.get("with")
                for i, cte in enumerate(with_.expressions if with_ else []):
                    head = exp.With(expressions=[c.copy() for c in with_.expressions[:i + 1]])
                    probe = exp.select("*").from_(exp.Table(this=cte.args["alias"].this.copy()))   # keep quoting
                    probe.set("with_" if "with_" in tree.args else "with", head)
                    if compare(spark, probe.sql(dialect="postgres"), "CTE " + cte.alias_or_name) is False:
                        break


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2].split(",") if len(sys.argv) > 2 else None)
