"""Run a generated notebook locally: fake source reads, real Delta writes.

* read_sql: Spark's SQL parser must accept the converted query (catches dialect errors);
  the rows come from the test, keyed by the Talend output columns of the reading node.
* run_sql (tPostgresqlRow): parse-checked and recorded, not executed (source tables are fake).
* write_delta & friends: real Delta tables, pre-created with every column the job writes.
* tSendMail recorded; time.sleep skipped; tRunJob runs the child notebook in-process.
"""
from __future__ import annotations

import datetime
import re
from decimal import Decimal
from pathlib import Path

from conftest import PATHS, ROOT, strip_catalog

OUT = (ROOT / PATHS["output_root"]).resolve()
SPARK_TYPES = {"String": "string", "Integer": "int", "Long": "bigint", "Date": "timestamp", "BigDecimal": "decimal(38,10)",
               "Double": "double", "Boolean": "boolean", "Short": "smallint", "Float": "float", "Object": "string"}


def spark_type(t):
    return SPARK_TYPES.get(t, "string")


class FakeDbutils:
    """Enough of dbutils for a child notebook: job parameters via widgets."""

    def __init__(self, params):
        self.widgets = self
        self._p = params

    def get(self, key):
        if key not in self._p:
            raise KeyError(key)
        return self._p[key]


class GoldenRun:
    def __init__(self, spark, cf, monkeypatch, job_names, reads):
        from translator.model import load_job
        self.spark, self.cf, self.mp = spark, cf, monkeypatch
        self.jobs = {n: load_job(n) for n in job_names}
        self.reads = reads              # {tuple(columns): rows | callable(query) -> rows}
        self.queries, self.statements, self.mails, self.children = [], [], [], []
        self.calls = {}
        self.types = {}
        for job in self.jobs.values():
            for name, node in job["nodes"].items():
                if node["type"] == "tPostgresqlInput":
                    cols = node.get("schemas", {}).get(name, [])
                    self.types[tuple(c["name"] for c in cols)] = [spark_type(c["type"]) for c in cols]
        self._patch()

    # -- tables ---------------------------------------------------------------
    def create_tables(self, extra_columns=None):
        from translator.java_expr import Env
        from translator.model import connection_schema, context_values
        from translator.sql import table_ref
        tables = {}
        for job in self.jobs.values():
            ctx = context_values(job)
            for name, node in job["nodes"].items():
                if not node["type"].startswith("tPostgresqlOutput") or not node["active"]:
                    continue
                p = node["params"]
                code = table_ref(connection_schema(job, node), p["TABLE"], Env(context_types=job["context_types"]), ctx).code
                s = re.sub(r"^f?\"|\"$", "", code)
                s = re.sub(r"\{context\.(\w+)\}", lambda m: ctx[m.group(1)], s)
                t = ".".join(s.split(".")[-2:])
                cols = tables.setdefault(t, {})
                for c in node["schemas"][name]:
                    cols.setdefault(c["name"].lower(), spark_type(c["type"]))
        for t, cols in (extra_columns or {}).items():
            tables.setdefault(t, {}).update(cols)
        for t, cols in tables.items():
            self.spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % t.split(".")[0])
            self.spark.sql("DROP TABLE IF EXISTS %s" % t)
            self.spark.sql("CREATE TABLE %s (%s) USING delta" % (t, ", ".join("`%s` %s" % kv for kv in cols.items())))
        self.tables = tables
        return tables

    def table(self, suffix):
        name = next(t for t in self.tables if t.endswith("." + suffix))
        return self.spark.table(name).collect()

    # -- patches --------------------------------------------------------------
    def _parse(self, sql):
        self.spark._jsparkSession.sessionState().sqlParser().parsePlan(strip_catalog(sql))

    def _patch(self):
        cf, mp, run = self.cf, self.mp, self

        class FakeQuery:
            def __init__(self, q):
                self.q = q

            def toDF(self, *cols):
                src = run.reads.get(tuple(cols), [])
                n = run.calls[tuple(cols)] = run.calls.get(tuple(cols), 0) + 1
                rows = src(self.q, n) if callable(src) else src
                types = run.types.get(tuple(cols)) or ["string"] * len(cols)
                schema = ", ".join("`%s` %s" % (c, t) for c, t in zip(cols, types))
                py_t = [{"bigint": "long", "smallint": "short"}.get(t, t) for t in types]
                return cf.fixed_flow(list(zip(cols, py_t)), rows)   # same typing path as the runtime

        def read_sql(q):
            run._parse(q)
            run.queries.append(q)
            return FakeQuery(q)

        def run_sql(q):
            run._parse(q)
            run.statements.append(q)

        orig_write, orig_create = cf.write_delta, cf.create_table_if_not_exists
        orig_by_position = cf.by_position
        mp.setattr(cf, "by_position",       # the fake query hands out rows by the Talend column list
                   lambda q, cols: q.toDF(*cols) if isinstance(q, FakeQuery) else orig_by_position(q, cols))
        mp.setattr(cf, "read_sql", read_sql)
        mp.setattr(cf, "run_sql", run_sql)
        mp.setattr(cf, "write_delta", lambda df, t, *a, **k: orig_write(df, strip_catalog(t), *a, **k))
        mp.setattr(cf, "create_table_if_not_exists", lambda df, t: orig_create(df, strip_catalog(t)))
        mp.setattr(cf, "tSendMail", lambda **kw: run.mails.append(kw) or True)
        mp.setattr(cf, "run_child_job", self._run_child)
        import time
        mp.setattr(time, "sleep", lambda s: None)

    def _run_child(self, path, context, dbutils, transmit_whole_context=True, params=None, die_on_error=True, timeout_seconds=0):
        args = self.cf.child_job_args(context, transmit_whole_context, params)
        self.children.append(Path(path).name)
        saved = dict(self.cf.globalMap)
        try:
            self.run_file(self._current_dir / (Path(path).name + ".py"), FakeDbutils(args))
        finally:
            self.cf.globalMap.clear()
            self.cf.globalMap.update(saved)

    # -- run ------------------------------------------------------------------
    def notebook(self, job_name):
        job = self.jobs[job_name]
        return OUT / job["folder"] / (job["job"] + ".py")

    def run_file(self, path, dbutils=None):
        prev = getattr(self, "_current_dir", None)
        self._current_dir = path.parent
        self.mp.chdir(path.parent)
        try:
            g = {"__name__": "__main__", "dbutils": dbutils}
            exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), g)
            return g
        finally:
            self._current_dir = prev

    def run(self, job_name):
        return self.run_file(self.notebook(job_name))


def auto_rows(columns_types, n, overrides=None, start=1):
    """Deterministic fake rows for a Talend schema: [(name, talend_type)]."""
    rows = []
    for i in range(start, start + n):
        row = []
        for name, t in columns_types:
            if name in (overrides or {}):
                o = overrides[name]
                row.append(o(i) if callable(o) else o)
            elif t in ("Integer", "Long", "Short"):
                row.append(i)
            elif t in ("BigDecimal",):
                row.append(Decimal(i * 100))
            elif t in ("Double", "Float"):
                row.append(float(i))
            elif t == "Date":
                row.append(datetime.datetime(2026, 12, 1, 10, 0, 0) + datetime.timedelta(hours=i))
            elif t == "Boolean":
                row.append(i % 2 == 0)
            else:
                row.append("%s_%d" % (name, i))
        rows.append(tuple(row))
    return rows


def node_columns(job, node):
    return [(c["name"], c["type"]) for c in job["nodes"][node]["schemas"][node]]
