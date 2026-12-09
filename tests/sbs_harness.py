"""Side-by-side harness: one job (with its tRunJob children) run by real Talend and by our notebooks on the
same synthetic source rows, then every table the job writes is compared.

Talend: built zip (tools/talend_headless/talend_build.py), local Postgres, dummy SMTP, network guard.
Ours: generated notebooks on local Spark + Delta, real converted SQL (catalog prefix stripped), children in-process.
"""
from __future__ import annotations

import datetime
import re
import sys
import time
from contextlib import contextmanager
from decimal import Decimal

from conftest import ROOT, strip_catalog

sys.path.insert(0, str(ROOT / "tools" / "talend_headless"))
import local_talend as lt  # noqa: E402
import synth  # noqa: E402
from golden_harness import GoldenRun  # noqa: E402
from smtp_sink import SmtpSink  # noqa: E402
from talend_build import SMTP_SINK_PORT  # noqa: E402

RUN_IDS = ("pid", "root_pid", "father_pid")
TALEND_TO_SYNTH = {"Integer": "i32", "Long": "int", "Short": "i32", "BigDecimal": "num", "Double": "num",
                   "Float": "num", "Date": "ts", "Boolean": "bool"}


class RealRun(GoldenRun):
    """GoldenRun with real reads: the converted SQL runs on the local Delta tables."""

    def _patch(self):
        real = {n: getattr(self.cf, n) for n in ("read_sql", "run_sql")}
        super()._patch()
        run = self

        def read_sql(q):
            run.queries.append(q)
            return real["read_sql"](strip_catalog(q))

        def run_sql(q):
            run.statements.append(q)
            return real["run_sql"](strip_catalog(q))
        self.mp.setattr(self.cf, "read_sql", read_sql)
        self.mp.setattr(self.cf, "run_sql", run_sql)


TIMINGS = []          # (job, phase, seconds), printed at the end of the test session


@contextmanager
def timed(job, phase):
    t0 = time.time()
    try:
        yield
    finally:
        TIMINGS.append((job, phase, time.time() - t0))


class SideBySide:
    def __init__(self, spark, cf, monkeypatch, jobs, dynamic=None, overrides=None, values=None, n=3,
                 seed_rows=None):
        from translator.model import context_values, load_job
        self.spark, self.cf, self.mp = spark, cf, monkeypatch
        self.names = jobs
        self.jobs = {j: load_job(j) for j in jobs}
        self.ctx = {}
        for j in reversed(jobs):                    # main job's values win
            self.ctx.update(context_values(self.jobs[j]))
        self.dynamic = dynamic or {}                # Java expression -> [values] for dynamic SQL
        self.schema = synth.Schema()
        self.outputs = set()
        self._analyse()
        self.schema.finalize(overrides)
        self.rows = self.schema.rows(n, values)
        for key in self.outputs:                    # tables the jobs write start empty
            self.rows[key] = []
        for key, rows in (seed_rows or {}).items():
            self.rows[key] = rows

    # ------------------------------------------------------------------ schema
    def _default_schema(self, job, node):
        from translator.model import connection_schema
        se = connection_schema(job, node)
        m = re.fullmatch(r"\s*context\.(\w+)\s*", se or "")
        return self.ctx.get(m.group(1)) if m else (se.strip().strip('"') if se else None)

    def _analyse(self):
        for jn, job in self.jobs.items():
            for name, node in job["nodes"].items():
                if node["active"] and node["type"] == "tPostgresqlOutput":
                    schema = self._default_schema(job, node)
                    table = node["params"]["TABLE"]
                    m = re.fullmatch(r"\s*context\.(\w+)\s*", table)
                    table = self.ctx[m.group(1)] if m else table.strip().strip('"')
                    # Talend lower-cases table and column names only when this option is set on the node
                    low = str(node["params"].get("CONVERT_COLUMN_TABLE_TO_LOWERCASE", "false")).lower() == "true"
                    fix = str.lower if low else (lambda x: x)
                    t = self.schema.table(fix(schema), fix(table))
                    self.outputs.add((t.schema, t.name))
                    for c in node["schemas"][name]:
                        self.schema.add_col(t, fix(c["name"]), TALEND_TO_SYNTH.get(c["type"], "text"), strong=True)
        for jn, job in self.jobs.items():
            for name, node in job["nodes"].items():
                if not node["active"] or node["type"] not in ("tPostgresqlInput", "tPostgresqlRow"):
                    continue
                out_types = [c["type"] for c in node.get("schemas", {}).get(name, [])]
                for q in node.get("queries", {}).values():
                    exprs = [p["e"].strip() for p in q["parts"] if "e" in p and p["e"].strip() in self.dynamic]
                    variants = [{}]
                    for e in set(exprs):
                        variants = [dict(v, **{e: val}) for v in variants for val in self.dynamic[e]]
                    for dyn in variants:
                        sql = synth.fill(q["parts"], self.ctx, jn, dyn)
                        self.schema.analyse(sql, self._default_schema(job, node), out_types)
                        if node["type"] == "tPostgresqlRow":
                            ins = re.match(r'\s*insert\s+into\s+"?(\w+)"?\."?(\w+)"?', sql, re.I)
                            if ins:
                                self.outputs.add((ins.group(1), ins.group(2)))

    # ------------------------------------------------------------------ setup
    def uc_name(self, schema, table):
        from translator.sql import uc_location
        _, uc_schema, _ = uc_location(schema)
        return "%s.%s" % (uc_schema, table)

    def create(self):
        with timed(self.names[0], "setup: %d tables in Postgres + Delta" % len(self.schema.tables)):
            return self._create()

    def _create(self):
        lt.ensure_pg()
        for (schema, name), t in self.schema.tables.items():
            cols = list(t.cols.items())
            lt.psql("create schema if not exists %s; drop table if exists %s.%s cascade; create table %s.%s (%s)" % (
                lt.qi(schema), lt.qi(schema), lt.qi(name), lt.qi(schema), lt.qi(name),
                ", ".join("%s %s" % (lt.qi(c), synth.PG[ty]) for c, ty in cols)))
            rows = self.rows.get((schema, name), [])
            lt.insert_rows(schema, name, [c for c, _ in cols], [[r[c] for c, _ in cols] for r in rows],
                           quote_case=True)
            uc = self.uc_name(schema, name)
            self.spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % uc.split(".")[0])
            self.spark.sql("DROP TABLE IF EXISTS %s" % uc)
            ddl = ", ".join("`%s` %s" % (c, synth.SPARK[ty]) for c, ty in cols)
            self.spark.sql("CREATE TABLE %s (%s) USING delta" % (uc, ddl))
            if rows:
                self.spark.createDataFrame([tuple(r[c] for c, _ in cols) for r in rows], ddl) \
                    .write.format("delta").mode("append").saveAsTable(uc)
        return self

    # ------------------------------------------------------------------ run
    def run_talend(self, extra_context=None):
        keys = sorted({k for j in self.jobs.values() for k in j["context_types"]})
        local = lt.local_context(keys, self.ctx, extra_context)
        main = self.names[0]
        ctx_file = lt.RUN_ROOT / main / "context_local.csv"
        local["config_file_path"] = str(ctx_file).replace("\\", "/")
        lt.write_context_file(local, ctx_file)
        with SmtpSink(SMTP_SINK_PORT, lt.RUN_ROOT / main / "mail") as sink, timed(main, "Talend job run"):
            rc, out, blocked = lt.run_job(main, {"config_file_path": local["config_file_path"]})
        (lt.RUN_ROOT / main / "last_output.txt").write_text(out, encoding="utf-8")
        assert not blocked, "Talend tried to reach a non-local address: %s" % blocked
        self.talend_mails = sink.messages
        return rc, out

    def run_ours(self):
        self.ours = RealRun(self.spark, self.cf, self.mp, self.names, {})
        with timed(self.names[0], "our notebook run (local Spark)"):
            self.ours.run(self.names[0])
        return self.ours

    # ------------------------------------------------------------------ compare
    def compare(self, tables=None, ignore=()):
        with timed(self.names[0], "compare outputs"):
            return self._compare(tables, ignore)

    def _compare(self, tables=None, ignore=()):
        """Every output table: same rows on both sides. Returns {table: (talend_rows, our_rows)} on mismatch."""
        diffs, self.column_diffs = {}, {}
        for schema, name in sorted(tables or self.outputs):
            cols = list(self.schema.tables[(schema, name)].cols)
            pg = lt.psql("select * from %s.%s" % (lt.qi(schema), lt.qi(name)), csv_out=True)
            dl = [r.asDict() for r in self.spark.table(self.uc_name(schema, name)).collect()]
            use = [c for c in cols if c not in RUN_IDS and c not in ignore]
            a, b = _rows(pg, use), _rows(dl, use)
            if a != b or _id_shape(pg) != _id_shape(dl):
                diffs["%s.%s" % (schema, name)] = (a, b)
                self.column_diffs["%s.%s" % (schema, name)] = [
                    (use[i], x[i], y[i]) for x, y in zip(a, b) for i in range(len(use)) if x[i] != y[i]]
        return diffs


def _id_shape(rows):
    return sorted((r.get("pid") == r.get("root_pid"), r.get("pid") == r.get("father_pid"))
                  for r in rows if "pid" in r)


def _norm(v):
    """Values as comparable text: numbers normalised, timestamps to seconds, 'now' timestamps -> <now>."""
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float, Decimal)):
        return _num(str(v))
    if isinstance(v, datetime.datetime):
        d = v
    else:
        s = str(v)
        if s in ("t", "f"):
            return "true" if s == "t" else "false"
        if re.fullmatch(r"-?\d+(\.\d+)?", s):
            return _num(s)
        try:
            d = datetime.datetime.fromisoformat(s.replace("T", " ")[:26])
        except ValueError:
            return s
    if abs((d - datetime.datetime.now()).total_seconds()) < 6 * 3600:
        return "<now>"
    return d.strftime("%Y-%m-%d %H:%M:%S")


def _num(s):
    d = Decimal(s).normalize()
    return format(d, "f")


def _rows(rows, cols):
    return sorted((tuple(_norm(r.get(c)) for c in cols) for r in rows), key=lambda t: tuple(map(str, t)))
