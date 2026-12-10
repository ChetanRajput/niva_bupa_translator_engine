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
# tLogCatcher's "project" is the Studio project name: NIVA in production, LOCAL_PROJECT in the local Studio
IGNORED_COLUMNS = ("project",)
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
        self.n, self.values = n, values
        self.rows = {}
        self._generate()
        for key, rows in (seed_rows or {}).items():
            self.rows[key] = rows
        self.repairs = []
        self.frozen = set()

    def _generate(self):
        """(Re)generate source rows; tables the jobs write start empty unless seeded."""
        for key, rows in self.schema.rows(self.n, self.values).items():
            if key in self.outputs:
                self.rows.setdefault(key, [])
            else:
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
                    self.schema.fixed.add((t.schema, t.name))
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

    def create(self, repair_rounds=12):
        with timed(self.names[0], "setup: %d tables in Postgres + Delta" % len(self.schema.tables)):
            lt.ensure_pg()
            self.repair_types(repair_rounds)
            return self._create_delta()

    def repair_types(self, repair_rounds=12):
        """Create the Postgres tables, then let Postgres judge the inferred column types: run every read
        query, repair the columns its errors (and Talend type mismatches) name, regenerate, repeat."""
        self._create_pg()
        seen = {}
        for _ in range(repair_rounds):
            before = {(k, c): ty for k, t in self.schema.tables.items() for c, ty in t.cols.items()}
            for key, ty in before.items():
                seen.setdefault(key, set()).add(ty)
            if not self._repair(self._check_queries()):
                break
            for k, t in self.schema.tables.items():
                for c, ty in t.cols.items():
                    if ty != before.get((k, c)) and ty in seen.get((k, c), ()):
                        # flipping back: one query needs text, another a number -> text holding numbers, fixed
                        t.cols[c] = "text"
                        t.numeric_text.add(c)
                        t.date_text.discard(c)
                        self.frozen.add((k, c))
            self._generate()
            self._create_pg()
        return self

    def _create_pg(self):
        for (schema, name), t in self.schema.tables.items():
            cols = list(t.cols.items())
            lt.psql("create schema if not exists %s; drop table if exists %s.%s cascade; create table %s.%s (%s)" % (
                lt.qi(schema), lt.qi(schema), lt.qi(name), lt.qi(schema), lt.qi(name),
                ", ".join("%s %s" % (lt.qi(c), synth.PG[ty]) for c, ty in cols)))
            rows = self.rows.get((schema, name), [])
            lt.insert_rows(schema, name, [c for c, _ in cols], [[r.get(c) for c, _ in cols] for r in rows],
                           quote_case=True)

    # -- type repair: run every read query in Postgres; errors and Talend type mismatches name the column ----
    def _check_queries(self):
        # every context key, also those the job only sets at run time (watermarks from the control table)
        types = {k: t for j in self.jobs.values() for k, t in j["context_types"].items()}
        ctx = {k: (self.ctx.get(k) if self.ctx.get(k) not in (None, "") else
                   ("2020-01-01 00:00:00" if "Date" in str(types.get(k)) or re.search(r"date|time|_dt", k, re.I)
                    else "0"))
               for k in set(self.ctx) | set(types)}
        problems = []
        for jn, job in self.jobs.items():
            for name, node in job["nodes"].items():
                if not node["active"] or node["type"] != "tPostgresqlInput":
                    continue
                talend = [c["type"] for c in node.get("schemas", {}).get(name, [])]
                for q in node.get("queries", {}).values():
                    exprs = {p["e"].strip() for p in q["parts"] if "e" in p and p["e"].strip() in self.dynamic}
                    sql = synth.fill(q["parts"], ctx, jn, {e: self.dynamic[e][0] for e in exprs})
                    try:
                        out = lt.psql(sql, csv_out=True)
                    except RuntimeError as exc:
                        problems.append(("sql", str(exc), sql))
                        continue
                    for r in out:
                        for ttype, (key, v) in zip(talend, r.items()):
                            m = re.fullmatch(r"(\w+?)_\d+", v or "")
                            if m and (ttype in synth.NUMERIC_TALEND or ttype in ("Date", "Boolean")):
                                problems.append(("value", ttype, m.group(1)))
                            elif v and ttype in synth.NUMERIC_TALEND and not _NUMBER.fullmatch(v):
                                problems.append(("type", "num", key))      # e.g. a timestamp read as BigDecimal
                            elif v and ttype == "Boolean" and v.lower() not in ("t", "f", "true", "false"):
                                problems.append(("type", "bool", key))
        return problems

    def _cols_named(self, col):
        """Columns with this name in tables whose types are inferred (never a Talend output table, never a
        column frozen after flip-flopping)."""
        return [(t, c) for k, t in self.schema.tables.items() if k not in self.schema.fixed
                for c in t.cols if c.lower() == col.lower() and (k, c) not in self.frozen]

    def _as_text(self, col, numeric=None, date=None):
        """Make col text holding numeric-looking or date-looking values (what the SQL or Talend expects)."""
        changed = False
        for t, c in self._cols_named(col):
            was = t.cols[c]
            num = numeric if numeric is not None else was in ("int", "i32", "num")
            dat = date if date is not None else was == "ts"
            if was != "text" or (num and c not in t.numeric_text) or (dat and c not in t.date_text):
                t.cols[c] = "text"
                if num:
                    t.numeric_text.add(c)
                elif dat:
                    t.date_text.add(c)
                changed = True
        return changed

    def _retype(self, col, typ):
        changed = False
        for t, c in self._cols_named(col):
            if t.cols[c] == "text" and typ != "text":
                t.cols[c] = typ
                t.numeric_text.discard(c)
                t.date_text.discard(c)
                changed = True
        return changed

    def _force(self, col, typ):
        changed = False
        for t, c in self._cols_named(col):
            if t.cols[c] != typ:
                t.cols[c] = typ
                t.numeric_text.discard(c)
                t.date_text.discard(c)
                changed = True
        return changed

    def _repair(self, problems):
        changed = False
        for p in problems:
            if p[0] == "value":
                if p[1] == "Boolean":
                    changed |= self._force(p[2], "bool")
                else:
                    changed |= self._as_text(p[2], numeric=p[1] in synth.NUMERIC_TALEND, date=p[1] == "Date")
                continue
            if p[0] == "type":
                changed |= self._force(p[2], p[1])
                continue
            err, sql = p[1], p[2]
            m = re.search(r'invalid input syntax for type (\w[\w ]*): "(\w+?)_\d+"', err)
            if m:
                is_date = "time" in m.group(1) or m.group(1) == "date"
                changed |= self._as_text(m.group(2), numeric=not is_date, date=is_date)
                continue
            left, right = _caret_idents(err, sql)
            m = re.search(r'invalid input syntax for type (numeric|integer|bigint|smallint|double precision): "', err)
            if m:
                # a number column compared with a text literal (col <> 'N', ^ on the literal): the column is text
                line, pos = _caret_line(err, sql)
                col = re.search(r'"?(\w+)"?\s*(?:<>|!=|=|<=|>=|<|>|\bin\s*\()\s*$', line[:pos], re.I) if line else None
                if col:
                    changed |= self._force(col.group(1), "text")
                continue
            m = re.search(r"operator does not exist: (\w[\w ]*?) ([-+*/]) (\w[\w ]*)", err)
            if m:
                # arithmetic on text: the text operands are numbers
                for side, typ in ((left, m.group(1)), (right, m.group(3))):
                    if side and typ in ("text", "character varying"):
                        changed |= self._retype(side, "num")
                continue
            if re.search(r"function [\w.]*\w+\((numeric|bigint|integer|timestamp[\w ]*|date)\b", err):
                if right:
                    changed |= self._as_text(right)
                continue

            def want(other):
                if other in ("numeric", "integer", "bigint", "double precision", "smallint"):
                    return "num"
                return "ts" if "timestamp" in other or other == "date" else "text"
            m = re.search(r"COALESCE types (\w[\w ]*?) and (\w[\w ]*?) cannot be matched", err)
            if m:
                col = _coalesce_ident(err, sql)
                if col and m.group(1) in ("text", "character varying"):
                    changed |= self._retype(col, want(m.group(2)))
                elif col:
                    changed |= self._as_text(col)
                continue
            m = re.search(r"operator does not exist: (\w[\w ]*?) (=|<>|<|>|<=|>=|~~\*?|!~~) (\w[\w ]*)", err)
            if m:
                lt_, rt_ = m.group(1), m.group(3)
                text = ("text", "character varying")
                if lt_ in text and rt_ in text:
                    continue
                on_left = lt_ in text or rt_ not in text
                side, other = (left, rt_) if lt_ in text else (right, lt_) if rt_ in text else (left, None)
                if side and _caret_cast(err, on_left, sql) or (not side and on_left and right):
                    # the text side is an explicit cast (x::varchar = y): only the other side can change
                    other_side = right if on_left else left
                    if other_side:
                        changed |= self._as_text(other_side)
                    continue
                if side and other and want(other) == "num":
                    changed |= self._retype(side, "num")
                elif side and other and want(other) == "ts":
                    changed |= self._retype(side, "ts")
                elif side:
                    changed |= self._as_text(side)
        if changed:
            self.repairs.append(len(problems))
        return changed

    def _create_delta(self):
        for (schema, name), t in self.schema.tables.items():
            cols = list(t.cols.items())
            rows = self.rows.get((schema, name), [])
            uc = self.uc_name(schema, name)
            self.spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % uc.split(".")[0])
            self.spark.sql("DROP TABLE IF EXISTS %s" % uc)
            ddl = ", ".join("`%s` %s" % (c, synth.SPARK[ty]) for c, ty in cols)
            self.spark.sql("CREATE TABLE %s (%s) USING delta" % (uc, ddl))
            if rows:
                self.spark.createDataFrame([tuple(r.get(c) for c, _ in cols) for r in rows], ddl) \
                    .write.format("delta").mode("append").saveAsTable(uc)
        return self

    # ------------------------------------------------------------------ run
    def run_talend(self, extra_context=None):
        keys = sorted({k for j in self.jobs.values() for k in j["context_types"]})
        local = lt.local_context(keys, self.ctx, extra_context)
        main = self.names[0]
        ctx_file = lt.RUN_ROOT / main / "context_local.csv"
        local["config_file_path"] = str(ctx_file).replace("\\", "/")
        params = {"config_file_path": local["config_file_path"]}
        files = {",": ctx_file}
        for job in self.jobs.values():
            # implicit context load (job setting) from a file named by a context variable: our local file,
            # one per field separator
            jp = job.get("job_params", {})
            m = re.fullmatch(r"\s*context\.(\w+)\s*", jp.get("IMPLICIT_TCONTEXTLOAD_FILE", ""))
            if str(jp.get("IMPLICIT_TCONTEXTLOAD")).lower() == "true" and m:
                sep = (jp.get("FIELDSEPARATOR") or '","').strip().strip('"') or ","
                path = files.setdefault(sep, ctx_file.with_name("context_local_%d.csv" % len(files)))
                local[m.group(1)] = params[m.group(1)] = str(path).replace("\\", "/")
        for sep, path in files.items():
            lt.write_context_file(local, path, sep)
        with SmtpSink(SMTP_SINK_PORT, lt.RUN_ROOT / main / "mail") as sink, timed(main, "Talend job run"):
            rc, out, blocked = lt.run_job(main, params)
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
            use = [c for c in cols if c not in RUN_IDS and c not in IGNORED_COLUMNS and c not in ignore]
            a, b = _rows(pg, use), _rows(dl, use)
            if a != b or _id_shape(pg) != _id_shape(dl):
                diffs["%s.%s" % (schema, name)] = (a, b)
                self.column_diffs["%s.%s" % (schema, name)] = [
                    (use[i], x[i], y[i]) for x, y in zip(a, b) for i in range(len(use)) if x[i] != y[i]]
        return diffs


def _caret_line(err, sql=None):
    """(source line, caret position) of a psql error. Postgres shortens long lines to "...fragment...";
    the full line is found again in the query."""
    m = re.search(r"LINE (\d+): (.*)\n( *)\^", err)
    if not m:
        return None, None
    line, pos = m.group(2), len(m.group(3)) - len("LINE %s: " % m.group(1))
    if sql and (line.startswith("...") or line.endswith("...")):
        frag = line[3:] if line.startswith("...") else line
        frag = frag[:-3] if frag.endswith("...") else frag
        # LINE counts from the statement's start, not the text's: find the fragment instead
        full = [l.rstrip("\r") for l in sql.split("\n") if frag in l]
        if len(full) == 1:
            return full[0], full[0].find(frag) + pos - (3 if line.startswith("...") else 0)
    return line, pos


def _caret_idents(err, sql=None):
    """Column names just before and just after the ^ of a psql error: the two sides of an operator, or the
    first argument of a function."""
    line, pos = _caret_line(err, sql)
    if line is None:
        return None, None
    ident = r'(?:"?\w+"?\.)?"?(\w+)"?'
    before = re.findall(ident + r"(?:::\w+(?:\s+\w+)?)?\s*$", line[:pos])
    after = re.match(r"\s*(?:[^\w\s\"(]+\s*)?(?:\w+\s*\()?\s*" + ident, line[pos:])
    return (before[-1] if before else None), (after.group(1) if after else None)


_NUMBER = re.compile(r"-?\d+(\.\d+)?([eE][-+]?\d+)?")


def _caret_cast(err, left_side, sql=None):
    """True when the operand on that side of the ^ is written with an explicit cast (x::t or CAST(x AS t))."""
    line, pos = _caret_line(err, sql)
    if line is None:
        return False
    if left_side:
        return bool(re.search(r"(::\s*\w+(\s+\w+)?|\bas\s+\w+(\s+\w+)?\s*\))\s*$", line[:pos], re.I))
    return bool(re.match(r"\s*\S+\s*((?:\"?\w+\"?\.)?\"?\w+\"?\s*::|cast\s*\()", line[pos:], re.I))


def _coalesce_ident(err, sql=None):
    """The column a COALESCE error is about: the first argument of the COALESCE the ^ sits in."""
    line, pos = _caret_line(err, sql)
    if line is None:
        return None
    found = re.findall(r'(?i)coalesce\s*\(\s*(?:\w+\s*\(\s*)*(?:"?\w+"?\.)?"?(\w+)"?(?!\s*\()', line[:pos + 1])
    return found[-1] if found else None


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
