"""Compact job model -> Databricks notebook (.py) + Lakeflow job definition (.job.yml) + todo entries.

Usage (repo root, after `python -m translator.extract`):
    .venv/Scripts/python -m translator.codegen                 # all jobs
    .venv/Scripts/python -m translator.codegen <job name> ...  # selected jobs

Execution model (mirrors Talend's generated Java):
  * every subjob (nodes joined by data links) becomes a function sj_<start>();
  * tPrejob runs first, then entry subjobs, then tPostjob (in `finally`);
  * after a subjob's body: COMPONENT_OK / RUN_IF targets of its nodes, then
    SUBJOB_OK targets; COMPONENT_ERROR / SUBJOB_ERROR targets run when the
    body raises, and the error is re-raised (tLogCatcher sees it, job fails);
  * tLogCatcher's flow runs in main()'s `except` with one Talend-shaped row.

Never guesses: anything without a rule becomes a stub (# @@STUB:<id>@@ + raise)
and a todo.json entry. answers.json entries replace stubs on the next run.
"""
from __future__ import annotations

import json
import pprint
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

from .ids import expr_id, node_id, snippet_id, sql_id
from .java_expr import Env, Unsupported, norm_type, to_column, to_scalar
from .java_stmt import translate_block
from .model import COMPACT, connection_schema, context_values, flow_schemas, load_job, load_jobs, node_output_schema
from .sql import SqlUnsupported, convert, table_ref

ROOT = Path(__file__).resolve().parents[1]
PATHS = json.loads((ROOT / "config" / "paths.json").read_text())
OUTPUT = (ROOT / PATHS["output_root"]).resolve()
TODO_FILE = ROOT / "todo.json"
ANSWERS_FILE = ROOT / "answers.json"

TRIGGERS = {"SUBJOB_OK", "SUBJOB_ERROR", "COMPONENT_OK", "COMPONENT_ERROR", "RUN_IF", "PARALLELIZE", "SYNCHRONIZE"}
NOOP = {"tPostgresqlConnection", "tPostgresqlClose", "tPostgresqlCommit", "tPrejob", "tPostjob", "tParallelize",
        "tLibraryLoad", "tLogRow"}
NON_DELTA = re.compile(r"^(JDBC|tJDBC|tOracle|tMSSql|tMysql|tFile|tFTP|tSFTP|tREST|tHttp|tS3|tSystem)")
SECRET_CTX = re.compile(r"(?i)(pass(word)?|passwd|pwd|secret(_?key)?|token|api_?key)[_\d]*$")
# Connection settings of Talend's JDBC/SFTP components. Delta needs none of them: a job keeps one only when its
# generated code (or a child job it passes its context to) reads it, e.g. in a "connectivity failed" message.
CONN_CTX = re.compile(r"(?i)(server|port|url|host|driver|class|user(name)?)\d*$")
EMAIL_VALUE = re.compile(r"[\w.%+-]+@[\w-]+(\.[\w-]+)+")
CTX_REF = re.compile(r"""\bcontext(?:\.get\(\s*['"](\w+)['"]|\[\s*['"](\w+)['"]|\.(\w+))""")
PGP_ENCRYPT = re.compile(r"""^"pgp_sym_encrypt\(\?\s*,\s*'"\s*\+\s*context\.(\w+)\s*\+\s*"'\s*\)\s*::\s*varchar"$""", re.I)
STUB_MARK = "# @@STUB:%s@@"


@dataclass
class Gen:
    job: dict
    answers: dict
    todos: dict
    lines: list = field(default_factory=list)
    stubs: int = 0
    ctx: dict = field(default_factory=dict)
    flows: dict = field(default_factory=dict)
    gm_keys: set = field(default_factory=set)
    # Java locals declared by tJava/tJavaRow stay visible to later nodes of the same subjob
    # (Talend generates one Java method per subjob; Python function scope behaves the same).
    sj_locals: dict = field(default_factory=dict)
    current_body: list = field(default_factory=list)   # lines generated so far in the current subjob

    # -- helpers ------------------------------------------------------------
    def todo(self, tid, category, node, reason, source, extra=None):
        entry = self.todos.setdefault(tid, {
            "id": tid, "category": category, "status": "open", "reason": reason, "source": source,
            "component": self.job["nodes"].get(node, {}).get("type"), "occurrences": []})
        occ = {"job": self.job["file"], "node": node}
        if occ not in entry["occurrences"]:
            entry["occurrences"].append(occ)
        if extra:
            entry.setdefault("context", extra)
        self.stubs += 1

    def answer(self, tid):
        a = self.answers.get(tid)
        return a.get("code") if a else None

    def stub_lines(self, tid, category, node, reason, source, indent="", extra=None):
        ans = self.answer(tid)
        if ans is not None:
            return [indent + "# answer %s (%s)" % (tid, self.answers[tid].get("status", "unverified"))] + \
                   [indent + l for l in ans.splitlines()]
        self.todo(tid, category, node, reason, source, extra)
        return [indent + STUB_MARK % tid + " %s: %s" % (category, reason.replace("\n", " ")[:150]),
                indent + 'raise NotImplementedError("%s: %s %s, see todo.json")' % (tid, self.job["nodes"].get(node, {}).get("type"), node)]

    def column(self, expr, env, node, where):
        """Column code for a Java expression, or a per-expression stub call."""
        tid = expr_id(expr)
        ans = self.answer(tid)
        if ans is not None:
            return ans
        try:
            return to_column(expr, env).text
        except Unsupported as exc:
            self.todo(tid, "java_expression", node, "%s: %s" % (where, exc), expr,
                      {"flows": {k: v for k, v in env.flows.items()}, "mode": "column"})
            return '_stub("%s")' % tid

    def scalar(self, expr, env, node, where):
        tid = expr_id(expr)
        ans = self.answer(tid)
        if ans is not None:
            return ans
        try:
            return to_scalar(expr, env).text
        except Unsupported as exc:
            self.todo(tid, "java_expression", node, "%s: %s" % (where, exc), expr, {"mode": "scalar"})
            return '_stub("%s")' % tid

    def env(self, **kw):
        return Env(context_types=self.job["context_types"], locals=self.sj_locals, **kw)

    def inputs(self, name):
        return [l for l in self.job["links"] if l["to"] == name and l["type"] not in TRIGGERS and l.get("active", True)]

    def outputs(self, name):
        return [l for l in self.job["links"] if l["from"] == name and l["type"] not in TRIGGERS and l.get("active", True)]

    def schema(self, name, link=None):
        return node_output_schema(self.job["nodes"][name], name, link) or []


def df(link_name):
    return "df_" + re.sub(r"\W", "_", link_name)


def py(s):
    return repr(s)


SPARK_TYPE = {"String": "string", "Integer": "int", "Long": "long", "Short": "short", "Byte": "byte",
              "Double": "double", "Float": "float", "BigDecimal": "decimal(38,10)", "Boolean": "boolean",
              "Date": "timestamp", "Object": "string", "Character": "string", "byte[]": "binary", "List": "string",
              "Document": "string"}


def spark_schema(cols):
    return py([(c["name"], SPARK_TYPE.get(norm_type(c["type"]) or "String", "string")) for c in cols])


# ---------------------------------------------------------------------------
# Component writers: (gen, node_name, node) -> list of code lines (no indent)
# ---------------------------------------------------------------------------

def w_noop(g, name, node):
    return ["# %s %s: nothing to do on Databricks (Delta, no connections)" % (node["type"], name)]


def w_db_input(g, name, node):
    outs = g.outputs(name)
    q = node.get("queries", {}).get("QUERY")
    cols = [c["name"] for c in g.schema(name)]
    if q is None:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "table read without query", "")
    schema_expr = connection_schema(g.job, node)
    default_schema = None
    if schema_expr:
        m = re.fullmatch(r"\s*context\.(\w+)\s*", schema_expr)
        default_schema = g.ctx.get(m.group(1)) if m else schema_expr.strip().strip('"') or None
    tid = sql_id(q["template"])
    ans = g.answer(tid)
    if ans is not None:
        sql_code = ans
        lines = ["# answer %s (%s)" % (tid, g.answers[tid].get("status", "unverified"))]
    else:
        try:
            r = convert(q["parts"], g.env(), g.ctx, default_schema)
            sql_code, lines = r.code, ["# %s" % n for n in r.notes]
        except SqlUnsupported as exc:
            return g.stub_lines(tid, "sql", name, str(exc), q["template"])
    target = df(outs[0]["name"]) if outs else "_unused"
    lines.append("%s = by_position(read_sql(%s), %s)" % (target, sql_code, py(cols)))
    # ...and reads each one into its schema type (e.g. a date column into a String field)
    lines.append("%s = talend_schema(%s, %s)" % (target, target, py([(c["name"], c["type"]) for c in g.schema(name)])))
    p = node.get("params", {})
    ticked = {r.get("SCHEMA_COLUMN") for r in node.get("tables", {}).get("TRIM_COLUMN") or [] if r.get("TRIM") == "true"}
    trim = [c["name"] for c in g.schema(name) if norm_type(c["type"]) in ("String", "Character")
            and (p.get("TRIM_ALL_COLUMN") == "true" or c["name"] in ticked)]
    if trim:
        lines.append("%s = java_trim(%s, %s)  # Talend trims these on read" % (target, target, py(trim)))
    for o in outs[1:]:
        lines.append("%s = %s" % (df(o["name"]), target))
    if "%s_NB_LINE" % name in g.gm_keys:
        lines.append('globalMap["%s_NB_LINE"] = %s.count()' % (name, target))
    return lines


def target_table(g, name, node):
    p = node.get("params", {})
    schema_expr = connection_schema(g.job, node) or p.get("SCHEMA_DB")
    return table_ref(schema_expr, p.get("TABLE", '""'), g.env(), g.ctx)


def output_columns(node, cols, lower):
    """Select list a DB output writes, with its additional columns applied like Talend's createColumnList
    (db_output_bulk.skeleton): an entry applies only if REFCOL is exactly a schema column label; REPLACE puts the
    NAME column(s) in its place, with `?` in their SQL bound to the reference column's value.
    Rule only for SQL `pgp_sym_encrypt(?, context.<key>)::varchar`; anything else raises SqlUnsupported."""
    labels = {c["name"] for c in cols}
    replaced, notes = {}, []
    for r in node.get("tables", {}).get("ADD_COLS") or []:
        if r.get("REFCOL") not in labels:
            notes.append("additional column %s ignored, as in Talend: reference column %s is not in the schema"
                         % (r.get("NAME"), r.get("REFCOL")))
            continue
        m = PGP_ENCRYPT.match(r.get("SQL", "").strip())
        new = re.fullmatch(r'"(\w+)"', r.get("NAME", "").strip())
        if r.get("POS") != "REPLACE" or not m or not new:
            raise SqlUnsupported("additional column %s %s %s" % (r.get("POS"), r.get("NAME"), r.get("SQL")))
        replaced.setdefault(r["REFCOL"], []).append((new.group(1), m.group(1)))
    out = []
    for c in cols:
        for new, key in replaced.get(c["name"], [(c["name"], None)]):
            code = 'pgp_encrypt_col("%s", %s, env)' % (c["name"], py(key)) if key else 'F.col("%s")' % c["name"]
            out.append((new.lower() if lower else new, code))
    seen = set()
    for alias, _ in out if replaced else []:
        if alias.lower() in seen:
            raise SqlUnsupported("additional columns make the INSERT name column %s twice (Postgres rejects that: "
                                 "the Talend job fails here too)" % alias)
        seen.add(alias.lower())
    return ", ".join('%s.alias("%s")' % (code, alias) for alias, code in out), notes


def w_db_output(g, name, node):
    p = node.get("params", {})
    ins = g.inputs(name)
    if not ins:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "output without input flow", "")
    try:
        t = target_table(g, name, node)
    except SqlUnsupported as exc:
        labels = {c["name"] for c in g.schema(name) or g.schema(ins[0]["from"], ins[0]["name"])}
        enc = sorted({r.get("REFCOL") for r in node.get("tables", {}).get("ADD_COLS") or []
                      if "pgp_sym_encrypt" in r.get("SQL", "") and r.get("REFCOL") in labels})
        also = " (the answer must also encrypt %s: use pgp_encrypt_col, docs/DECISIONS.md P8)" % ", ".join(enc) if enc else ""
        return g.stub_lines(node_id(g.job["file"], name), "target_table", name, str(exc) + also, p.get("TABLE", ""))
    cols = g.schema(name) or g.schema(ins[0]["from"], ins[0]["name"])
    lower = p.get("CONVERT_COLUMN_TABLE_TO_LOWERCASE") == "true"
    try:
        written, notes = output_columns(node, cols, lower)
    except SqlUnsupported as exc:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, str(exc),
                            json.dumps(node.get("tables", {}).get("ADD_COLS")))
    action = p.get("DATA_ACTION", "INSERT")
    if p.get("USE_FIELD_OPTIONS") == "true":
        keys = [r["SCHEMA_COLUMN"] for r in node.get("tables", {}).get("FIELD_OPTIONS", []) if r.get("UPDATE_KEY") == "true" or r.get("DELETE_KEY") == "true"]
        upd = [r["SCHEMA_COLUMN"] for r in node.get("tables", {}).get("FIELD_OPTIONS", []) if r.get("UPDATABLE") == "true"]
    else:
        keys = [c["name"] for c in cols if c.get("key")]
        upd = None
    lines = ["# %s" % n for n in notes] + ["_t = %s" % t.code]
    tact = p.get("TABLE_ACTION", "NONE")
    if tact in ("CLEAR", "TRUNCATE"):
        # DELETE FROM for both: same effect, and valid on any Delta (open-source Delta has no TRUNCATE)
        lines.append('run_sql(f"DELETE FROM {_t}")')
        lines[-1] = lines[-1].replace("DELETE FROM TABLE", "DELETE FROM")
    elif tact == "CREATE_IF_NOT_EXISTS":
        lines.append("create_table_if_not_exists(%s.select(%s), _t)" % (df(ins[0]["name"]), written))
    elif tact != "NONE":
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "TABLE_ACTION %s" % tact, tact)
    sel = written
    kname = [k.lower() if lower else k for k in keys]
    uname = [u.lower() if lower else u for u in upd] if upd else None
    lines.append("_res = write_delta(%s.select(%s), _t, %s%s%s)" % (
        df(ins[0]["name"]), sel, py(action), ", keys=%s" % py(kname) if kname or action != "INSERT" else "",
        ", update_cols=%s" % py(uname) if uname else ""))
    lines.append("for _k, _v in _res.items():")
    lines.append('    globalMap["%s_" + _k] = _v' % name)
    for o in g.outputs(name):
        lines.append("%s = %s  # %s passes its input through" % (df(o["name"]), df(ins[0]["name"]), name))
    return lines


def w_db_row(g, name, node):
    q = node.get("queries", {}).get("QUERY")
    if q is None:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "row without query", "")
    if g.inputs(name):
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tPostgresqlRow driven by an input flow", q["template"])
    tid = sql_id(q["template"])
    ans = g.answer(tid)
    if ans is not None:
        return ["# answer %s" % tid, "run_sql(%s)" % ans]
    schema_expr = connection_schema(g.job, node)
    default_schema = None
    if schema_expr:
        m = re.fullmatch(r"\s*context\.(\w+)\s*", schema_expr)
        default_schema = g.ctx.get(m.group(1)) if m else schema_expr.strip().strip('"') or None
    try:
        r = convert(q["parts"], g.env(), g.ctx, default_schema)
    except SqlUnsupported as exc:
        return g.stub_lines(tid, "sql", name, str(exc), q["template"])
    return ["# %s" % n for n in r.notes] + ["run_sql(%s)" % r.code]


def w_fixed_flow(g, name, node):
    p = node.get("params", {})
    outs = g.outputs(name)
    cols = g.schema(name)
    env = g.env(flows=g.flows)
    target = df(outs[0]["name"]) if outs else "_unused"
    if p.get("USE_INTABLE") == "true":
        # "Use Inline Table": every table row, the whole table NB_ROWS times (Talend loops nb_rows around it)
        rows = ["(%s,)" % ", ".join(g.scalar(r[c["name"]], env, name, c["name"]) if r.get(c["name"]) else "None"
                                    for c in cols) for r in node.get("tables", {}).get("INTABLE") or []]
        return ["%s = fixed_flow(%s, [%s] * int(%s))" % (target, spark_schema(cols), ", ".join(rows),
                                                        p.get("NB_ROWS", "1"))]
    if p.get("USE_SINGLEMODE") != "true" and "VALUES" not in node.get("tables", {}):
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tFixedFlowInput mode other than single row", json.dumps(p)[:300])
    values = {r["SCHEMA_COLUMN"]: r.get("VALUE") for r in node.get("tables", {}).get("VALUES", [])}
    row = ", ".join("%s" % (g.scalar(values[c["name"]], env, name, c["name"]) if values.get(c["name"]) else "None") for c in cols)
    nb = p.get("NB_ROWS", "1")
    return ["%s = fixed_flow(%s, [(%s,)] * int(%s))" % (target, spark_schema(cols), row, nb)]


def w_set_global(g, name, node):
    env = g.env(flows=g.flows)
    lines = []
    for r in node.get("tables", {}).get("VARIABLES", []):
        lines.append("globalMap[%s] = %s" % (g.scalar(r.get("KEY", '""'), env, name, "KEY"),
                                             g.scalar(r.get("VALUE", "null"), env, name, "VALUE")))
    return lines or ["pass"]


def w_java(g, name, node):
    code = node.get("params", {}).get("CODE", "")
    tid = snippet_id(code)
    ans = g.answer(tid)
    # Talend runs tJava's code once, in its begin part, before an upstream input reads any row: a row it reads
    # is still the empty struct (all null)
    pre = ["%s = dict.fromkeys(%s)  # Talend: tJava runs before %s reads its rows"
           % (l["name"], py([c["name"] for c in g.schema(l["from"])]), l["from"]) for l in g.inputs(name)]
    if ans is not None:
        return pre + ["# answer %s" % tid] + ans.splitlines()
    try:
        return pre + translate_block(code, g.env(flows=g.flows))
    except Unsupported as exc:
        return g.stub_lines(tid, "java_block", name, str(exc), code)


def w_java_row(g, name, node):
    """Per-row Java on the driver (Talend runs tJavaRow row by row too)."""
    code = node.get("params", {}).get("CODE", "")
    ins, outs = g.inputs(name), g.outputs(name)
    if not ins:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tJavaRow without input", code)
    src = ins[0]["name"]
    out_cols = g.schema(name)
    tid = snippet_id(code)
    ans = g.answer(tid)
    env = g.env(flows=g.flows, row_alias={"input_row": src, "output_row": src})
    if ans is not None:
        body = ["# answer %s" % tid] + ans.splitlines()
    else:
        try:
            body = translate_block(code, env)
        except Unsupported as exc:
            return g.stub_lines(tid, "java_block", name, str(exc), code,
                                extra={"input_flow": src, "input_columns": g.flows.get(src), "output_columns": [c["name"] for c in out_cols]})
    lines = []
    # Talend keeps the current row of every upstream flow in scope (rowN structs); bind the ones the
    # code reads. Exact only for single-row flows, so single_row() fails loudly otherwise.
    for other in sorted(set(re.findall(r"\b(\w+)\.\w+", code)) & (set(g.flows) - {src})):
        if re.search(r"\b%s\s*=" % re.escape(df(other)), "\n".join(g.current_body)):
            lines.append("%s = single_row(%s)  # upstream flow read by the Java code" % (re.sub(r"\W", "_", other), df(other)))
    lines += ["_rows_out = []",
              "for _r in %s.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)" % df(src),
              "    input_row = %s = _r.asDict()" % re.sub(r"\W", "_", src),
              "    output_row = {}"]
    lines += ["    " + l for l in body]
    lines.append("    _rows_out.append(tuple(output_row.get(c) for c in %s))" % py([c["name"] for c in out_cols]))
    for o in outs:
        lines.append("%s = fixed_flow(%s, _rows_out)" % (df(o["name"]), spark_schema(out_cols)))
    return lines


def w_send_mail(g, name, node):
    p = node.get("params", {})
    env = g.env(flows=g.flows)
    s = lambda k, d='""': g.scalar(p.get(k, d), env, name, k)
    call = ("tSendMail(to=%s, from_=%s, subject=%s, message=%s, smtp_host=%s, smtp_port=%s, cc=%s, bcc=%s, "
            "text_subtype=%s, auth=%s, dbutils=dbutils, env=env, die_on_error=%s)") % (
        s("TO"), s("FROM"), s("SUBJECT"), s("MESSAGE"), s("SMTP_HOST", '"mail.nivabupa.com"'),
        s("SMTP_PORT", "25"), s("CC", "null"), s("BCC", "null"), py(p.get("TEXT_SUBTYPE", "html")),
        p.get("AUTH_MODE", "NO_AUTH") != "NO_AUTH", p.get("DIE_ON_ERROR") == "true")
    ins = g.inputs(name)
    if ins:
        return ["for _r in %s.collect():  # Talend sends one mail per incoming row" % df(ins[0]["name"]),
                "    %s = _r.asDict()" % re.sub(r"\W", "_", ins[0]["name"]), "    " + call]
    return [call]


def w_die(g, name, node):
    p = node.get("params", {})
    env = g.env(flows=g.flows)
    call = "tDie(%s, %s)" % (g.scalar(p.get("MESSAGE", '"the end is near"'), env, name, "MESSAGE"),
                             g.scalar(p.get("CODE", "4"), env, name, "CODE"))
    if p.get("EXIT_JVM") != "true":
        return [call]
    # "Exit JVM immediately": Talend runs tLogCatcher, then System.exit(code) (no tPostjob, no other subjobs)
    catchers = [s for s in g.job["subjobs"] if s["kind"] == "tLogCatcher"]
    return ["try:", "    " + call, "except Exception as _die:"] + \
           ["    %s(_die)" % fn(s["start"]) for s in catchers] + \
           ["    job_exit(%s)" % g.scalar(p.get("CODE", "4"), env, name, "CODE")]


def w_uniq(g, name, node):
    ins = g.inputs(name)
    rows = node.get("tables", {}).get("UNIQUE_KEY", [])
    keys = [r["SCHEMA_COLUMN"] for r in rows if r.get("KEY_ATTRIBUTE") == "true"]
    cs = not any(r.get("CASE_SENSITIVE") != "true" for r in rows if r.get("KEY_ATTRIBUTE") == "true")
    lines = ["_uniq, _dups = tUniqRow(%s, %s, case_sensitive=%s)" % (df(ins[0]["name"]), py(keys), cs)]
    for o in g.outputs(name):
        lines.append("%s = %s" % (df(o["name"]), "_dups" if o["type"] == "DUPLICATE" else "_uniq"))
    return lines


def w_sleep(g, name, node):
    return ["import time", "time.sleep(int(%s))" % g.scalar(node.get("params", {}).get("PAUSE", "1"), g.env(), name, "PAUSE")]


def w_run_job(g, name, node):
    p = node.get("params", {})
    child = next((c for c in g.job["summary"]["children"] if c["node"] == name), None)
    if not child or not child.get("job"):
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tRunJob child not resolved", json.dumps(p)[:200])
    env = g.env(flows=g.flows)
    params = {r.get("PARAM_NAME_COLUMN", ""): g.scalar(r.get("PARAM_VALUE_COLUMN", "null"), env, name, "context param")
              for r in node.get("tables", {}).get("CONTEXTPARAMS", []) if r.get("PARAM_NAME_COLUMN")}
    whole = p.get("TRANSMIT_WHOLE_CONTEXT") == "true"
    path = "./" + child["job"]
    return ["run_child_job(%s, context, dbutils, transmit_whole_context=%s, params={%s}, die_on_error=%s)" % (
        py(path), whole, ", ".join("%s: %s" % (py(k), v) for k, v in params.items()), p.get("DIE_CHILD_ERROR") == "true")]


def w_tmap(g, name, node):
    mp = node["mapper"]
    ins = {l["name"]: l for l in g.inputs(name)}
    main = mp["inputs"][0]
    if main["name"] not in ins:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tMap main input %s is not connected" % main["name"], "")
    if any(o.get("rejectInnerJoin") for o in mp["outputs"]) and any(i.get("innerJoin") for i in mp["inputs"][1:]):
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "inner-join reject output", json.dumps(mp)[:500])
    flows = {i["name"]: g.flows.get(i["name"], {c: None for c in i["columns"]}) for i in mp["inputs"]}
    env = g.env(flows=flows, vars={v["name"]: v["type"] for v in mp["vars"]})
    lines = ["_m = %s.alias(%s)" % (df(main["name"]), py(main["name"]))]
    if main.get("expressionFilter"):
        lines.append("_m = _m.filter(%s)" % g.column(main["expressionFilter"], env, name, "main filter"))
    for lk in mp["inputs"][1:]:
        if lk["name"] not in ins:
            return g.stub_lines(node_id(g.job["file"], name), "component", name, "lookup %s not connected" % lk["name"], "")
        mode = lk.get("matchingMode", "UNIQUE_MATCH")
        lk_env = g.env(flows={lk["name"]: flows[lk["name"]]})
        lines.append("_lk = %s.alias(%s)" % (df(lk["name"]), py(lk["name"])))
        if lk.get("expressionFilter"):
            lines.append("_lk = _lk.filter(%s)" % g.column(lk["expressionFilter"], lk_env, name, "lookup filter"))
        if not lk["join_keys"]:
            if mode != "ALL_ROWS":
                lines.append("# lookup %s has no join keys: Talend joins every row (cross join)" % lk["name"])
            lines.append("_m = _m.crossJoin(_lk)")
            continue
        conds = ['(%s).eqNullSafe(F.col("%s.%s"))' % (g.column(k["expr"], env, name, "join key %s" % k["col"]), lk["name"], k["col"])
                 for k in lk["join_keys"]]
        if mode in ("UNIQUE_MATCH", "LAST_MATCH", "FIRST_MATCH"):
            lines.append("_lk = dedupe_lookup(_lk, %s, keep=%s)  # tMap %s" % (
                py([k["col"] for k in lk["join_keys"]]), py("first" if mode == "FIRST_MATCH" else "last"), mode))
        lines.append("_m = _m.join(_lk, %s, %s)" % (" & ".join(conds), py("inner" if lk.get("innerJoin") else "left")))
    for v in mp["vars"]:
        if "expr" in v:
            lines.append('_m = _m.withColumn("__var_%s", %s)' % (v["name"], g.column(v["expr"], env, name, "Var.%s" % v["name"])))
    out_links = {l["name"] for l in g.outputs(name)}
    normal_filters = []
    for o in mp["outputs"]:
        if o.get("reject"):
            continue
        normal_filters.append(g.column(o["expressionFilter"], env, name, "%s filter" % o["name"]) if o.get("expressionFilter") else None)
    for o in mp["outputs"]:
        if o["name"] not in out_links:
            lines.append("# output %s is not connected" % o["name"])
            continue
        src = "_m"
        if o.get("reject"):
            if None in normal_filters or not normal_filters:
                lines.append("%s = _m.limit(0)  # reject output: every row matched another output" % df(o["name"]))
                lines.append("%s = %s.select(%s)" % (df(o["name"]), df(o["name"]), ", ".join(
                    "%s.alias(%s)" % (g.column(c["expr"], env, name, "%s.%s" % (o["name"], c["name"])) if "expr" in c else "F.lit(None)", py(c["name"]))
                    for c in o["columns"])))
                continue
            src = "_m.filter(~(%s))" % " | ".join("F.coalesce(%s, F.lit(False))" % f for f in normal_filters)
        elif o.get("expressionFilter"):
            src = "_m.filter(%s)" % g.column(o["expressionFilter"], env, name, "%s filter" % o["name"])
        cols = ",\n    ".join("%s.alias(%s)" % (
            g.column(c["expr"], env, name, "%s.%s" % (o["name"], c["name"])) if "expr" in c else "F.lit(None)", py(c["name"]))
            for c in o["columns"])
        lines.append("%s = %s.select(\n    %s\n)" % (df(o["name"]), src, cols))
    return lines


FILTER_OPS = {"==": "==", "!=": "!=", "<": "<", ">": ">", "<=": "<=", ">=": ">="}


def w_filter_row(g, name, node):
    """tFilterRow: simple conditions joined by LOGICAL_OP, or the advanced Java condition."""
    p, ins = node.get("params", {}), g.inputs(name)
    src = ins[0]["name"]
    env = g.env(flows={src: g.flows.get(src, {})}, row_alias={"input_row": src})
    conds = []
    if p.get("USE_ADVANCED") == "true":
        conds.append(g.column(p.get("ADVANCED_COND", "true"), env, name, "advanced condition"))
    for r in node.get("tables", {}).get("CONDITIONS", []):
        if r.get("FUNCTION") or r.get("OPERATOR") not in FILTER_OPS:
            return g.stub_lines(node_id(g.job["file"], name), "component", name,
                                "tFilterRow function/operator %s %s" % (r.get("FUNCTION"), r.get("OPERATOR")), json.dumps(r))
        rhs = g.column(r.get("RVALUE", "null"), env, name, "condition on %s" % r["INPUT_COLUMN"])
        conds.append('(F.col("%s") %s %s)' % (r["INPUT_COLUMN"], FILTER_OPS[r["OPERATOR"]], rhs))
    joiner = " | " if p.get("LOGICAL_OP") == "||" else " & "
    cond = "F.coalesce(%s, F.lit(False))" % (joiner.join(conds) if conds else "F.lit(True)")
    lines = ["_cond = %s  # null comparisons are false, like Talend" % cond]
    for o in g.outputs(name):
        lines.append("%s = %s.filter(%s)" % (df(o["name"]), df(src), "~_cond" if o["type"] == "REJECT" else "_cond"))
    return lines


def w_unite(g, name, node):
    cols = [c["name"] for c in g.schema(name)]
    ins = g.inputs(name)
    expr = ".unionByName(".join("%s.select(%s)" % (df(l["name"]), py(cols)) for l in ins) + ")" * (len(ins) - 1)
    return ["%s = %s" % (df(o["name"]), expr) for o in g.outputs(name)]


AGG_FUNCS = {"min": "F.min", "max": "F.max", "sum": "F.sum", "avg": "F.avg", "count": "F.count",
             "first": "F.first", "last": "F.last", "count_distinct": "F.countDistinct"}


def w_aggregate(g, name, node):
    t = node.get("tables", {})
    ins = g.inputs(name)
    groups = ", ".join('F.col("%s").alias("%s")' % (r["INPUT_COLUMN"], r["OUTPUT_COLUMN"]) for r in t.get("GROUPBYS", []))
    aggs = []
    for r in t.get("OPERATIONS", []):
        f = AGG_FUNCS.get(r.get("FUNCTION"))
        if f is None:
            return g.stub_lines(node_id(g.job["file"], name), "component", name, "aggregate function %s" % r.get("FUNCTION"), json.dumps(r))
        if r.get("FUNCTION") == "count" and r.get("IGNORE_NULL") != "true":
            aggs.append('F.count(F.lit(1)).alias("%s")' % r["OUTPUT_COLUMN"])
        else:
            aggs.append('%s("%s").alias("%s")' % (f, r["INPUT_COLUMN"], r["OUTPUT_COLUMN"]))
    cols = [c["name"] for c in g.schema(name)]
    return ["%s = %s.groupBy(%s).agg(%s).select(%s)" % (df(o["name"]), df(ins[0]["name"]), groups, ", ".join(aggs), py(cols))
            for o in g.outputs(name)]


def w_sort(g, name, node):
    keys = ", ".join('F.col("%s").%s()' % (r["COLNAME"], "desc" if r.get("ORDER") == "desc" else "asc")
                     for r in node.get("tables", {}).get("CRITERIA", []))
    return ["%s = %s.orderBy(%s)" % (df(o["name"]), df(g.inputs(name)[0]["name"]), keys) for o in g.outputs(name)]


def w_hash_output(g, name, node):
    """tHashOutput: keep the flow in memory for tHashInput (appends across iterations when APPEND)."""
    src = df(g.inputs(name)[0]["name"])
    append = node.get("params", {}).get("APPEND") == "true"
    lines = ["hash_put(%s, %s, append=%s)" % (py(name), src, append)]
    lines += ["%s = %s" % (df(o["name"]), src) for o in g.outputs(name)]
    return lines


def w_hash_input(g, name, node):
    src = node.get("params", {}).get("LIST", "")
    return ["%s = hash_get(%s)" % (df(o["name"]), py(src)) for o in g.outputs(name)]


def w_row_generator(g, name, node):
    cols = g.schema(name)
    vals = {r["SCHEMA_COLUMN"]: r.get("ARRAY") for r in node.get("tables", {}).get("VALUES", [])}
    env = g.env(flows=g.flows)
    row = ", ".join(g.scalar(vals[c["name"]], env, name, c["name"]) if vals.get(c["name"]) else "None" for c in cols)
    nb = g.scalar(node.get("params", {}).get("NB_ROWS", "1"), env, name, "NB_ROWS")
    return ["%s = fixed_flow(%s, [(%s,) for _ in range(int(%s))])" % (df(o["name"]), spark_schema(cols), row, nb)
            for o in g.outputs(name) if o["type"] not in TRIGGERS]


def w_bulk_exec(g, name, node):
    """tPostgresqlOutputBulkExec: Talend writes a CSV then COPYs it; on Delta it is a plain write."""
    return ["# %s: Talend bulk-loads via a temporary file; Delta writes directly" % name] + w_db_output(g, name, node)


def w_write_json(g, name, node):
    """tWriteJSONField (flat shape used in this repo): one JSON object per group.

    Root element children: single-value 'branch' elements + one repeated 'loop' element.
    Repeated values become a JSON array, a single value a scalar (Talend's XML -> JSON rule).
    """
    p, t = node.get("params", {}), node.get("tables", {})
    root = [r for r in t.get("ROOT", []) if r.get("PATH", "").count("/") == 1]
    branches = [r for r in t.get("ROOT", []) if r.get("PATH", "").count("/") == 2]
    loops = t.get("LOOP", [])
    if len(root) != 1 or len(loops) != 1 or any(r.get("PATH", "").count("/") != 2 for r in loops) or t.get("GROUP"):
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "tWriteJSONField tree shape", json.dumps(t)[:800])
    tag = lambda r: r["PATH"].rsplit("/", 1)[-1]
    elems = sorted([(int(r.get("ORDER", 0)), tag(r), r.get("COLUMN"), False) for r in branches] +
                   [(int(r.get("ORDER", 0)), tag(r), r.get("COLUMN"), True) for r in loops])
    spec = [(e[1], e[2], e[3]) for e in elems]
    groups = [(r["OUTPUT_COLUMN"], r["INPUT_COLUMN"]) for r in t.get("GROUPBYS", [])]
    out_cols = [c["name"] for c in g.schema(name)]
    lines = ["# verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=%s)" % p.get("QUOTE_NULL_VALUES")]
    for o in g.outputs(name):
        lines.append("%s = write_json_field(%s, %s, root_tag=%s, remove_root=%s, elements=%s, groups=%s).select(%s)" % (
            df(o["name"]), df(g.inputs(name)[0]["name"]), py(p.get("JSONFIELD", "root")), py(tag(root[0])),
            p.get("REMOVE_ROOT") == "true", py(spec), py(groups), py(out_cols)))
    return lines


# Iterate sources: return (head lines ending with a loop header, tail lines run at the end of each iteration).
def it_loop(g, name, node):
    p = node.get("params", {})
    env = g.env(flows=g.flows)
    head = []
    if p.get("WHILELOOP") == "true":
        head += translate_block(p.get("DECLARATION", "") + ";", env)
        cond = to_scalar(p.get("CONDITION", "false"), env).text
        tail = translate_block(p.get("ITERATION", "") + ";", env)
        head += ["_it_%s = 0" % name, "while %s:" % cond, "    _it_%s += 1" % name,
                 '    globalMap["%s_CURRENT_ITERATION"] = _it_%s' % (name, name)]
        var = re.match(r"\s*\w+\s+(\w+)", p.get("DECLARATION", ""))
        if var:
            head.append('    globalMap["%s_CURRENT_VALUE"] = %s' % (name, var.group(1)))
        return head, tail
    start, end, step = (to_scalar(p.get(k, d), env).text for k, d in (("FROM", "1"), ("TO", "1"), ("STEP", "1")))
    rng = "range(%s, (%s) + 1, %s)" % (start, end, step) if p.get("INCREASE", "true") == "true" else \
        "range(%s, (%s) - 1, -(%s))" % (start, end, step)
    head = ["for _it_%s, _v in enumerate(%s, 1):" % (name, rng),
            '    globalMap["%s_CURRENT_ITERATION"] = _it_%s' % (name, name),
            '    globalMap["%s_CURRENT_VALUE"] = _v' % name]
    return head, []


def it_flow_to_iterate(g, name, node):
    p = node.get("params", {})
    src = g.inputs(name)[0]["name"]
    head = ["for _it_%s, _row in enumerate(%s.collect(), 1):" % (name, df(src)),
            '    globalMap["%s_CURRENT_ITERATION"] = _it_%s' % (name, name),
            '    globalMap["%s_NB_LINE"] = _it_%s' % (name, name)]
    if p.get("DEFAULT_MAP") == "true":
        head.append('    globalMap.update({%s + "." + _k: _v for _k, _v in _row.asDict().items()})' % py(src))
    else:
        env = g.env(flows=g.flows)
        for r in node.get("tables", {}).get("MAP", []):
            head.append('    globalMap[%s] = _row[%s]' % (to_scalar(r.get("KEY", '""'), env).text, py(r.get("VALUE", "").strip('"'))))
    return head, []


ITERATORS = {"tLoop": it_loop, "tFlowToIterate": it_flow_to_iterate}


def w_non_delta(g, name, node):
    return g.stub_lines(node_id(g.job["file"], name), "non_delta_source", name,
                        "%s is not a Postgres/Delta component (decision D2)" % node["type"],
                        json.dumps({k: v for k, v in node.get("params", {}).items()}, ensure_ascii=False)[:1500])


WRITERS = {
    "tPostgresqlInput": w_db_input, "tPostgresqlOutput": w_db_output, "tPostgresqlRow": w_db_row,
    "tFixedFlowInput": w_fixed_flow, "tSetGlobalVar": w_set_global, "tJava": w_java, "tJavaRow": w_java_row,
    "tSendMail": w_send_mail, "tDie": w_die, "tUniqRow": w_uniq, "tSleep": w_sleep, "tRunJob": w_run_job,
    "tMap": w_tmap, "tFilterRow": w_filter_row, "tUnite": w_unite, "tAggregateRow": w_aggregate, "tSortRow": w_sort,
    "tHashOutput": w_hash_output, "tHashInput": w_hash_input, "tRowGenerator": w_row_generator,
    "tPostgresqlOutputBulkExec": w_bulk_exec, "tWriteJSONField": w_write_json,
}


# ---------------------------------------------------------------------------
# Job assembly
# ---------------------------------------------------------------------------

def topo(g, members):
    """Order the nodes of a subjob so every node comes after its data inputs."""
    ins = {m: [l["from"] for l in g.inputs(m) if l["from"] in members] for m in members}
    done, order = set(), []

    def visit(n, stack=()):
        if n in done:
            return
        if n in stack:
            raise Unsupported("cycle in data flow at %s" % n)
        for p in ins[n]:
            visit(p, stack + (n,))
        done.add(n)
        order.append(n)

    for m in sorted(members, key=lambda x: (len(ins[x]) > 0, x)):
        visit(m)
    return order


def gen_node(g, name):
    node = g.job["nodes"][name]
    if not node["active"]:
        return ["# %s %s is deactivated in Talend" % (node["type"], name)]
    t = node["type"]
    if t in NOOP or t in ("tLogCatcher",):
        return w_noop(g, name, node) if t != "tLogCatcher" else []
    if NON_DELTA.match(t):
        return w_non_delta(g, name, node)
    w = WRITERS.get(t)
    if w is None:
        return g.stub_lines(node_id(g.job["file"], name), "component", name, "no writer for %s yet" % t,
                            json.dumps(node.get("params", {}), ensure_ascii=False)[:1500])
    return w(g, name, node)


def fn(start):
    return "sj_" + re.sub(r"\W", "_", start)


def trigger_call(g, t):
    target = fn(t["to_subjob"])
    if t.get("active") is False:
        return ["# %s -> %s is deactivated" % (t["type"], t["to"])]
    if t["type"] == "RUN_IF":
        cond = g.scalar(t.get("condition") or "false", g.env(flows=g.flows), t["from"], "RUN_IF condition")
        return ["if %s:  # RunIf %s -> %s" % (cond, t["from"], t["to"]), "    %s()" % target]
    if t["type"] == "PARALLELIZE":
        return ["%s()  # tParallelize branch (run sequentially; see run_parallel for real parallelism)" % target]
    return ["%s()  # %s %s -> %s" % (target, t["type"], t["from"], t["to"])]


def node_lines(g, n):
    node = g.job["nodes"][n]
    label = " ".join(node.get("params", {}).get("LABEL", "").split())
    return ["# --- %s %s%s" % (node["type"], n, (" (%s)" % label) if label else "")] + gen_node(g, n)


def emit_body(g, order, members, body):
    """Append the subjob's code to body. Nodes after an ITERATE link run inside the iterator's loop.

    Returns the ids of trigger links emitted inside a loop (Talend fires COMPONENT_OK / RUN_IF
    of iterated components once per iteration), so the caller does not emit them again.
    """
    links = g.job["links"]
    inner = {}
    for l in links:
        if l["type"] != "ITERATE" or l["from"] not in members or l["to"] not in members or l.get("active") is False:
            continue
        reach, stack = set(), [l["to"]]
        while stack:
            x = stack.pop()
            if x not in reach:
                reach.add(x)
                stack += [k["to"] for k in links if k["from"] == x and k["type"] not in TRIGGERS and k["to"] in members]
        inner.setdefault(l["from"], set()).update(reach)
    if any(a != b and b in inner[a] for a in inner for b in inner):
        raise Unsupported("nested iterate loops")
    looped = set().union(*inner.values()) if inner else set()
    in_loop = set()
    for n in order:
        if n in looped:
            continue
        if n not in inner:
            body += node_lines(g, n)
            continue
        node = g.job["nodes"][n]
        it = ITERATORS.get(node["type"])
        if it is None or not node["active"]:
            raise Unsupported("iterate from %s" % node["type"])
        head, tail = it(g, n, node)
        body.append("# --- %s %s: the components after it run once per iteration" % (node["type"], n))
        body += head
        loop_body = []
        for m in order:
            if m in inner[n]:
                loop_body += node_lines(g, m)
        for t in sorted((t for t in g.job["triggers"] if t["from"] in inner[n] and t["type"] in ("COMPONENT_OK", "RUN_IF")),
                        key=lambda t: (t.get("order", 0), t["to"])):
            loop_body += trigger_call(g, t)
            in_loop.add(id(t))
        loop_body += tail
        body += ["    " + l for l in (loop_body or ["pass"])]
    return in_loop


def gen_subjob(g, sj):
    members = set(sj["nodes"])
    g.sj_locals.clear()
    out = ["def %s():" % fn(sj["start"]), '    """Talend subjob starting at %s."""' % sj["start"],
           '    globalMap["__current_component"] = %s' % py(sj["start"])]
    try:
        order = topo(g, members)
    except Unsupported as exc:
        out += ["    " + l for l in g.stub_lines(node_id(g.job["file"], sj["start"]), "component", sj["start"], str(exc), "")]
        return out
    body = g.current_body = []
    try:
        in_loop = emit_body(g, order, members, body)
    except Unsupported as exc:
        body[:] = g.stub_lines(node_id(g.job["file"], sj["start"]), "component", sj["start"], str(exc), "")
        in_loop = set()
    if all(not l.strip() or l.lstrip().startswith("#") for l in body):
        body.append("pass")
    trig = [t for t in g.job["triggers"] if t["from"] in members and id(t) not in in_loop]
    err = [t for t in trig if t["type"] in ("COMPONENT_ERROR", "SUBJOB_ERROR")]
    if err:
        out.append("    try:")
        out += ["        " + l for l in body]
        out.append("    except Exception as _exc:")
        out.append('        globalMap["__last_error"] = _exc')
        for t in err:
            out += ["        " + l for l in trigger_call(g, t)]
        out.append("        raise")
    else:
        out += ["    " + l for l in body]
    for kind in (("COMPONENT_OK", "RUN_IF", "PARALLELIZE"), ("SUBJOB_OK",)):
        for t in sorted((t for t in trig if t["type"] in kind), key=lambda t: (t.get("order", 0), t["to"])):
            out += ["    " + l for l in trigger_call(g, t)]
    return out


def log_catcher(g, sj):
    """tLogCatcher subjob as a function receiving the exception."""
    start = sj["start"]
    g.sj_locals.clear()
    out = ["def %s(_exc):" % fn(start), '    """tLogCatcher: runs when the job fails; Talend-shaped log row."""']
    body = g.current_body = []
    for l in g.outputs(start):
        body.append("%s = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get(\"__current_component\"))" % df(l["name"]))
    order = [n for n in topo(g, set(sj["nodes"])) if n != start]
    for n in order:
        node = g.job["nodes"][n]
        body.append("# --- %s %s" % (node["type"], n))
        body += gen_node(g, n)
    out += ["    " + l for l in body] or ["    pass"]
    return out


def used_context(code):
    """Context variables the generated code reads."""
    return {a or b or c for a, b, c in CTX_REF.findall(code)}


def context_keys(job, used):
    """Context variables the notebook and its job parameters carry: no secrets (secret scope), and no connection
    settings nobody reads."""
    return [k for k in job["context_types"] if not SECRET_CTX.search(k) and (k in used or not CONN_CTX.search(k))]


def is_email(ctx, k):
    return bool(EMAIL_VALUE.search(str(ctx.get(k) or "")))


def context_defaults(g, keys):
    """Context file values; alert addresses are left to the job parameters (per-environment bundle variables)."""
    out = {}
    for k in keys:
        v = g.ctx.get(k)
        out[k] = v if v not in (None, "") and not is_email(g.ctx, k) else None
    return out


def gen_job(job, answers, todos, keep_ctx=frozenset()):
    """keep_ctx: context variables a child job reads from this job's context (tRunJob passes it on)."""
    g = Gen(job=job, answers=answers, todos=todos)
    g.ctx = context_values(job)
    g.flows = flow_schemas(job)
    blob = json.dumps(job["nodes"])
    g.gm_keys = set(re.findall(r'globalMap\.get\(\\"(\w+)\\"\)', blob))
    nodes = job["nodes"]
    folder_depth = len(Path(job["folder"]).parts)
    secret_keys = sorted(k for k in job["context_types"] if SECRET_CTX.search(k))
    body = gen_job_body(g, job)
    keys = context_keys(job, used_context("\n".join(body)) | set(keep_ctx))
    lines = [
        "# Databricks notebook source",
        "# Translated from Talend job %s %s (%s)" % (job["job"], job["properties"].get("version", ""), job["file"]),
        "# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.",
        "# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).",
        "",
        "# COMMAND ----------",
        "",
        "import os, sys",
        "sys.path.append(os.path.abspath(%s))" % py("/".join([".."] * folder_depth + ["common_artifacts"])),
        "from common_functions import *  # noqa: F401,F403",
        "from pyspark.sql import functions as F",
        "set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)",
        "",
        "jobName = %s" % py(job["job"]),
        "CONTEXT_TYPES = %s" % pprint.pformat({k: job["context_types"][k] for k in keys}, sort_dicts=False),
        "CONTEXT_DEFAULTS = %s  # non-secret values from the Talend context file" % pprint.pformat(context_defaults(g, keys), sort_dicts=False),
        "context = load_context(CONTEXT_DEFAULTS, globals().get(\"dbutils\"), types=CONTEXT_TYPES)",
        "env = context.get(\"env\") or job_param(globals().get(\"dbutils\"), \"env\", \"dev\")",
        "pid, rootPid, fatherPid = run_ids(globals().get(\"dbutils\"))",
    ]
    if secret_keys:
        lines.append("# Secret context variables come from the secret scope, never from parameters:")
        for k in secret_keys:
            lines.append("# context.%s = get_secret(dbutils, %s, env)  # enable if a non-Delta source needs it" % (k, py(k)))
    lines += ["", "# COMMAND ----------", ""]
    return "\n".join(lines + body), g.stubs


def gen_job_body(g, job):
    lines = []
    pre = [s for s in job["subjobs"] if s["kind"] == "tPrejob"]
    post = [s for s in job["subjobs"] if s["kind"] == "tPostjob"]
    catchers = [s for s in job["subjobs"] if s["kind"] == "tLogCatcher"]
    for sj in job["subjobs"]:
        if sj["kind"] == "tLogCatcher":
            lines += log_catcher(g, sj) + [""]
        else:
            lines += gen_subjob(g, sj) + [""]
    entries = [s for s in job["subjobs"] if s["entry"]]
    # Talend's footer calls tPrejob and each root subjob in its own try/catch: a failure runs tLogCatcher and the
    # next root subjob still runs; tPostjob follows, then the job fails. System.exit (JobExit) skips the rest.
    lines += ["", "# COMMAND ----------", "", "def main():", "    _failed = []"]
    lines.append("    for _sj in (%s):" % "".join("%s, " % fn(s["start"]) for s in pre + entries))
    lines += ["        try:", "            _sj()", "        except Exception as _exc:"]
    for s in catchers:
        lines.append("            %s(_exc)" % fn(s["start"]))
    lines.append("            _failed.append(_exc)")
    for s in post:
        lines.append("    %s()" % fn(s["start"]))
    lines += ["    if _failed:", "        raise _failed[0]"]
    lines += ["", "", "run_job(main)", ""]
    return lines


def lakeflow_yaml(job, ctx, keys):
    pipeline = (ctx.get("source_system") or job["folder"].split("/")[0]).strip().lower()
    pipeline = re.sub(r"[^a-z0-9]+", "_", pipeline).strip("_")
    key = re.sub(r"[^a-z0-9_]", "_", ("%s_%s" % (pipeline, job["job"])).lower())
    # alert addresses differ per environment: bundle variables named after the context variable
    params = [("env", "${var.env}")] + [(k, "${var.%s}" % k if is_email(ctx, k) else ctx.get(k) or "") for k in sorted(keys)]
    out = ["# Lakeflow job for Talend job %s (naming: nivabupa-<env>-<source/app>-<identifier>-<pipeline_type>)" % job["job"],
           "# Generated by niva_bupa_translator_engine; child jobs (tRunJob) run inside this notebook.",
           "resources:", "  jobs:", "    %s:" % key,
           "      name: nivabupa-${var.env}-%s-%s-etl" % (pipeline.replace("_", "-"), job["job"].lower().replace("_", "-")),
           "      max_concurrent_runs: 1", "      parameters:"]
    for k, v in params:
        out.append("        - name: %s" % k)
        out.append("          default: %s" % json.dumps(str(v)))
    out += ["      tasks:", "        - task_key: %s" % re.sub(r"\W", "_", job["job"]),
            "          notebook_task:", "            notebook_path: ./%s.py" % job["job"],
            "            source: WORKSPACE", ""]
    return "\n".join(out)


def main(argv):
    answers = json.loads(ANSWERS_FILE.read_text(encoding="utf-8")) if ANSWERS_FILE.exists() else {}
    todos = {}
    jobs = [load_job(a) for a in argv] if argv else list(load_jobs())
    by_file = {j["file"]: j for j in load_jobs()}
    child_files = {c["file"] for j in by_file.values() for c in j["summary"]["children"] if c.get("file")}
    needs = {}

    def ctx_needs(f, seen=()):
        """Context variables job f or any job below it reads (a tRunJob passes the parent's values down)."""
        if f not in needs:
            j = by_file.get(f)
            if j is None or f in seen:
                return set()
            s = used_context(gen_job(j, answers, {})[0])
            for c in j["summary"]["children"]:
                if c.get("file"):
                    s |= ctx_needs(c["file"], seen + (f,))
            needs[f] = s
        return needs[f]

    status = {"jobs": 0, "jobs_clean": 0, "stubs": 0, "syntax_errors": 0, "files": []}
    for job in jobs:
        keep = set().union(*[ctx_needs(c["file"]) for c in job["summary"]["children"] if c.get("file")])
        code, stubs = gen_job(job, answers, todos, keep)
        dest = OUTPUT / job["folder"] / (job["job"] + ".py")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(code, encoding="utf-8")
        syntax_ok = True
        try:
            compile(code, str(dest), "exec")
        except SyntaxError as exc:
            syntax_ok = False
            print("SYNTAX", dest, exc)
        if job["file"] not in child_files:
            keys = context_keys(job, used_context(code) | keep)
            (dest.parent / (job["job"] + ".job.yml")).write_text(lakeflow_yaml(job, context_values(job), keys), encoding="utf-8")
        status["jobs"] += 1
        status["stubs"] += stubs
        status["syntax_errors"] += 0 if syntax_ok else 1
        status["jobs_clean"] += 1 if (stubs == 0 and syntax_ok) else 0
        status["files"].append({"job": job["file"], "stubs": stubs, "syntax_ok": syntax_ok})
    if not argv:
        TODO_FILE.write_text(json.dumps(sorted(todos.values(), key=lambda t: (-len(t["occurrences"]), t["id"])),
                                        indent=1, ensure_ascii=False), encoding="utf-8")
        (ROOT / "status.json").write_text(json.dumps(status, indent=1), encoding="utf-8")
    if argv:
        for t in todos.values():
            print("TODO %s %s %s: %s | %s" % (t["id"], t["category"], t["occurrences"][0]["node"], t["reason"][:120],
                                              " ".join(t["source"][:160].split())))
    print(json.dumps({k: v for k, v in status.items() if k != "files"}))
    print("todo entries:", len(todos))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
