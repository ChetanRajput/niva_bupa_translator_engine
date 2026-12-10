"""Talend SQL (Postgres dialect, built as a Java string) -> Databricks SQL f-string.

Steps for one query:
  1. Each Java expression part ({context.x}, {jobName}, ...) becomes a
     placeholder token, so the SQL text parses.
  2. Placeholders used as a schema name are resolved at translation time from
     the job's context values (the table's catalog/schema must be known to map
     it to Unity Catalog, decision P1).
  3. sqlglot parses as Postgres, every table is re-qualified with its Unity
     Catalog catalog.schema (config/uc_mapping.json), and the tree is written
     as Databricks SQL.
  4. Remaining placeholders become Python f-string fields again.

Failures raise SqlUnsupported with a reason (the caller writes a stub + todo).
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

import logging

import sqlglot
from sqlglot import exp

logging.getLogger("sqlglot").setLevel(logging.ERROR)

from .java_expr import Env, Unsupported, to_scalar

ROOT = Path(__file__).resolve().parents[1]
UC = json.loads((ROOT / "config" / "uc_mapping.json").read_text(encoding="utf-8"))
PH = "zzph%dzz"
PH_RE = re.compile(r"zzph(\d+)zz")


class SqlUnsupported(Exception):
    pass


@dataclass
class SqlResult:
    code: str                                  # Python expression producing the SQL string (an f-string)
    tables: list = field(default_factory=list)  # [{"pg": "schema.table", "uc": "catalog.schema.table"}]
    notes: list = field(default_factory=list)   # things a reviewer should know


def uc_location(pg_schema: str) -> tuple[str, str, str]:
    """Postgres schema -> (catalog template, schema, status). Catalog keeps {env} for runtime."""
    s = pg_schema.strip('"').lower()
    if s in UC["schemas"]:
        e = UC["schemas"][s]
        return e["catalog"], e["schema"], e.get("status", "explicit")
    for rule in UC["rules"]:
        m = re.match(rule["match"], s)
        if m:
            groups = {k: v for k, v in m.groupdict().items() if v}
            if "d2" in groups and "d" not in groups:
                groups["d"] = groups["d2"]
            fill = lambda t: re.sub(r"\{(\w+)\}", lambda g: "{env}" if g.group(1) == "env" else
                                    groups.get(g.group(1), s if g.group(1) == "schema" else g.group(0)), t)
            return fill(rule["catalog"]), fill(rule["schema"]), rule.get("status", "rule")
    raise SqlUnsupported("no Unity Catalog mapping for schema %s" % pg_schema)


def _placeholders(parts: list[dict]) -> tuple[str, list[str]]:
    text, exprs = [], []
    for p in parts:
        if "s" in p:
            text.append(p["s"])
        else:
            text.append(PH % len(exprs))
            exprs.append(p["e"])
    return "".join(text), exprs


def _resolve_static(expr: str, ctx_values: dict) -> str | None:
    """Translation-time value of an expression used as an identifier (only plain context vars)."""
    m = re.fullmatch(r"\s*context\.(\w+)\s*", expr)
    if m and ctx_values.get(m.group(1)) not in (None, ""):
        return ctx_values[m.group(1)].strip().strip('"')
    return None


def _string_agg(gc: exp.GroupConcat) -> exp.Expression:
    """Postgres string_agg -> Spark 3.5 functions (sqlglot would emit LISTAGG, which needs Spark 4).

    Keeps Postgres semantics: NULL values are skipped (array_join ignores them); ORDER BY inside
    the aggregate is honoured (default null placement only: ASC NULLS LAST, DESC NULLS FIRST).
    """
    d = lambda e: e.sql(dialect="databricks")
    sep = d(gc.args.get("separator") or exp.Literal.string(","))
    body = gc.this
    if isinstance(body, exp.Distinct):
        value = d(body.expressions[0])
        return sqlglot.parse_one("ARRAY_JOIN(ARRAY_SORT(COLLECT_SET(CAST(%s AS STRING))), %s)" % (value, sep), read="databricks")
    if isinstance(body, exp.Order):
        keys = body.expressions
        desc = {bool(k.args.get("desc")) for k in keys}
        defaults = all(bool(k.args.get("nulls_first")) == bool(k.args.get("desc")) for k in keys)
        if len(desc) != 1 or not defaults:
            raise SqlUnsupported("string_agg with mixed ORDER BY directions or explicit NULLS placement")
        fields = ", ".join("%s AS k%d" % (d(k.this), i) for i, k in enumerate(keys))
        sorted_ = "ARRAY_SORT(COLLECT_LIST(STRUCT(%s, CAST(%s AS STRING) AS v)))" % (fields, d(body.this))
        if desc.pop():
            sorted_ = "REVERSE(%s)" % sorted_
        return sqlglot.parse_one("ARRAY_JOIN(TRANSFORM(%s, x -> x.v), %s)" % (sorted_, sep), read="databricks")
    return sqlglot.parse_one("ARRAY_JOIN(COLLECT_LIST(CAST(%s AS STRING)), %s)" % (d(body), sep), read="databricks")


def _spark_compat(tree: exp.Expression) -> None:
    """Postgres constructs sqlglot passes through but Spark's parser rejects (found by spark_parse_check)."""
    for i in tree.find_all(exp.In):
        if not i.expressions and not i.args.get("query") and not i.args.get("unnest") and not i.args.get("field"):
            raise SqlUnsupported("invalid in the Talend source: IN with an empty list")
    for cte in tree.find_all(exp.CTE):
        if cte.args.get("materialized") is not None:
            cte.set("materialized", None)          # AS [NOT] MATERIALIZED is a planner hint only
    for dt in list(tree.find_all(exp.DataType)):
        if dt.sql(dialect="postgres").lower().startswith("bpchar"):
            dt.replace(exp.DataType.build("text"))  # blank-padded char -> STRING


def _update_from_to_merge(upd: exp.Update) -> exp.Expression:
    """Postgres UPDATE t SET .. FROM s WHERE cond -> MERGE INTO t USING s ON cond WHEN MATCHED THEN UPDATE.

    Same rows change when each target row matches at most one source row. If several match,
    Postgres picks one silently while Delta MERGE fails loudly, which is the safer behaviour.
    """
    d = lambda e: e.sql(dialect="databricks")
    froms = upd.args.get("from_") or upd.args.get("from")
    sources = [froms.this] + list(upd.args.get("joins") or [])
    if len(sources) != 1 or froms.find(exp.Join) or not upd.args.get("where"):
        raise SqlUnsupported("UPDATE ... FROM with several source tables or without WHERE")
    target = upd.this
    alias = target.alias_or_name
    sets = []
    for e in upd.expressions:
        col = e.this
        name = col.name if isinstance(col, exp.Column) else d(col)
        sets.append("%s.%s = %s" % (alias, exp.to_identifier(name).sql(dialect="databricks"), d(e.expression)))
    merge = "MERGE INTO %s USING %s ON %s WHEN MATCHED THEN UPDATE SET %s" % (
        d(target), d(sources[0]), d(upd.args["where"].this), ", ".join(sets))
    try:
        return sqlglot.parse_one(merge, read="databricks")
    except sqlglot.errors.SqlglotError as exc:
        raise SqlUnsupported("UPDATE ... FROM rewrite: %s" % str(exc).splitlines()[0][:120])


def _ident(e: exp.Expression | None) -> str | None:
    if e is None:
        return None
    return e.name if isinstance(e, exp.Identifier) else e.sql()


def convert(parts: list[dict], env: Env, ctx_values: dict, default_schema: str | None = None) -> SqlResult:
    """parts: query 'parts' from the compact model; ctx_values: resolved context values."""
    sql, exprs = _placeholders(parts)
    notes = []

    # 2. placeholders that are identifiers in schema position must be static
    resolved = {}
    for i, e in enumerate(exprs):
        val = _resolve_static(e, ctx_values)
        if val is not None:
            resolved[i] = val
    if not sql.strip():
        raise SqlUnsupported("empty query")
    try:
        trees = [t for t in sqlglot.parse(sql, read="postgres") if t is not None]
    except sqlglot.errors.SqlglotError as exc:
        raise SqlUnsupported("sql parse: %s" % str(exc).splitlines()[0][:160])
    if len(trees) != 1:
        raise SqlUnsupported("expected one statement, got %d" % len(trees))
    tree = trees[0]
    if isinstance(tree, exp.Command):
        # sqlglot could not parse it and kept the raw Postgres text: never emit that silently
        raise SqlUnsupported("postgres-only statement: %s" % (tree.name or tree.sql()[:30]).upper())

    tables = []
    cte_names = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for t in tree.find_all(exp.Table):
        name = _ident(t.this)
        if name is None or (not t.args.get("db") and name.lower() in cte_names):
            continue
        db = _ident(t.args.get("db"))
        if db is None:
            if default_schema is None:
                raise SqlUnsupported("table %s has no schema and the connection sets none" % name)
            db = default_schema
            notes.append("table %s: schema taken from the connection (%s)" % (name, db))
        m = PH_RE.fullmatch(db)
        if m:
            idx = int(m.group(1))
            if idx not in resolved:
                raise SqlUnsupported("schema comes from %s, which has no value in the context file" % exprs[idx])
            db = resolved[idx]
            notes.append("schema %s resolved at translation time from %s" % (db, exprs[idx]))
        tm = PH_RE.fullmatch(name)
        if tm:  # table name from context: keep runtime value
            name_code = "{%s}" % tm.group(0)
        else:
            name_code = name
        catalog, schema, status = uc_location(db)
        t.set("catalog", exp.to_identifier(catalog))
        t.set("db", exp.to_identifier(schema))
        t.set("this", exp.to_identifier(name_code))
        shown = PH_RE.sub(lambda g: "{%s}" % exprs[int(g.group(1))], name)
        tables.append({"pg": "%s.%s" % (db, shown), "uc": "%s.%s.%s" % (catalog, schema, shown), "status": status})

    for gc in list(tree.find_all(exp.GroupConcat)):
        gc.replace(_string_agg(gc))
    _spark_compat(tree)
    if isinstance(tree, exp.Update) and (tree.args.get("from_") or tree.args.get("from")):
        tree = _update_from_to_merge(tree)

    try:
        out = tree.sql(dialect="databricks", pretty=True)
    except Exception as exc:
        raise SqlUnsupported("sql generate: %s" % exc)

    # 4. back to an f-string: escape backslashes, double quotes and braces, then put Python expressions back
    out = out.replace("\\", "\\\\").replace('"', '\\"')
    out = out.replace("{", "{{").replace("}", "}}")
    out = out.replace("{{env}}", "{env}")
    out = re.sub(r"\{\{(zzph\d+zz)\}\}", r"\1", out)

    def field_for(m):
        e = exprs[int(m.group(1))]
        try:
            code = to_scalar(e, env).text
        except Unsupported as exc:
            raise SqlUnsupported("query expression %r: %s" % (e[:60], exc))
        return "{%s}" % code

    out = PH_RE.sub(field_for, out)
    return SqlResult('f"""\n%s\n"""' % out, tables, notes)


def table_ref(schema_expr: str | None, table_expr: str, env: Env, ctx_values: dict) -> SqlResult:
    """Fully qualified UC name for a tPostgresqlOutput/Row target (schema + table as Java expressions)."""
    schema = None
    if schema_expr:
        schema = _resolve_static(schema_expr, ctx_values) or (
            schema_expr.strip().strip('"') if re.fullmatch(r'\s*"[\w$]+"\s*', schema_expr) else None)
        if schema is None:
            raise SqlUnsupported("target schema %s has no translation-time value" % schema_expr)
    if schema is None:
        raise SqlUnsupported("target table %s has no schema" % table_expr)
    catalog, uc_schema, status = uc_location(schema)
    try:
        t = to_scalar(table_expr, env)
    except Unsupported as exc:
        raise SqlUnsupported("table expression %r: %s" % (table_expr, exc))
    table_code = t.text
    if re.fullmatch(r"'[^'{}]*'", table_code):
        table_part = table_code[1:-1]
    else:
        table_part = "{%s}" % table_code
    return SqlResult('f"%s.%s.%s"' % (catalog, uc_schema, table_part),
                     [{"pg": "%s.%s" % (schema, table_expr), "uc": "%s.%s.%s" % (catalog, uc_schema, table_part),
                       "status": status}])
