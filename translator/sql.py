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


# Postgres to_char text tokens sqlglot does not map (they would reach Spark as pattern letters): parsed into
# private-use markers, then written as Spark expressions with Postgres case and blank padding (Month/Day: 9).
_PG_TEXT_TOKENS = {  # token: (marker, Spark pattern, case, pad)
    "MONTH": ("", "MMMM", "upper", 9), "Month": ("", "MMMM", None, 9),
    "month": ("", "MMMM", "lower", 9), "FMMONTH": ("", "MMMM", "upper", 0),
    "FMMonth": ("", "MMMM", None, 0), "FMmonth": ("", "MMMM", "lower", 0),
    "MON": ("", "MMM", "upper", 0), "Mon": ("", "MMM", None, 0), "mon": ("", "MMM", "lower", 0),
    "DAY": ("", "EEEE", "upper", 9), "Day": ("", "EEEE", None, 9), "day": ("", "EEEE", "lower", 9),
    "FMDay": ("", "EEEE", None, 0), "DY": ("", "EEE", "upper", 0), "Dy": ("", "EEE", None, 0),
    "AM": ("", "a", "upper", 0), "PM": ("", "a", "upper", 0),
    "am": ("", "a", "lower", 0), "pm": ("", "a", "lower", 0),
}
_PG_MARKERS = {m: (pat, case, pad) for m, pat, case, pad in _PG_TEXT_TOKENS.values()}
_STRFTIME = {"MMMM": "%B", "MMM": "%b", "EEEE": "%A", "EEE": "%a", "a": "%p"}


def _register_pg_text_tokens():
    from sqlglot.dialects.postgres import Postgres
    from sqlglot.trie import new_trie
    hours = {"HH": "%I", "hh": "%I", "hh12": "%I", "hh24": "%H"}     # Postgres HH is the 12-hour clock
    Postgres.TIME_MAPPING = {**Postgres.TIME_MAPPING, **hours, **{t: v[0] for t, v in _PG_TEXT_TOKENS.items()}}
    Postgres.TIME_TRIE = new_trie(Postgres.TIME_MAPPING)
    Postgres.INVERSE_TIME_MAPPING = {**Postgres.INVERSE_TIME_MAPPING, **{v[0]: t for t, v in _PG_TEXT_TOKENS.items()}}
    Postgres.INVERSE_TIME_TRIE = new_trie(Postgres.INVERSE_TIME_MAPPING)


_register_pg_text_tokens()


def _to_char_text_tokens(node: exp.TimeToStr) -> None:
    """to_char(x, 'DD-Mon-YYYY') -> CONCAT(DATE_FORMAT(x, 'dd-'), DATE_FORMAT(x, 'MMM'), DATE_FORMAT(x, '-yyyy'))
    with UPPER/LOWER/RPAD where Postgres changes case or pads."""
    fmt = node.args.get("format")
    if not isinstance(fmt, exp.Literal) or not any(m in fmt.this for m in _PG_MARKERS):
        return
    if not isinstance(node, exp.TimeToStr):
        # to_date / to_timestamp: parsing month and day names is case-insensitive and ignores the padding
        node.set("format", exp.Literal.string("".join(_STRFTIME.get(_PG_MARKERS.get(c, (None,))[0], c)
                                                      for c in fmt.this)))
        return
    x = node.this
    parts, seg = [], ""
    for ch in fmt.this + "\0":
        if ch in _PG_MARKERS or ch == "\0":
            if seg:
                parts.append(exp.TimeToStr(this=x.copy(), format=exp.Literal.string(seg)))
                seg = ""
            if ch == "\0":
                break
            pat, case, pad = _PG_MARKERS[ch]
            e = sqlglot.parse_one("DATE_FORMAT(__x, '%s')" % pat, read="databricks")
            if pad:
                e = exp.Anonymous(this="RPAD", expressions=[e, exp.Literal.number(pad), exp.Literal.string(" ")])
            if case:
                e = (exp.Upper if case == "upper" else exp.Lower)(this=e)
            e = e.transform(lambda n: x.copy() if isinstance(n, exp.Column) and n.name == "__x" else n)
            parts.append(e)
        else:
            seg += ch
    node.replace(parts[0] if len(parts) == 1 else exp.Concat(expressions=parts))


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


def _lateral_top_n_to_join(lat: exp.Lateral) -> None:
    """Postgres "top rows per key":
        [LEFT] JOIN LATERAL (SELECT p FROM t a WHERE a.k = outer.k AND cond ORDER BY o LIMIT n) b ON TRUE
    -> [LEFT] JOIN (SELECT p, __lat_k0 FROM (SELECT p, a.k AS __lat_k0, ROW_NUMBER() OVER (PARTITION BY a.k
                    ORDER BY o) AS __lat_rn FROM t a [JOIN ...] WHERE cond) __lat WHERE __lat_rn <= n) b
                   ON b.__lat_k0 = outer.k
    SELECT DISTINCT ON (d) ... ORDER BY o (first row per d, per outer row) is the same with PARTITION BY a.k, d
    and n = 1. Spark 3.5 rejects both correlated forms. Other LATERAL shapes are left as they are."""
    join = lat.parent
    sub = lat.this
    sel = sub.this if isinstance(sub, exp.Subquery) else sub
    if not isinstance(join, exp.Join) or not isinstance(sel, exp.Select):
        return
    distinct = sel.args.get("distinct")
    distinct_on = list(distinct.args["on"].expressions) if distinct is not None and distinct.args.get("on") else []
    if not sel.args.get("limit") and not distinct_on:
        return
    if sel.args.get("limit") and distinct_on:
        raise SqlUnsupported("LATERAL subquery with both DISTINCT ON and LIMIT")
    on = join.args.get("on")
    if on is not None and on.sql().upper() != "TRUE":
        raise SqlUnsupported("LATERAL join with an ON condition other than TRUE")
    frm = sel.args.get("from_") or sel.args.get("from")
    joins = sel.args.get("joins") or []
    if not frm or sel.args.get("group") or sel.args.get("having"):
        raise SqlUnsupported("LATERAL subquery with LIMIT / DISTINCT ON and GROUP BY (or no FROM)")
    sources = [frm.this] + [j.this for j in joins]
    inner = {s.alias_or_name for s in sources}
    if "" in inner:
        raise SqlUnsupported("LATERAL subquery over an unnamed source")
    order = sel.args.get("order")
    if order is None:
        raise SqlUnsupported("LATERAL subquery with LIMIT / DISTINCT ON but no ORDER BY (result row undefined)")
    if distinct_on:
        limit = exp.Literal.number(1)
    else:
        limit = sel.args["limit"].args.get("expression")
    if not isinstance(limit, exp.Literal) or limit.is_string:
        raise SqlUnsupported("LATERAL subquery with a non-literal LIMIT")
    alias = lat.alias or (sub.alias if isinstance(sub, exp.Subquery) else "")
    if not alias:
        raise SqlUnsupported("LATERAL subquery without an alias")

    def own(c):     # unqualified columns resolve to the subquery's own tables first (Postgres scoping)
        return c.table in inner or c.table == ""

    def is_inner(e):
        return all(own(c) for c in e.find_all(exp.Column))

    where = sel.args.get("where")
    preds = list(where.this.flatten()) if where and isinstance(where.this, exp.And) else ([where.this] if where else [])
    keys, rest = [], []
    for p in preds:
        if isinstance(p, exp.EQ) and isinstance(p.left, exp.Column) and isinstance(p.right, exp.Column) \
                and own(p.left) != own(p.right):
            ik, ok = (p.left, p.right) if own(p.left) else (p.right, p.left)
            keys.append((ik, ok))
        elif is_inner(p):
            rest.append(p)
        else:
            raise SqlUnsupported("LATERAL subquery correlated other than by column equality")
    if not keys:
        raise SqlUnsupported("LATERAL subquery with LIMIT but no correlation key")
    if not all(is_inner(e) for e in sel.expressions + [order] + distinct_on + [j for j in joins]):
        raise SqlUnsupported("LATERAL subquery selects, joins or orders by an outer column")
    names = []
    for e in sel.expressions:
        ident = e.args.get("alias") if isinstance(e, exp.Alias) else (e.this if isinstance(e, exp.Column) else None)
        if not isinstance(ident, exp.Identifier) or isinstance(e.this, exp.Star) or isinstance(e, exp.Star):
            raise SqlUnsupported("LATERAL subquery selecting * or an unnamed expression")
        names.append(ident.copy())
    if len({n.name for n in names}) != len(names):
        raise SqlUnsupported("LATERAL subquery with duplicate output column names")
    pg = lambda e: e.sql(dialect="postgres")
    # rank in the subquery's own scope (its FROM and joins), keep the output names, project them outside
    ranked = "SELECT %s, ROW_NUMBER() OVER (PARTITION BY %s %s) AS __lat_rn %s %s%s" % (
        ", ".join([pg(e) for e in sel.expressions] + ["%s AS __lat_k%d" % (pg(k), i) for i, (k, _) in enumerate(keys)]),
        ", ".join([pg(k) for k, _ in keys] + [pg(d) for d in distinct_on]), pg(order), pg(frm),
        " ".join(pg(j) for j in joins), (" WHERE " + " AND ".join(pg(p) for p in rest)) if rest else "")
    body = "SELECT %s FROM (%s) AS __lat WHERE __lat_rn <= %s" % (
        ", ".join([pg(n) for n in names] + ["__lat_k%d" % i for i in range(len(keys))]), ranked, limit.this)
    new = sqlglot.parse_one("SELECT 1 FROM (%s) AS %s" % (body, pg(exp.to_identifier(alias))), read="postgres")
    join.set("this", new.args.get("from_", new.args.get("from")).this)
    join.set("on", sqlglot.parse_one(" AND ".join("%s.__lat_k%d = %s" % (pg(exp.to_identifier(alias)), i, pg(o))
                                                  for i, (_, o) in enumerate(keys)), read="postgres"))


def _check_correlated_limit(tree: exp.Expression) -> None:
    """A correlated expression subquery (scalar / IN / EXISTS) containing LIMIT: Spark only accepts correlated
    scalar subqueries that aggregate, and fails at run time. Flag it at translation time (manual rewrite,
    e.g. ROW_NUMBER join) instead."""
    for sel in tree.find_all(exp.Select):
        if sel is tree or not sel.args.get("limit"):
            continue
        sq = sel.parent
        while sq is not None and not (isinstance(sq, exp.Subquery) and not isinstance(sq.parent, (exp.From, exp.Join))):
            sq = sq.parent
        if sq is None:
            continue
        defined = {t.alias_or_name for t in sq.find_all(exp.Table)} | \
                  {s.alias for s in sq.find_all(exp.Subquery) if s.alias} | \
                  {c.alias_or_name for c in tree.find_all(exp.CTE)}
        outer = sorted({c.table for c in sq.find_all(exp.Column) if c.table and c.table not in defined})
        if outer:
            raise SqlUnsupported("correlated subquery with LIMIT (outer %s): Spark accepts only aggregating "
                                 "correlated scalar subqueries" % ", ".join(outer))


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
    for lat in list(tree.find_all(exp.Lateral)):
        _lateral_top_n_to_join(lat)
    for t2s in list(tree.find_all(exp.TimeToStr, exp.StrToTime, exp.StrToDate)):
        _to_char_text_tokens(t2s)
    _check_correlated_limit(tree)
    for s in tree.find_all(exp.Select):
        if s is not tree and s.args.get("limit") and not s.args.get("order"):
            notes.append("REVIEW: LIMIT without ORDER BY in a subquery/CTE - which row is kept is arbitrary "
                         "(Postgres and Spark may pick different rows when several match)")
            break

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
    if any(m in out for m in _PG_MARKERS):
        raise SqlUnsupported("Postgres date-format text token (Mon/Month/Day/AM) in an unhandled function")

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
