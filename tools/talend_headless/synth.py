"""Synthetic source data for side-by-side runs, derived from a job's own SQL.

For every Postgres query a job runs (Talend text, context values filled in), find the tables and columns it uses,
infer column types, and generate a few rows whose join keys and filter values actually match, so the job's joins
and WHERE clauses return rows. The same tables/rows are then created in local Postgres (for Talend) and in local
Delta under the Unity Catalog names our translator uses (for the notebook).

Inference is heuristic; a job can override any column type or value (`overrides`).
"""
from __future__ import annotations

import datetime
import re
from dataclasses import dataclass, field
from decimal import Decimal

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

DATE_NAME = re.compile(r"(date|_dt$|_dtm$|datetime|timestamp|_time$|_on$)", re.I)
TS0 = datetime.datetime(2026, 12, 1, 10, 0, 0)
NUMERIC_TALEND = {"Integer": "i32", "Long": "int", "Short": "i32", "BigDecimal": "num", "Double": "num", "Float": "num"}


@dataclass
class Table:
    schema: str
    name: str
    cols: dict = field(default_factory=dict)       # column -> "text" | "int" | "num" | "ts" | "bool"
    hints: dict = field(default_factory=dict)      # column -> [literal values seen in = / IN]
    numeric_text: set = field(default_factory=set)  # text columns the SQL casts to a number


def _ident(e):
    return None if e is None else (e.name if e.quoted else e.name.lower())


def fill(parts, ctx, job_name, dynamic):
    """Talend query parts -> Postgres text. context.x from ctx, jobName, and caller-supplied dynamic values."""
    out = []
    for p in parts:
        if "s" in p:
            out.append(p["s"])
            continue
        e = p["e"].strip()
        m = re.fullmatch(r"context\.(\w+)", e)
        if m:
            out.append(str(ctx.get(m.group(1)) or ""))
        elif e in ("jobName", "job_name"):
            out.append(job_name)
        elif e in dynamic:
            out.append(str(dynamic[e]))
        else:
            out.append("x")
    return "".join(out)


class Schema:
    def __init__(self):
        self.tables: dict[tuple, Table] = {}
        self.join_groups: list[set] = []           # sets of (schema, table, col) compared with each other

    def table(self, schema, name):
        key = (schema, name)
        if key not in self.tables:
            self.tables[key] = Table(schema, name)
        return self.tables[key]

    def _col_type_guess(self, col):
        return "ts" if DATE_NAME.search(col) else "text"

    def add_col(self, t: Table, col, typ=None, strong=False):
        cur = t.cols.get(col)
        if cur is None or strong or (cur == "text" and typ not in (None, "text")):
            t.cols[col] = typ or cur or self._col_type_guess(col)

    def analyse(self, sql, default_schema=None, out_types=None):
        """out_types: Talend types of the top-level select's columns, by position (from the reading node)."""
        tree = sqlglot.parse_one(sql, read="postgres")
        if isinstance(tree, exp.Insert) and isinstance(tree.this, exp.Schema):
            # INSERT INTO t (cols) SELECT ...: t needs those columns; type each from the matching select column
            target = tree.this.this
            t = self.table(_ident(target.args.get("db")) or default_schema, _ident(target.this))
            select = tree.expression
            projections = select.expressions if isinstance(select, exp.Select) else []
            src = {x.alias_or_name: x for x in select.find_all(exp.Table)} if projections else {}
            for i, col in enumerate(tree.this.expressions):
                typ = None
                if i < len(projections):
                    p = projections[i].this if isinstance(projections[i], exp.Alias) else projections[i]
                    if isinstance(p, exp.Column) and src:
                        s = src.get(p.table) or next(iter(src.values()))
                        st = self.tables.get((_ident(s.args.get("db")) or default_schema, _ident(s.this)))
                        typ = st.cols.get(_ident(p.this)) if st else None
                self.add_col(t, _ident(col), typ)
        for scope in traverse_scope(tree):
            tables = {}
            selected = {a: src for a, (_, src) in scope.selected_sources.items()}   # not unreferenced CTEs
            for alias, src in selected.items():
                if isinstance(src, exp.Table):
                    schema = _ident(src.args.get("db")) or default_schema
                    if schema:
                        tables[alias] = self.table(schema, _ident(src.this))
            derived = {a: s for a, s in selected.items() if not isinstance(s, exp.Table)}
            if not tables and not derived:
                continue
            first = next(iter(tables.values())) if tables else None

            def through(src, name, want_name=False):
                """Follow a column of a CTE/subquery to the table it comes from: via SELECT * from one source,
                or via a projection that is a plain (possibly cast) column. Returns the table (and the column
                name in that table when want_name)."""
                for _ in range(8):
                    if isinstance(src, exp.Table):
                        schema = _ident(src.args.get("db")) or default_schema
                        t = self.table(schema, _ident(src.this)) if schema else None
                        return (t, name) if want_name else t
                    sel = getattr(src, "expression", None)
                    if not isinstance(sel, exp.Select):
                        break
                    inner = {a: s for a, (_, s) in src.selected_sources.items()}
                    proj = next((p for p in sel.expressions if not isinstance(p, exp.Star)
                                 and p.alias_or_name.lower() == name.lower()), None)
                    if proj is not None:
                        e = proj.this if isinstance(proj, exp.Alias) else proj
                        while isinstance(e, exp.Cast):
                            e = e.this
                        if not isinstance(e, exp.Column) or isinstance(e.this, exp.Star):
                            break
                        name = _ident(e.this)
                        if e.table:
                            src = inner.get(e.table)
                        elif len(inner) == 1:
                            src = next(iter(inner.values()))
                        else:
                            break
                        continue
                    star = any(isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
                               for p in sel.expressions)
                    if not star or len(inner) != 1:
                        break
                    src = next(iter(inner.values()))
                return (None, None) if want_name else None

            def res(c: exp.Column):
                """(table, column name in that table) for a column of this scope, or (None, None)."""
                name = _ident(c.this)
                if c.table:
                    if c.table in tables:
                        return tables[c.table], name
                    return through(derived[c.table], name, True) if c.table in derived else (None, None)
                if len(tables) == 1 and not derived:
                    return first, name
                if not tables and len(derived) == 1:
                    return through(next(iter(derived.values())), name, True)
                return None, None

            def owner(c):
                return res(c)[0]

            for c in scope.columns:
                t, name = res(c)
                if t is not None and not isinstance(c.this, exp.Star):
                    self.add_col(t, name)
            # unqualified columns in a multi-table scope: give them to the first table (fix with overrides)
            for c in scope.columns:
                if not c.table and tables and owner(c) is None and not isinstance(c.this, exp.Star):
                    name = _ident(c.this)
                    if not any(name in t.cols for t in tables.values()):
                        self.add_col(first, name)
            # text columns cast to a number in the SQL need numeric-looking values ("12", not "col_12")
            for cast in scope.expression.find_all(exp.Cast):
                if cast.to.is_type(*exp.DataType.NUMERIC_TYPES):
                    for c in cast.this.find_all(exp.Column):
                        t, name = res(c)
                        if t is not None and t.cols.get(name, "text") == "text":
                            t.numeric_text.add(name)
            for node in scope.expression.find_all(exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.In):
                self._predicate(node, res)
            for agg in scope.expression.find_all(exp.Sum, exp.Avg):
                for c in agg.find_all(exp.Column):
                    t, name = res(c)
                    if t is not None:
                        self.add_col(t, name, "num", strong=True)
            if scope.is_root and out_types and isinstance(scope.expression, exp.Select):
                for proj, ttype in zip(scope.expression.expressions, out_types):
                    inner = proj.this if isinstance(proj, exp.Alias) else proj
                    while isinstance(inner, exp.Cast):
                        inner = inner.this
                    if isinstance(inner, exp.Column):
                        t, name = res(inner)
                        if t is not None:
                            typ = NUMERIC_TALEND.get(ttype) or ("ts" if ttype == "Date" else
                                                                  "bool" if ttype == "Boolean" else None)
                            if typ:
                                self.add_col(t, name, typ, strong=True)

    def _predicate(self, node, res):
        def col_of(e):
            while isinstance(e, (exp.Cast, exp.Paren, exp.Upper, exp.Lower, exp.Trim, exp.Coalesce)):
                e = e.this
            if isinstance(e, exp.Column):
                t, name = res(e)
                return (t, name) if t is not None else None
            return None

        def lit_type(e):
            while isinstance(e, (exp.Paren, exp.Neg)):
                e = e.this
            if isinstance(e, exp.Literal):
                return ("num", e.this) if not e.is_string else ("text", e.this)
            return None

        if isinstance(node, exp.In):
            c = col_of(node.this)
            if c:
                vals = [lit_type(x) for x in node.expressions]
                vals = [v for v in vals if v]
                if vals:
                    c[0].hints.setdefault(c[1], []).extend(v for _, v in vals)
                    if vals[0][0] == "num":
                        self.add_col(c[0], c[1], "int")
            return
        left, right = col_of(node.left), col_of(node.right)
        if left and right:
            self.join_groups.append({(left[0].schema, left[0].name, left[1]), (right[0].schema, right[0].name, right[1])})
            return
        c, other = (left, node.right) if left else (right, node.left) if right else (None, None)
        if not c:
            return
        lt = lit_type(other)
        if lt:
            kind, val = lt
            if kind == "num":
                self.add_col(c[0], c[1], "num" if "." in val else "int")
            if isinstance(node, exp.EQ):
                c[0].hints.setdefault(c[1], []).append(val)

    # ---------------------------------------------------------------- types + rows
    def _groups(self):
        groups = []
        for g in self.join_groups:
            merged = [x for x in groups if x & g]
            for x in merged:
                groups.remove(x)
                g = g | x
            groups.append(set(g))
        return groups

    def finalize(self, overrides=None):
        """Unify join-key types (Postgres rejects text = integer) and apply per-column overrides."""
        for g in self._groups():
            types = {self.tables[(s, t)].cols.get(c, "text") for s, t, c in g}
            order = ["ts", "num", "int", "i32", "bool"]
            typ = next((x for x in order if x in types), "text")
            for s, t, c in g:
                self.tables[(s, t)].cols[c] = typ
        for (schema, name, col), typ in (overrides or {}).items():
            self.table(schema, name).cols[col] = typ
        for t in self.tables.values():
            if not t.cols:                  # referenced, but no column could be attributed to it
                t.cols["_synth_id"] = "int"
        return self

    def rows(self, n=3, values=None):
        """n rows per table. Join keys share values (1..n) across tables; filter literals are used as values
        (the last row gets a non-matching value when n > 2, so filters are exercised)."""
        key_cols = {x for g in self._groups() for x in g}
        out = {}
        for key, t in self.tables.items():
            rows = []
            for i in range(1, n + 1):
                r = {}
                for c, typ in t.cols.items():
                    custom = (values or {}).get((t.schema, t.name, c))
                    if custom is not None:
                        r[c] = custom(i) if callable(custom) else custom
                        continue
                    hints = t.hints.get(c)
                    if hints:
                        v = hints[(i - 1) % len(hints)] if not (n > 2 and i == n) else None
                        r[c] = _cast(v if v is not None else _other(typ, i), typ)
                    elif (t.schema, t.name, c) in key_cols:
                        r[c] = _cast(i, typ)
                    elif c in t.numeric_text and typ == "text":
                        r[c] = str(i)
                    else:
                        r[c] = _default(c, typ, i)
                rows.append(r)
            out[key] = rows
        return out


def _other(typ, i):
    return 900 + i if typ in ("int", "i32", "num") else "zz_other_%d" % i


def _cast(v, typ):
    if v is None:
        return None
    if typ in ("int", "i32"):
        return int(float(v))
    if typ == "num":
        return Decimal(str(v))
    if typ == "ts":
        if isinstance(v, datetime.datetime):
            return v
        if str(v).isdigit():
            return TS0 + datetime.timedelta(hours=int(v))
        return datetime.datetime.fromisoformat(str(v))
    if typ == "bool":
        return str(v).lower() in ("1", "true", "y", "t")
    return str(v)


def _default(col, typ, i):
    if typ in ("int", "i32"):
        return i
    if typ == "num":
        return Decimal(i * 100)
    if typ == "ts":
        return TS0 + datetime.timedelta(hours=i)
    if typ == "bool":
        return i % 2 == 0
    return "%s_%d" % (col, i)


PG = {"text": "text", "int": "bigint", "i32": "integer", "num": "numeric(38,10)", "ts": "timestamp", "bool": "boolean"}
SPARK = {"text": "string", "int": "bigint", "i32": "int", "num": "decimal(38,10)", "ts": "timestamp", "bool": "boolean"}
