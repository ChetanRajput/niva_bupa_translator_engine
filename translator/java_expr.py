"""Talend Java expressions -> Python / PySpark code.

Two output modes:
  * "column": a PySpark Column expression (tMap outputs, filters, join keys,
    tJavaRow output columns). Row references become F.col("flow.col").
  * "scalar": a plain Python expression evaluated once on the driver
    (context, globalMap, RUN_IF conditions, tFixedFlowInput values, mail text).

Anything not covered raises Unsupported; the caller turns that into a stub
for that one expression (never a silent guess).

Semantics kept from Java (checked by the sample-data comparison, not by eye):
  * String + null -> "null" text (concat_java / jconcat in common_functions).
  * a.equals(b) is false when either side is null (no NPE emulation).
  * Numeric + uses Spark arithmetic; int division is not emulated (flagged).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Tokenizer
# ---------------------------------------------------------------------------

TOKEN = re.compile(r"""
    (?P<ws>\s+|//[^\n]*|/\*.*?\*/)
  | (?P<str>"(?:\\.|[^"\\])*")
  | (?P<chr>'(?:\\.|[^'\\])')
  | (?P<num>\d+\.\d*(?:[eE][+-]?\d+)?[dDfF]?|\.\d+[dDfF]?|\d+[lLdDfF]?)
  | (?P<id>[A-Za-z_$][\w$]*)
  | (?P<op>==|!=|<=|>=|&&|\|\||\+\+|--|[-+*/%<>!?:.,()\[\]{}=;&|^~])
""", re.S | re.X)

_ESC = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "'": "'", "\\": "\\", "b": "\b", "f": "\f", "0": "\0"}


class Unsupported(Exception):
    pass


@dataclass
class Tok:
    kind: str
    text: str


def tokenize(src: str) -> list[Tok]:
    out, pos = [], 0
    while pos < len(src):
        m = TOKEN.match(src, pos)
        if not m:
            raise Unsupported("cannot tokenize near %r" % src[pos:pos + 20])
        pos = m.end()
        if m.lastgroup != "ws":
            out.append(Tok(m.lastgroup, m.group()))
    return out


def unescape(lit: str) -> str:
    body, out, i = lit[1:-1], [], 0
    while i < len(body):
        if body[i] == "\\" and i + 1 < len(body):
            out.append(_ESC.get(body[i + 1], body[i + 1]))
            i += 2
        else:
            out.append(body[i])
            i += 1
    return "".join(out)


# ---------------------------------------------------------------------------
# AST + parser (Java expression subset used by Talend)
# ---------------------------------------------------------------------------

@dataclass
class Node:
    kind: str                      # lit, name, call, unary, binary, ternary, cast, new, index
    value: object = None           # literal value / name parts / operator / type
    args: list = field(default_factory=list)
    target: "Node | None" = None   # call receiver
    jtype: str | None = None       # literal type


BINARY_PREC = [("||",), ("&&",), ("==", "!="), ("<", ">", "<=", ">="), ("+", "-"), ("*", "/", "%")]
TYPE_NAMES = {"String", "Integer", "int", "Long", "long", "Double", "double", "Float", "float", "Boolean", "boolean",
              "BigDecimal", "java.math.BigDecimal", "Date", "java.util.Date", "Object", "Short", "short", "Character",
              "char", "Byte", "byte", "java.lang.String", "java.lang.Integer", "java.lang.Long", "java.lang.Double",
              "java.sql.Timestamp", "Timestamp"}


class Parser:
    def __init__(self, src: str):
        self.toks = tokenize(src)
        self.i = 0

    def peek(self, k=0):
        j = self.i + k
        return self.toks[j] if j < len(self.toks) else Tok("eof", "")

    def take(self, text=None):
        t = self.peek()
        if text is not None and t.text != text:
            raise Unsupported("expected %r, got %r" % (text, t.text))
        self.i += 1
        return t

    def parse(self) -> Node:
        n = self.ternary()
        if self.peek().kind != "eof":
            raise Unsupported("unexpected %r" % self.peek().text)
        return n

    def ternary(self):
        cond = self.binary(0)
        if self.peek().text == "?":
            self.take("?")
            a = self.ternary()
            self.take(":")
            b = self.ternary()
            return Node("ternary", args=[cond, a, b])
        return cond

    def binary(self, level):
        if level == len(BINARY_PREC):
            return self.unary()
        left = self.binary(level + 1)
        while self.peek().kind == "op" and self.peek().text in BINARY_PREC[level]:
            op = self.take().text
            left = Node("binary", op, [left, self.binary(level + 1)])
        return left

    def _cast_ahead(self):
        """'(' Type ')' followed by something castable."""
        if self.peek().text != "(":
            return None
        j, parts = self.i + 1, []
        while j < len(self.toks) and (self.toks[j].kind == "id" or self.toks[j].text == "."):
            parts.append(self.toks[j].text)
            j += 1
        name = "".join(parts)
        if name in TYPE_NAMES and j < len(self.toks) and self.toks[j].text == ")":
            nxt = self.toks[j + 1] if j + 1 < len(self.toks) else Tok("eof", "")
            if nxt.kind in ("id", "str", "num", "chr") or nxt.text in ("(", "!"):
                return name, j + 1
        return None

    def unary(self):
        t = self.peek()
        if t.text in ("!", "-", "+"):
            self.take()
            return Node("unary", t.text, [self.unary()])
        cast = self._cast_ahead()
        if cast:
            self.i = cast[1]
            return Node("cast", cast[0].split(".")[-1], [self.unary()])
        return self.postfix(self.primary())

    def primary(self):
        t = self.take()
        if t.kind == "str":
            return Node("lit", unescape(t.text), jtype="String")
        if t.kind == "chr":
            return Node("lit", unescape(t.text), jtype="String")
        if t.kind == "num":
            txt = t.text.rstrip("lLdDfF")
            if "." in txt or "e" in txt.lower() or t.text[-1] in "dDfF":
                return Node("lit", float(txt), jtype="Double")
            return Node("lit", int(txt), jtype="Long" if t.text[-1] in "lL" else "Integer")
        if t.text == "(":
            n = self.ternary()
            self.take(")")
            return n
        if t.kind == "id":
            if t.text in ("true", "false"):
                return Node("lit", t.text == "true", jtype="Boolean")
            if t.text == "null":
                return Node("lit", None, jtype="null")
            if t.text == "new":
                parts = [self.take().text]
                while self.peek().text == ".":
                    self.take(".")
                    parts.append(self.take().text)
                self.take("(")
                return Node("new", parts[-1], self.arglist())
            return Node("name", [t.text])
        raise Unsupported("unexpected token %r" % t.text)

    def arglist(self):
        args = []
        if self.peek().text != ")":
            args.append(self.ternary())
            while self.peek().text == ",":
                self.take(",")
                args.append(self.ternary())
        self.take(")")
        return args

    def postfix(self, n):
        while True:
            t = self.peek()
            if t.text == "." and self.peek(1).kind == "id":
                self.take(".")
                name = self.take().text
                if self.peek().text == "(":
                    self.take("(")
                    n = Node("call", name, self.arglist(), target=n)
                elif n.kind == "name":
                    n = Node("name", n.value + [name])
                else:
                    n = Node("field", name, target=n)
            elif t.text == "(" and n.kind == "name":
                self.take("(")
                n = Node("call", n.value[-1], self.arglist(),
                         target=Node("name", n.value[:-1]) if len(n.value) > 1 else None)
            elif t.text == "[":
                self.take("[")
                idx = self.ternary()
                self.take("]")
                n = Node("index", args=[n, idx])
            else:
                return n


def parse(src: str) -> Node:
    if not src or not src.strip():
        raise Unsupported("empty expression")
    return Parser(src).parse()


# ---------------------------------------------------------------------------
# Environment
# ---------------------------------------------------------------------------

JOB_VARS = {"jobName", "pid", "rootPid", "fatherPid", "projectName", "jobVersion", "contextStr", "currentComponent"}
NUMERIC = {"Integer", "int", "Long", "long", "Double", "double", "Float", "float", "BigDecimal", "Short", "short",
           "Byte", "byte"}
SPARK_CAST = {"String": "string", "Integer": "int", "int": "int", "Long": "long", "long": "long", "Double": "double",
              "double": "double", "Float": "float", "float": "float", "BigDecimal": "decimal(38,10)",
              "Boolean": "boolean", "boolean": "boolean", "Short": "short", "short": "short", "Date": "timestamp",
              "Timestamp": "timestamp"}


def norm_type(t: str | None) -> str | None:
    if not t:
        return None
    t = t.replace("id_", "").split(".")[-1]
    return {"int": "Integer", "long": "Long", "double": "Double", "float": "Float", "boolean": "Boolean",
            "short": "Short", "char": "String", "Character": "String", "Timestamp": "Date"}.get(t, t)


@dataclass
class Env:
    """What names mean in the expression being converted."""
    flows: dict = field(default_factory=dict)          # flow name -> {column: type}
    vars: dict = field(default_factory=dict)           # tMap Var name -> type
    context_types: dict = field(default_factory=dict)  # context var -> type
    row_alias: dict = field(default_factory=dict)      # e.g. {"input_row": "row4"} for tJavaRow
    locals: dict = field(default_factory=dict)         # scalar locals (tJava) -> type
    var_prefix: str = "__var_"


@dataclass
class Code:
    text: str
    jtype: str | None


# ---------------------------------------------------------------------------
# Emitters
# ---------------------------------------------------------------------------

def py_str(s: str) -> str:
    return repr(s)


class Emitter:
    """Shared walk; subclasses decide how leaves and operators look."""

    def __init__(self, env: Env):
        self.env = env

    def emit(self, n: Node) -> Code:
        fn = getattr(self, "e_" + n.kind, None)
        if fn is None:
            raise Unsupported("construct %s" % n.kind)
        return fn(n)


class ScalarEmitter(Emitter):
    """Driver-side Python. Static Talend classes exist in common_functions under the same names."""

    def e_lit(self, n):
        if n.jtype == "String":
            return Code(py_str(n.value), "String")
        if n.jtype == "null":
            return Code("None", "null")
        return Code(repr(n.value), n.jtype)

    def e_name(self, n):
        parts = n.value
        head = parts[0]
        if parts[-2:-1] == ["BigDecimal"] and parts[-1] in BIGDECIMAL_CONST:
            return Code("Decimal(%d)" % BIGDECIMAL_CONST[parts[-1]], "BigDecimal")
        if head == "context" and len(parts) == 2:
            return Code("context.%s" % parts[1], norm_type(self.env.context_types.get(parts[1])))
        if len(parts) == 1 and head in JOB_VARS:
            return Code(head, "String")
        if len(parts) == 1 and head in self.env.locals:
            return Code(head, self.env.locals[head])
        if len(parts) == 2 and head in self.env.flows:
            return Code("%s[%s]" % (head, py_str(parts[1])), norm_type(self.env.flows[head].get(parts[1])))
        if len(parts) == 2 and head in self.env.row_alias:
            flow = self.env.row_alias[head]
            return Code("%s[%s]" % (head, py_str(parts[1])), norm_type(self.env.flows.get(flow, {}).get(parts[1])))
        raise Unsupported("unknown name %s" % ".".join(parts))

    def e_cast(self, n):
        inner = self.emit(n.args[0])
        t = norm_type(n.value)
        if t in (None, "Object") or inner.jtype == t:
            return Code(inner.text, t or inner.jtype)
        if inner.jtype in (None, "Object", "null"):
            return Code(inner.text, t)  # reference cast (e.g. of globalMap.get): type assertion only
        if t == "String":
            return Code("jstr(%s)" % inner.text, "String")
        if t in ("Integer", "Long", "Short") and inner.jtype in NUMERIC:
            return Code("jint(%s)" % inner.text, t)
        return Code(inner.text, t)  # reference casts of Object (globalMap.get) are type assertions only

    def e_unary(self, n):
        a = self.emit(n.args[0])
        if n.value == "!":
            return Code("(not %s)" % a.text, "Boolean")
        return Code("(%s%s)" % (n.value, a.text), a.jtype)

    def e_binary(self, n):
        a, b = self.emit(n.args[0]), self.emit(n.args[1])
        op = n.value
        if op in ("==", "!="):
            if b.jtype == "null" or a.jtype == "null":
                x = a if b.jtype == "null" else b
                return Code("(%s %s None)" % (x.text, "is" if op == "==" else "is not"), "Boolean")
            return Code("(%s %s %s)" % (a.text, op, b.text), "Boolean")
        if op == "&&":
            return Code("(%s and %s)" % (a.text, b.text), "Boolean")
        if op == "||":
            return Code("(%s or %s)" % (a.text, b.text), "Boolean")
        if op == "+" and ("String" in (a.jtype, b.jtype)):
            return Code("jconcat(%s, %s)" % (a.text, b.text), "String")
        if op == "+" and (a.jtype not in NUMERIC or b.jtype not in NUMERIC):
            if a.jtype is None or b.jtype is None:
                raise Unsupported("'+' on operands of unknown type")
        if op == "/" and a.jtype in ("Integer", "Long") and b.jtype in ("Integer", "Long"):
            return Code("jint_div(%s, %s)" % (a.text, b.text), a.jtype)
        return Code("(%s %s %s)" % (a.text, op, b.text), a.jtype if a.jtype == b.jtype else "Double")

    def e_ternary(self, n):
        c, a, b = (self.emit(x) for x in n.args)
        return Code("(%s if %s else %s)" % (a.text, c.text, b.text), a.jtype if a.jtype != "null" else b.jtype)

    def e_new(self, n):
        if n.value == "Date" and not n.args:
            return Code("datetime.datetime.now()", "Date")
        if n.value == "BigDecimal" and len(n.args) == 1:
            return Code("Decimal(str(%s))" % self.emit(n.args[0]).text, "BigDecimal")
        if n.value in ("String", "StringBuilder", "StringBuffer") and len(n.args) <= 1:
            return Code(self.emit(n.args[0]).text if n.args else "''", "String")
        raise Unsupported("new %s" % n.value)

    def e_call(self, n):
        name, args = n.value, n.args
        tgt = n.target
        # globalMap.get / put
        if tgt is not None and tgt.kind == "name" and tgt.value == ["globalMap"]:
            if name == "get" and len(args) == 1:
                return Code("globalMap.get(%s)" % self.emit(args[0]).text, None)
            if name == "put" and len(args) == 2:
                return Code("globalMap.__setitem__(%s, %s)" % (self.emit(args[0]).text, self.emit(args[1]).text), None)
            if name == "containsKey" and len(args) == 1:
                return Code("(%s in globalMap)" % self.emit(args[0]).text, "Boolean")
        # Static Talend/Java classes: same names in common_functions (scalar versions)
        if tgt is not None and tgt.kind == "name" and len(tgt.value) == 1 and (tgt.value[0][:1].isupper() or tgt.value[0] in TALEND_CLASSES) \
                and tgt.value[0] not in self.env.flows:
            cls = tgt.value[0]
            key = "%s.%s" % (cls, name)
            if key in STATIC_SCALAR:
                text, rtype = STATIC_SCALAR[key]
                return Code(text % ", ".join(self.emit(a).text for a in args), rtype)
            if cls in TALEND_CLASSES:
                return Code("%s.%s(%s)" % (cls, name, ", ".join(self.emit(a).text for a in args)),
                            TALEND_RETURN.get(key))
            raise Unsupported("static %s" % key)
        if tgt is None:
            raise Unsupported("bare call %s()" % name)
        recv = self.emit(tgt)
        a = [self.emit(x) for x in args]
        if name in STRING_SCALAR:
            text, rtype, nargs = STRING_SCALAR[name]
            if nargs is not None and len(a) != nargs:
                raise Unsupported("%s with %d args" % (name, len(a)))
            return Code(text.format(r=recv.text, a=[x.text for x in a]), rtype)
        raise Unsupported("method .%s()" % name)

    def e_field(self, n):
        raise Unsupported("field access .%s" % n.value)

    def e_index(self, n):
        raise Unsupported("array index")


# Python helpers referenced here live in common_functions (jconcat, jstr, ...).
STATIC_SCALAR = {
    "String.valueOf": ("jstr(%s)", "String"),
    "Integer.parseInt": ("int(%s)", "Integer"),
    "Integer.valueOf": ("int(%s)", "Integer"),
    "Long.parseLong": ("int(%s)", "Long"),
    "Long.valueOf": ("int(%s)", "Long"),
    "Double.parseDouble": ("float(%s)", "Double"),
    "Double.valueOf": ("float(%s)", "Double"),
    "Boolean.parseBoolean": ("jbool(%s)", "Boolean"),
    "Math.abs": ("abs(%s)", None),
    "Math.max": ("max(%s)", None),
    "Math.min": ("min(%s)", None),
    "System.currentTimeMillis": ("jmillis(%s)", "Long"),
    "System.getProperty": ("jsysprop(%s)", "String"),
    "System.exit": ("job_exit(%s)", None),
    "BigDecimal.valueOf": ("Decimal(str(%s))", "BigDecimal"),
}
TALEND_CLASSES = {"TalendDate", "StringHandling", "Relational", "Numeric", "Mathematical", "TalendString",
                  "NumberUtils", "data_quality", "TalendDataGenerator"}
TALEND_RETURN = {
    "TalendDate.getCurrentDate": "Date", "TalendDate.formatDate": "String", "TalendDate.parseDate": "Date",
    "TalendDate.getDate": "String", "TalendDate.addDate": "Date", "TalendDate.diffDate": "Long",
    "TalendDate.diffDateFloor": "Long", "TalendDate.compareDate": "Integer", "TalendDate.isDate": "Boolean",
    "TalendDate.getFirstDayOfMonth": "Date", "TalendDate.getLastDayOfMonth": "Date",
    "TalendDate.TO_CHAR": "String", "TalendDate.TO_DATE": "Date", "StringHandling.INDEX": "Integer",
    "Relational.ISNULL": "Boolean", "StringHandling.UPCASE": "String", "StringHandling.DOWNCASE": "String",
    "StringHandling.TRIM": "String", "StringHandling.LEFT": "String", "StringHandling.RIGHT": "String",
    "StringHandling.LEN": "Integer", "NumberUtils.safeBigDecimal": "BigDecimal", "Numeric.sequence": "Integer",
    "data_quality.isEmailValid": "Boolean", "data_quality.isdateValid": "Boolean",
    "data_quality.isMobilevalid": "Boolean", "data_quality.extractLast10Digit": "String",
}
STRING_SCALAR = {   # receiver method -> (template, return type, arg count or None)
    "equals": ("jequals({r}, {a[0]})", "Boolean", 1),
    "equalsIgnoreCase": ("jequals_ic({r}, {a[0]})", "Boolean", 1),
    "trim": ("{r}.strip()", "String", 0),
    "toUpperCase": ("{r}.upper()", "String", 0),
    "toLowerCase": ("{r}.lower()", "String", 0),
    "length": ("len({r})", "Integer", 0),
    "isEmpty": ("(len({r}) == 0)", "Boolean", 0),
    "contains": ("({a[0]} in {r})", "Boolean", 1),
    "startsWith": ("{r}.startswith({a[0]})", "Boolean", 1),
    "endsWith": ("{r}.endswith({a[0]})", "Boolean", 1),
    "toString": ("jstr({r})", "String", 0),
    "replace": ("{r}.replace({a[0]}, {a[1]})", "String", 2),
    "replaceAll": ("jreplace_all({r}, {a[0]}, {a[1]})", "String", 2),
    "intValue": ("int({r})", "Integer", 0),
    "longValue": ("int({r})", "Long", 0),
    "doubleValue": ("float({r})", "Double", 0),
    "getTime": ("jmillis({r})", "Long", 0),
    "before": ("({r} < {a[0]})", "Boolean", 1),
    "after": ("({r} > {a[0]})", "Boolean", 1),
    "compareTo": ("jcompare({r}, {a[0]})", "Integer", 1),
    "matches": ("jmatches({r}, {a[0]})", "Boolean", 1),
    "indexOf": ("{r}.find({a[0]})", "Integer", 1),
    "add": ("({r} + {a[0]})", "BigDecimal", 1),
    "subtract": ("({r} - {a[0]})", "BigDecimal", 1),
    "multiply": ("({r} * {a[0]})", "BigDecimal", 1),
}


class ColumnEmitter(Emitter):
    """PySpark Column code. Driver values (context, globalMap, job vars) are wrapped in F.lit()."""

    def __init__(self, env: Env):
        super().__init__(env)
        self.scalar = ScalarEmitter(env)

    def lit_of(self, code: Code) -> Code:
        return Code("F.lit(%s)" % code.text, code.jtype)

    def is_driver_only(self, n: Node) -> bool:
        """True if the subtree uses no row columns: compute it once in Python, then F.lit()."""
        if n.kind == "name":
            parts = n.value
            return not ((len(parts) == 2 and (parts[0] in self.env.flows or parts[0] in self.env.row_alias
                                              or parts[0] == "Var")))
        if n.kind == "call" and n.target is not None and n.target.kind == "name" \
                and n.target.value == ["TalendDate"] and n.value == "getCurrentDate":
            return False   # keep per-query current_timestamp(), not driver time
        if n.kind == "call" and n.target is not None and n.target.kind == "name" and n.target.value == ["Numeric"]:
            return False
        kids = list(n.args) + ([n.target] if n.target is not None else [])
        return all(self.is_driver_only(k) for k in kids if isinstance(k, Node))

    def emit(self, n: Node) -> Code:
        if n.kind != "lit" and self.is_driver_only(n):
            try:
                return self.lit_of(self.scalar.emit(n))
            except Unsupported:
                pass
        return super().emit(n)

    def e_lit(self, n):
        if n.jtype == "String":
            return Code("F.lit(%s)" % py_str(n.value), "String")
        if n.jtype == "null":
            return Code("F.lit(None)", "null")
        return Code("F.lit(%r)" % (n.value,), n.jtype)

    def e_name(self, n):
        parts = n.value
        if parts[-2:-1] == ["BigDecimal"] and parts[-1] in BIGDECIMAL_CONST:
            return Code('F.lit(%d).cast("decimal(38,10)")' % BIGDECIMAL_CONST[parts[-1]], "BigDecimal")
        if len(parts) == 2 and parts[0] == "Var":
            return Code('F.col("%s%s")' % (self.env.var_prefix, parts[1]), norm_type(self.env.vars.get(parts[1])))
        if len(parts) == 2 and parts[0] in self.env.row_alias:
            flow = self.env.row_alias[parts[0]]
            return Code('F.col("%s")' % parts[1], norm_type(self.env.flows.get(flow, {}).get(parts[1])))
        if len(parts) == 2 and parts[0] in self.env.flows:
            return Code('F.col("%s.%s")' % (parts[0], parts[1]), norm_type(self.env.flows[parts[0]].get(parts[1])))
        return self.lit_of(self.scalar.emit(n))

    def e_cast(self, n):
        inner = self.emit(n.args[0])
        t = norm_type(n.value)
        if t in (None, "Object") or inner.jtype == t:
            return Code(inner.text, t or inner.jtype)
        if inner.jtype in (None, "Object", "null"):
            return Code(inner.text, t)  # reference cast: type assertion only
        if t in SPARK_CAST:
            return Code('%s.cast("%s")' % (inner.text, SPARK_CAST[t]), t)
        raise Unsupported("cast to %s" % n.value)

    def e_unary(self, n):
        a = self.emit(n.args[0])
        if n.value == "!":
            return Code("(~%s)" % a.text, "Boolean")
        return Code("(%s%s)" % (n.value, a.text), a.jtype)

    def e_binary(self, n):
        a, b = self.emit(n.args[0]), self.emit(n.args[1])
        op = n.value
        if op in ("==", "!="):
            if b.jtype == "null" or a.jtype == "null":
                x = a if b.jtype == "null" else b
                return Code("%s.%s()" % (x.text, "isNull" if op == "==" else "isNotNull"), "Boolean")
            return Code("(%s %s %s)" % (a.text, op, b.text), "Boolean")
        if op == "&&":
            return Code("(%s & %s)" % (a.text, b.text), "Boolean")
        if op == "||":
            return Code("(%s | %s)" % (a.text, b.text), "Boolean")
        if op == "+" and "String" in (a.jtype, b.jtype):
            return Code("concat_java(%s, %s)" % (a.text, b.text), "String")
        if op in "+-*/%" and (a.jtype not in NUMERIC or b.jtype not in NUMERIC):
            if a.jtype is None or b.jtype is None:
                raise Unsupported("'%s' on operands of unknown type" % op)
            if a.jtype == "Date" or b.jtype == "Date":
                raise Unsupported("date arithmetic")
        if op == "/" and a.jtype in ("Integer", "Long") and b.jtype in ("Integer", "Long"):
            return Code("(%s / %s).cast(\"long\")" % (a.text, b.text), a.jtype)
        if op in ("<", ">", "<=", ">="):
            return Code("(%s %s %s)" % (a.text, op, b.text), "Boolean")
        return Code("(%s %s %s)" % (a.text, op, b.text), a.jtype if a.jtype == b.jtype else "Double")

    def e_ternary(self, n):
        c, a, b = (self.emit(x) for x in n.args)
        return Code("F.when(%s, %s).otherwise(%s)" % (c.text, a.text, b.text),
                    a.jtype if a.jtype != "null" else b.jtype)

    def e_new(self, n):
        if n.value == "Date" and not n.args:
            return Code("F.current_timestamp()", "Date")
        if n.value == "BigDecimal" and len(n.args) == 1:
            return Code('%s.cast("decimal(38,10)")' % self.emit(n.args[0]).text, "BigDecimal")
        raise Unsupported("new %s" % n.value)

    def raw_or_emit(self, node: Node, raw: bool) -> str:
        if raw:
            if node.kind == "lit" and node.jtype in ("String", "Integer", "Long"):
                return repr(node.value)
            if node.kind == "unary" and node.value == "-" and node.args[0].kind == "lit":
                return repr(-node.args[0].value)
            if self.is_driver_only(node):
                return self.scalar.emit(node).text  # e.g. a pattern held in context
            raise Unsupported("argument must be a constant here")
        return self.emit(node).text

    def e_call(self, n):
        name, args, tgt = n.value, n.args, n.target
        if tgt is not None and tgt.kind == "name" and len(tgt.value) == 1 \
                and (tgt.value[0][:1].isupper() or tgt.value[0] in TALEND_CLASSES) and tgt.value[0] not in self.env.flows:
            key = "%s.%s" % (tgt.value[0], name)
            if key in STATIC_COLUMN:
                text, rtype = STATIC_COLUMN[key]
                raw = RAW_ARGS.get(key, ())
                return Code(text.format(*[self.raw_or_emit(a, i in raw) for i, a in enumerate(args)]), rtype)
            raise Unsupported("static %s in a column expression" % key)
        if tgt is None:
            raise Unsupported("bare call %s()" % name)
        recv = self.emit(tgt)
        if name == "substring" and 1 <= len(args) <= 2:
            start = self.raw_or_emit(args[0], True)
            if len(args) == 1:
                return Code("%s.substr(%s + 1, 2147483647)" % (recv.text, start), "String")
            end = self.raw_or_emit(args[1], True)
            return Code("%s.substr(%s + 1, (%s) - (%s))" % (recv.text, start, end, start), "String")
        if name == "matches" and len(args) == 1:
            pattern = self.raw_or_emit(args[0], True)
            return Code('%s.rlike("^(?:" + %s + ")$")' % (recv.text, pattern), "Boolean")
        if name in BIGDECIMAL_OPS and len(args) == 1:
            other = self.emit(args[0])
            return Code("(%s %s %s)" % (recv.text, BIGDECIMAL_OPS[name], other.text), "BigDecimal")
        if name == "compareTo" and len(args) == 1:
            return Code("jcompare_col(%s, %s)" % (recv.text, self.emit(args[0]).text), "Integer")
        if name == "setScale" and len(args) in (1, 2):
            scale = self.raw_or_emit(args[0], True)
            mode = args[1].value[-1] if len(args) == 2 and args[1].kind == "name" else None
            if mode in ("HALF_UP", None):
                return Code("F.round(%s, %s)" % (recv.text, scale), "BigDecimal")
            raise Unsupported("setScale rounding mode %s" % mode)
        if name == "replace" and len(args) == 2:
            if not (args[0].kind == "lit" and args[1].kind == "lit"):
                raise Unsupported(".replace() with non-literal arguments")
            pattern = re.escape(str(args[0].value))
            repl = str(args[1].value).replace("\\", "\\\\").replace("$", "\\$")
            return Code("F.regexp_replace(%s, %r, %r)" % (recv.text, pattern, repl), "String")
        a = [self.emit(x) for x in args]
        if name in STRING_COLUMN:
            text, rtype, nargs = STRING_COLUMN[name]
            if nargs is not None and len(a) != nargs:
                raise Unsupported("%s with %d args" % (name, len(a)))
            return Code(text.format(r=recv.text, a=[x.text for x in a]), rtype)
        raise Unsupported("method .%s() in a column expression" % name)

    def e_field(self, n):
        raise Unsupported("field access .%s" % n.value)

    def e_index(self, n):
        raise Unsupported("array index")


BIGDECIMAL_CONST = {"ZERO": 0, "ONE": 1, "TEN": 10}
BIGDECIMAL_OPS = {"add": "+", "subtract": "-", "multiply": "*", "divide": "/"}

# Argument positions that must stay plain Python values (patterns, lengths, units).
RAW_ARGS = {
    "TalendDate.formatDate": (0,), "TalendDate.parseDate": (0,), "TalendDate.getDate": (0,),
    "TalendDate.addDate": (2,), "TalendDate.diffDate": (2,), "TalendDate.diffDateFloor": (2,),
    "TalendDate.isDate": (1,), "TalendDate.TO_CHAR": (1,), "TalendDate.TO_DATE": (1,),
    "StringHandling.LEFT": (1,), "StringHandling.RIGHT": (1,), "StringHandling.INDEX": (1,),
}
STATIC_COLUMN = {
    "TalendDate.getCurrentDate": ("getCurrentDate()", "Date"),
    "TalendDate.formatDate": ("formatDate({0}, {1})", "String"),
    "TalendDate.parseDate": ("parseDate({0}, {1})", "Date"),
    "TalendDate.getDate": ("getDate({0})", "String"),
    "TalendDate.addDate": ("addDate({0}, {1}, {2})", "Date"),
    "TalendDate.diffDate": ("diffDate({0}, {1}, {2})", "Long"),
    "TalendDate.diffDateFloor": ("diffDateFloor({0}, {1}, {2})", "Long"),
    "TalendDate.compareDate": ("jcompare_col({0}, {1})", "Integer"),
    "TalendDate.isDate": ("isDate({0}, {1})", "Boolean"),
    "TalendDate.getFirstDayOfMonth": ("getFirstDayOfMonth({0})", "Date"),
    "TalendDate.getLastDayOfMonth": ("getLastDayOfMonth({0})", "Date"),
    "TalendDate.TO_CHAR": ("formatDate({1}, {0})", "String"),
    "TalendDate.TO_DATE": ("parseDate({1}, {0})", "Date"),
    "Relational.ISNULL": ("ISNULL({0})", "Boolean"),
    "StringHandling.INDEX": ("INDEX({0}, {1})", "Integer"),
    "StringHandling.UPCASE": ("UPCASE({0})", "String"),
    "StringHandling.DOWNCASE": ("DOWNCASE({0})", "String"),
    "StringHandling.TRIM": ("TRIM({0})", "String"),
    "StringHandling.LEFT": ("LEFT({0}, {1})", "String"),
    "StringHandling.RIGHT": ("RIGHT({0}, {1})", "String"),
    "StringHandling.LEN": ("LEN({0})", "Integer"),
    "NumberUtils.safeBigDecimal": ("safeBigDecimal({0})", "BigDecimal"),
    "data_quality.isEmailValid": ("isEmailValid({0})", "Boolean"),
    "data_quality.isdateValid": ("isdateValid({0})", "Boolean"),
    "data_quality.isMobilevalid": ("isMobilevalid({0})", "Boolean"),
    "data_quality.extractLast10Digit": ("extractLast10Digit({0})", "String"),
    "String.valueOf": ('{0}.cast("string")', "String"),
    "Integer.parseInt": ('{0}.cast("int")', "Integer"),
    "Integer.valueOf": ('{0}.cast("int")', "Integer"),
    "Long.parseLong": ('{0}.cast("long")', "Long"),
    "Long.valueOf": ('{0}.cast("long")', "Long"),
    "Double.parseDouble": ('{0}.cast("double")', "Double"),
    "Double.valueOf": ('{0}.cast("double")', "Double"),
    "Math.abs": ("F.abs({0})", "Double"),
    "BigDecimal.valueOf": ('{0}.cast("decimal(38,10)")', "BigDecimal"),
    "Boolean.parseBoolean": ('F.coalesce(F.lower({0}) == F.lit("true"), F.lit(False))', "Boolean"),
}
STRING_COLUMN = {
    "equals": ("F.coalesce({r} == {a[0]}, F.lit(False))", "Boolean", 1),
    "equalsIgnoreCase": ("F.coalesce(F.lower({r}) == F.lower({a[0]}), F.lit(False))", "Boolean", 1),
    "trim": ("TRIM({r})", "String", 0),
    "toUpperCase": ("F.upper({r})", "String", 0),
    "toLowerCase": ("F.lower({r})", "String", 0),
    "length": ("F.length({r})", "Integer", 0),
    "isEmpty": ("(F.length({r}) == 0)", "Boolean", 0),
    "contains": ("{r}.contains({a[0]})", "Boolean", 1),
    "startsWith": ("{r}.startswith({a[0]})", "Boolean", 1),
    "endsWith": ("{r}.endswith({a[0]})", "Boolean", 1),
    "toString": ('{r}.cast("string")', "String", 0),
    "replaceAll": ("F.regexp_replace({r}, {a[0]}, {a[1]})", "String", 2),
    "intValue": ('{r}.cast("int")', "Integer", 0),
    "longValue": ('{r}.cast("long")', "Long", 0),
    "doubleValue": ('{r}.cast("double")', "Double", 0),
    "before": ("({r} < {a[0]})", "Boolean", 1),
    "after": ("({r} > {a[0]})", "Boolean", 1),
}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def to_column(src: str, env: Env) -> Code:
    """Talend Java expression -> PySpark Column code (raises Unsupported).

    Numeric.sequence is only accepted as the whole expression: Talend advances
    the counter only for rows that evaluate it, which a window function can
    reproduce for an unconditional column but not inside a ternary.
    """
    tree = parse(src)
    if tree.kind == "call" and tree.target is not None and tree.target.kind == "name"             and tree.target.value == ["Numeric"] and tree.value == "sequence" and len(tree.args) == 3:
        sc = ScalarEmitter(env)
        name, start, step = (sc.emit(a).text for a in tree.args)
        return Code("sequence_col(%s, %s, %s)" % (name, start, step), "Integer")
    return ColumnEmitter(env).emit(tree)


def to_scalar(src: str, env: Env) -> Code:
    """Talend Java expression -> driver-side Python code (raises Unsupported)."""
    return ScalarEmitter(env).emit(parse(src))


def functions_used(src: str) -> list[str]:
    """Static Class.method names in an expression (for catalogues)."""
    return sorted(set(re.findall(r"\b([A-Z]\w*\.\w+)\s*\(", src)))
