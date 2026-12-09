"""Talend tJava / tJavaRow statement blocks -> driver-side Python lines.

Covers the statement forms that make up the bulk of the repo's Java (see
analysis §5): local declarations, assignments to context / globalMap /
output_row / locals, globalMap.put, System.out.println, if / else if / else,
and Talend's empty placeholder. Loops, try/catch, classes and anything else
raise Unsupported, and the caller stubs the whole block.
"""
from __future__ import annotations

import re

from .java_expr import Env, Unsupported, norm_type, to_scalar, tokenize

PLACEHOLDER = re.compile(r'^\s*String\s+foo\s*=\s*"bar"\s*;\s*$')
DECL_TYPES = {"String", "int", "Integer", "long", "Long", "double", "Double", "float", "Float", "boolean", "Boolean",
              "java.util.Date", "Date", "BigDecimal", "java.math.BigDecimal", "Object", "short", "Short"}


def _src(toks) -> str:
    return " ".join(t.text for t in toks)


class StmtParser:
    def __init__(self, code: str, env: Env):
        self.toks = tokenize(code)
        self.i = 0
        self.env = env
        self.lines: list[str] = []

    def peek(self, k=0):
        j = self.i + k
        return self.toks[j].text if j < len(self.toks) else None

    def run(self) -> list[str]:
        while self.i < len(self.toks):
            self.statement(0)
        return self.lines or ["pass"]

    def emit(self, depth, text):
        self.lines.append("    " * depth + text)

    def block_or_stmt(self, depth):
        start = len(self.lines)
        if self.peek() == "{":
            self.i += 1
            while self.peek() != "}":
                if self.peek() is None:
                    raise Unsupported("unclosed block")
                self.statement(depth)
            self.i += 1
        else:
            self.statement(depth)
        if len(self.lines) == start:
            self.emit(depth, "pass")

    def paren_expr(self):
        if self.peek() != "(":
            raise Unsupported("expected (")
        depth, j = 0, self.i
        while j < len(self.toks):
            t = self.toks[j].text
            depth += t == "("
            depth -= t == ")"
            if depth == 0:
                break
            j += 1
        src = _src(self.toks[self.i + 1:j])
        self.i = j + 1
        return to_scalar(src, self.env).text

    def until_semicolon(self):
        depth, j = 0, self.i
        while j < len(self.toks):
            t = self.toks[j].text
            if t in "([{":
                depth += 1
            elif t in ")]}":
                depth -= 1
            elif t == ";" and depth == 0:
                break
            j += 1
        if j >= len(self.toks):
            raise Unsupported("missing ;")
        toks = self.toks[self.i:j]
        self.i = j + 1
        return toks

    def statement(self, depth):
        t = self.peek()
        if t == ";":
            self.i += 1
            return
        if t == "{":
            self.block_or_stmt(depth)
            return
        if t == "if":
            self.i += 1
            cond = self.paren_expr()
            self.emit(depth, "if %s:" % cond)
            self.block_or_stmt(depth + 1)
            while self.peek() == "else":
                self.i += 1
                if self.peek() == "if":
                    self.i += 1
                    cond = self.paren_expr()
                    self.emit(depth, "elif %s:" % cond)
                else:
                    self.emit(depth, "else:")
                self.block_or_stmt(depth + 1)
                if self.lines[-1].strip().startswith("else") is False and self.peek() != "else":
                    break
            return
        if t in ("for", "while", "do", "try", "switch", "return", "throw", "class", "new", "synchronized", "break",
                 "continue"):
            raise Unsupported("statement '%s'" % t)
        toks = self.until_semicolon()
        self.simple(depth, toks)

    def simple(self, depth, toks):
        texts = [t.text for t in toks]
        # declaration: Type name [= expr]
        type_len = 0
        while type_len < len(texts) and (texts[type_len] not in ("=", "(") and type_len < 5):
            type_len += 1
        if len(texts) >= 2 and (texts[0] in DECL_TYPES or ".".join(texts[0:5:2]) in DECL_TYPES) \
                and re.fullmatch(r"[A-Za-z_]\w*", texts[1] if texts[0] in DECL_TYPES else texts[5] if len(texts) > 5 else ""):
            tname = texts[0] if texts[0] in DECL_TYPES else ".".join(texts[0:5:2])
            k = 1 if texts[0] in DECL_TYPES else 5
            name = texts[k]
            self.env.locals[name] = norm_type(tname)
            if len(texts) > k + 1:
                if texts[k + 1] != "=":
                    raise Unsupported("declaration form")
                self.emit(depth, "%s = %s" % (name, to_scalar(_src(toks[k + 2:]), self.env).text))
            else:
                self.emit(depth, "%s = None" % name)
            return
        # System.out.println / print
        if texts[:4] == ["System", ".", "out", "."] and len(texts) > 5 and texts[4] in ("println", "print"):
            arg = _src(toks[6:-1])
            self.emit(depth, "print(%s)" % (("jstr(%s)" % to_scalar(arg, self.env).text) if arg.strip() else "''"))
            return
        # assignment (top-level '=' or '+=')
        depth0, eq = 0, None
        for j, x in enumerate(texts):
            if x in "([{":
                depth0 += 1
            elif x in ")]}":
                depth0 -= 1
            elif x == "=" and depth0 == 0:
                eq = j
                break
        if eq is not None:
            op = "="
            lhs_toks, rhs_toks = toks[:eq], toks[eq + 1:]
            if lhs_toks and lhs_toks[-1].text in "+-*/":
                op = lhs_toks[-1].text + "="
                lhs_toks = lhs_toks[:-1]
            lhs = [t.text for t in lhs_toks]
            rhs = to_scalar(_src(rhs_toks), self.env).text
            if op == "+=" and self.env.locals.get(lhs[0]) == "String":
                rhs, op = "jconcat(%s, %s)" % (lhs[0], rhs), "="
            if len(lhs) == 3 and lhs[0] == "context" and lhs[1] == ".":
                self.emit(depth, "context.%s %s %s" % (lhs[2], op, rhs))
            elif len(lhs) == 3 and lhs[0] in ("output_row", "input_row") and lhs[1] == ".":
                self.emit(depth, '%s["%s"] %s %s' % (lhs[0], lhs[2], op, rhs))
            elif len(lhs) == 1 and re.fullmatch(r"[A-Za-z_]\w*", lhs[0]):
                if lhs[0] not in self.env.locals:
                    raise Unsupported("assignment to undeclared %s" % lhs[0])
                self.emit(depth, "%s %s %s" % (lhs[0], op, rhs))
            else:
                raise Unsupported("assignment target %s" % "".join(lhs))
            return
        # ++ / --
        if len(texts) == 2 and texts[1] in ("++", "--") and texts[0] in self.env.locals:
            self.emit(depth, "%s %s= 1" % (texts[0], "+" if texts[1] == "++" else "-"))
            return
        # expression statement (globalMap.put, method calls)
        code = to_scalar(_src(toks), self.env).text
        m = re.fullmatch(r"globalMap\.__setitem__\((.*)\)", code, re.S)
        if m:
            k, v = _split_top(m.group(1))
            self.emit(depth, "globalMap[%s] = %s" % (k, v))
            return
        self.emit(depth, code)


def _split_top(args: str):
    depth, quote = 0, None
    for i, ch in enumerate(args):
        if quote:
            if ch == quote and args[i - 1] != "\\":
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            return args[:i].strip(), args[i + 1:].strip()
    raise Unsupported("globalMap.put arguments")


def translate_block(code: str, env: Env) -> list[str]:
    """Java statements -> Python lines (raises Unsupported)."""
    if not code or not code.strip() or PLACEHOLDER.match(re.sub(r"//[^\n]*|/\*.*?\*/", "", code, flags=re.S)):
        return ["pass  # Talend placeholder code"]
    stripped = re.sub(r"//[^\n]*|/\*.*?\*/", "", code, flags=re.S)
    if not stripped.strip():
        return ["pass  # only comments"]
    return StmtParser(code, env).run()
