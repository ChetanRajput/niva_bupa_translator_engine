"""Talend job design (.item XML) -> compact JSON model.

Usage:
    python -I -m translator.extract                 # all jobs -> build/compact/
    python -I -m translator.extract <job.item> ...  # selected jobs, printed to stdout

The compact model is the only view of a job that the translator and any LLM
see. It keeps everything that affects behaviour and drops Studio layout,
defaults and credentials. Conventions:

  * params: Talend elementParameters with a meaningful value. A boolean that is
    absent means false (Talend stores every parameter, so nothing is lost).
    Values are kept as the raw Java expression text (e.g. '"abc"', 'context.x').
  * tables: table-type parameters as a list of row dicts.
  * queries: Java string expressions split into literal/expression parts plus a
    readable template with {expr} placeholders.
  * schemas: output schema per metadata block (usually the node's FLOW output).
  * links: data links (FLOW, REJECT, ITERATE ...) and trigger links
    (SUBJOB_OK, RUN_IF ...) between nodes; tMap lookups are flagged.
  * subjobs: groups of nodes joined by data links, with the trigger graph
    between them; this is the order the generated code follows.
"""
from __future__ import annotations

import collections
import json
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATHS = json.loads((ROOT / "config" / "paths.json").read_text())
CLEAN = (ROOT / PATHS["clean_repo"]).resolve()
OUT = ROOT / "build" / "compact"

TRIGGERS = {"SUBJOB_OK", "SUBJOB_ERROR", "COMPONENT_OK", "COMPONENT_ERROR", "RUN_IF",
            "PARALLELIZE", "SYNCHRONIZE"}

NOISE = re.compile(
    r"^(SCREEN_|HINT$|INFORMATION$|COMMENT$|CONNECTION_FORMAT$|VALIDATION_RULES$|TSTATCATCHER_STATS$|"
    r"ENCODING|PROPERTY:|SCHEMA:|SCHEMA_REJECT:|REPOSITORY_|.*_IMPLICIT_CONTEXT$|JAVA_LIBRARY_PATH$|HELP$|FAMILY$|"
    r"VERSION$|STARTABLE$|COMPONENT_NAME$|SUBTREE_START$|END_OF_FLOW$|UNIQUE_NAME$|ACTIVATE$|"
    r"MONITOR_CONNECTION$|TRACES_|LOG4J|JOB_RUN_VM|OOZIE_|STATANDLOG|IMPLICITCONTEXT|IMPLICIT_TCONTEXTLOAD|"
    r"MULTI_THREAD|PARALLELIZE_UNIT_SIZE$|DRIVER_JAR|DB_VERSION$|PASS$|PASSWORD$|AUTH_PASSWORD$|TOKEN$|"
    r"USER$|AUTH_USERNAME$|LOCALHOST$|PERSONAL_NAME$|IMPORTANCE$|CHECK_ATTACHMENT$|"
    r"SUBJOB_(TITLE_)?COLOR$|SUBJOB_DISPLAYED$|DUMMY$|PREVIEW$|CONNECTION_TYPE$|TYPE$|TEMP_DIR$|"
    r"SPECIFY_DATASOURCE_ALIAS$|DATASOURCE_ALIAS$|NOTE$|NOTETXT$|SHOW_.*|.*_INFO$)"
)
EMPTY = {"", '""', "false", "&quot;&quot;"}
JOB_LEVEL_KEEP = re.compile(r"^(IMPLICIT_TCONTEXTLOAD|IMPLICITCONTEXT_USE_PROJECT_SETTINGS|FROM_FILE_FLAG_IMPLICIT_CONTEXT|"
                            r"FROM_DATABASE_FLAG_IMPLICIT_CONTEXT|FIELDSEPARATOR|MULTI_THREAD_EXECATION)")
QUERY_PARAMS = {"QUERY", "QUERY_CONDITION", "WHERE_CLAUSES"}
CONNECTION_FIELDS = ("HOST", "PORT", "DBNAME", "SCHEMA_DB", "PROPERTIES", "URL", "JDBC_URL", "DRIVER_CLASS",
                     "DB_VERSION", "LOCAL_SERVICE_NAME", "CONNECTION_TYPE", "MAPPING", "DRIVER_JAR")
CODE_PARAMS = {"CODE", "CODE_START", "CODE_MAIN", "CODE_END", "IMPORT"}

# Component families that become Delta reads/writes; everything else that touches
# an external system is a non-Delta source (decision D2).
DELTA_FAMILY = re.compile(r"^tPostgresql")
EXTERNAL = re.compile(r"^(JDBC|tJDBC|tOracle|tMSSql|tMysql|tFile(Input|Output)|tFTP|tSFTP|tREST|tHttp|tS3|tSystem|tFileList|"
                      r"tFileArchive|tFileDelete|tFileExist|tFileCopy)")


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def kids(el, name):
    return [c for c in el if local(c.tag) == name]


# ---------------------------------------------------------------------------
# Java string expressions (queries)
# ---------------------------------------------------------------------------

_JAVA_ESC = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "'": "'", "\\": "\\", "b": "\b", "f": "\f"}


def split_java_concat(expr: str) -> list[dict]:
    """Split a Java expression on top-level '+' into string literals and expressions.

    '"select * from t where a = \'" + context.x + "\'"' ->
        [{"s": "select * from t where a = '"}, {"e": "context.x"}, {"s": "'"}]
    Anything that is not a plain concatenation ends up as one {"e": ...} part.
    """
    parts, buf, i, depth, n = [], [], 0, 0, len(expr)
    pending_literal = None

    def flush():
        nonlocal pending_literal
        text = "".join(buf).strip()
        if pending_literal is not None and not text:
            parts.append({"s": pending_literal})
        elif text or pending_literal is not None:
            raw = ('"%s"' % pending_literal if pending_literal is not None else "") + text
            parts.append({"e": raw.strip()})
        buf.clear()
        pending_literal = None

    while i < n:
        ch = expr[i]
        if ch == '"' and depth == 0 and not "".join(buf).strip() and pending_literal is None:
            j, out = i + 1, []
            while j < n and expr[j] != '"':
                if expr[j] == "\\" and j + 1 < n:
                    out.append(_JAVA_ESC.get(expr[j + 1], expr[j + 1]))
                    j += 2
                else:
                    out.append(expr[j])
                    j += 1
            pending_literal = "".join(out)
            i = j + 1
            continue
        if ch == '"':  # string inside a larger expression: copy verbatim
            j = i + 1
            while j < n and expr[j] != '"':
                j += 2 if expr[j] == "\\" else 1
            buf.append(expr[i:j + 1])
            i = j + 1
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        if ch == "+" and depth == 0:
            flush()
        elif pending_literal is not None and not ch.isspace():
            # literal followed by something other than '+': not a plain concat
            buf.append('"%s"' % pending_literal.replace('"', '\\"'))
            pending_literal = None
            buf.append(ch)
        else:
            buf.append(ch)
        i += 1
    flush()
    return parts


def query_model(expr: str) -> dict:
    parts = split_java_concat(expr)
    template = "".join(p["s"] if "s" in p else "{%s}" % p["e"] for p in parts)
    return {"template": template, "exprs": [p["e"] for p in parts if "e" in p], "parts": parts}


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------

def table_rows(param) -> list[dict]:
    """elementValue children -> rows. A new row starts when the first column repeats."""
    rows, row, first = [], {}, None
    for ev in kids(param, "elementValue"):
        ref, val = ev.get("elementRef"), ev.get("value", "")
        if first is None:
            first = ref
        if ref == first and row:
            rows.append(row)
            row = {}
        if val not in EMPTY:
            row[ref] = val
    if row:
        rows.append(row)
    return rows


def column_model(col) -> dict:
    c = {"name": col.get("name"), "type": (col.get("type") or "").replace("id_", "")}
    if col.get("key") == "true":
        c["key"] = True
    if col.get("nullable") == "false":
        c["nullable"] = False
    for attr in ("length", "precision"):
        v = col.get(attr)
        if v and v.lstrip("-").isdigit() and int(v) > 0:
            c[attr] = int(v)
    for attr in ("pattern", "sourceType", "default", "comment"):
        v = col.get(attr)
        if v and v not in EMPTY:
            c["dbType" if attr == "sourceType" else attr] = v
    return c


def mapper_model(nd) -> dict:
    def entries(t, with_expr=True):
        out = []
        for e in kids(t, "mapperTableEntries"):
            d = {"name": e.get("name"), "type": (e.get("type") or "").replace("id_", "")}
            if e.get("expression") and e.get("expression").strip():
                d["expr"] = e.get("expression").strip()
            if e.get("nullable") == "false":
                d["nullable"] = False
            if e.get("operator"):
                d["operator"] = e.get("operator")
            out.append(d)
        return out

    def flags(t, names):
        d = {}
        for a in names:
            v = t.get(a)
            if v and v not in EMPTY:
                d[a] = True if v == "true" else v
        return d

    model = {"inputs": [], "vars": [], "outputs": []}
    for t in kids(nd, "inputTables"):
        d = {"name": t.get("name"), "lookup": bool(model["inputs"])}
        d.update(flags(t, ("matchingMode", "lookupMode", "innerJoin", "activateExpressionFilter",
                           "expressionFilter", "activateGlobalMap", "persistent")))
        if d.get("expressionFilter") and not d.get("activateExpressionFilter"):
            d.pop("expressionFilter")
        d["columns"] = entries(t)
        d["join_keys"] = [{"col": c["name"], "expr": c["expr"]} for c in d["columns"] if "expr" in c]
        d["columns"] = [c["name"] for c in d["columns"]]
        model["inputs"].append(d)
    for t in kids(nd, "varTables"):
        model["vars"].extend(entries(t))
    for t in kids(nd, "outputTables"):
        d = {"name": t.get("name")}
        d.update(flags(t, ("reject", "rejectInnerJoin", "errorRejectOutput", "activateExpressionFilter",
                           "expressionFilter", "activateCondensedTool")))
        if d.get("expressionFilter") and not d.get("activateExpressionFilter"):
            d.pop("expressionFilter")
        d["columns"] = entries(t)
        model["outputs"].append(d)
    return model


def node_model(node) -> tuple[str, dict]:
    params, tables, queries = {}, {}, {}
    name, active = None, True
    for p in kids(node, "elementParameter"):
        pname, value = p.get("name"), p.get("value") or ""
        if pname == "UNIQUE_NAME":
            name = value
            continue
        if pname == "ACTIVATE":
            active = value != "false"
            continue
        if kids(p, "elementValue"):
            rows = table_rows(p)
            if rows:
                tables[pname] = rows
            continue
        if NOISE.match(pname) or value in EMPTY:
            continue
        if pname == "LABEL" and "__" in value:
            continue
        if "@@REDACTED@@" in value:
            continue
        if pname in QUERY_PARAMS:
            queries[pname] = query_model(value)  # lossless split; the raw text is not kept twice
        else:
            params[pname] = value
    if params.get("USE_EXISTING_CONNECTION") == "true":
        # Talend ignores the component's own connection fields here (decision D6).
        for k in CONNECTION_FIELDS:
            params.pop(k, None)
    for tname in list(tables):
        # Rows holding only the column name mean "every option false": no information.
        rows = [r for r in tables[tname] if set(r) - {"SCHEMA_COLUMN"}]
        if rows:
            tables[tname] = rows
        else:
            del tables[tname]
    m = {"type": node.get("componentName"), "active": active}
    if params:
        m["params"] = params
    if tables:
        m["tables"] = tables
    if queries:
        m["queries"] = queries
    schemas = {}
    for md in kids(node, "metadata"):
        cols = [column_model(c) for c in kids(md, "column")]
        if cols:
            key = md.get("name") if md.get("connector") == "FLOW" else "%s:%s" % (md.get("connector"), md.get("name"))
            schemas[key] = cols
    if schemas:
        m["schemas"] = schemas
    for nd in kids(node, "nodeData"):
        if "MapperData" in (nd.get("{http://www.w3.org/2001/XMLSchema-instance}type") or nd.get("type") or ""):
            m["mapper"] = mapper_model(nd)
            # tMap output schemas repeat the mapper output columns; keep only extra column facts.
            for out in m["mapper"]["outputs"]:
                cols = {c["name"]: c for c in schemas.pop(out["name"], [])}
                for e in out["columns"]:
                    for k in ("length", "precision", "pattern", "key"):
                        if k in cols.get(e["name"], {}):
                            e[k] = cols[e["name"]][k]
            if not schemas:
                m.pop("schemas", None)
    return name, m


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def read_properties(item: Path) -> dict:
    prop = item.with_suffix(".properties")
    if not prop.exists():
        return {}
    root = ET.parse(prop).getroot()
    out = {}
    for el in root.iter():
        if local(el.tag) == "Property":
            for k in ("id", "label", "version", "purpose", "description", "creationDate", "modificationDate"):
                if el.get(k):
                    out[k] = el.get(k)
            break
    return out


def read_context_files(folder: Path) -> dict:
    files = {}
    for f in sorted(folder.glob("*")):
        if f.suffix.lower() not in (".csv", ".txt") or not f.is_file():
            continue
        values = {}
        for line in f.read_text(encoding="utf-8", errors="replace").splitlines():
            m = re.match(r"^\s*([^,;=|\s]+)\s*[,;=|]\s*(.*?)\s*$", line)
            if m:
                values[m.group(1)] = m.group(2)
        files[f.name] = values
    return files


class UnionFind:
    def __init__(self, items):
        self.p = {i: i for i in items}

    def find(self, x):
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def union(self, a, b):
        self.p[self.find(a)] = self.find(b)


def job_model(item: Path) -> dict:
    root = ET.parse(item).getroot()
    folder = item.parent.parent
    job = {
        "job": item.stem.rsplit("_", 1)[0],
        "file": str(item.relative_to(CLEAN)).replace("\\", "/"),
        "folder": str(folder.relative_to(CLEAN)).replace("\\", "/"),
        "properties": read_properties(item),
        "default_context": root.get("defaultContext"),
    }

    job_params = {}
    for params in kids(root, "parameters"):
        for p in kids(params, "elementParameter"):
            v = p.get("value") or ""
            if JOB_LEVEL_KEEP.match(p.get("name") or "") and v not in EMPTY and "@@REDACTED@@" not in v:
                job_params[p.get("name")] = v
    job["job_params"] = job_params

    contexts, ctx_types = {}, {}
    for c in kids(root, "context"):
        vals = {}
        for p in kids(c, "contextParameter"):
            ctx_types[p.get("name")] = (p.get("type") or "").replace("id_", "")
            vals[p.get("name")] = p.get("value") or ""
        contexts[c.get("name")] = vals
    job["context_types"] = ctx_types
    job["contexts"] = contexts
    job["context_files"] = read_context_files(folder)

    nodes = {}
    for n in kids(root, "node"):
        name, m = node_model(n)
        nodes[name] = m
    job["nodes"] = nodes

    links = []
    for c in kids(root, "connection"):
        d = {"type": c.get("connectorName"), "name": c.get("label") or c.get("metaname"),
             "from": c.get("source"), "to": c.get("target")}
        for p in kids(c, "elementParameter"):
            if p.get("name") == "CONDITION":
                d["condition"] = (p.get("value") or "").strip()
            elif p.get("name") == "ACTIVATE" and p.get("value") == "false":
                d["active"] = False
            elif p.get("name") == "UNIQUE_NAME":
                d["id"] = p.get("value")
        if c.get("outputId"):
            d["order"] = int(c.get("outputId"))
        target = nodes.get(d["to"], {})
        if d["type"] not in TRIGGERS and "mapper" in target:
            names = [t["name"] for t in target["mapper"]["inputs"]]
            if d["name"] in names and names.index(d["name"]) > 0:
                d["lookup"] = True
        links.append(d)
    job["links"] = links

    # Subjobs: nodes joined by data links. Talend's <subjob> UNIQUE_NAME names the start node.
    uf = UnionFind(nodes)
    for l in links:
        if l["type"] not in TRIGGERS and l["from"] in nodes and l["to"] in nodes:
            uf.union(l["from"], l["to"])
    groups = collections.defaultdict(list)
    for n in nodes:
        groups[uf.find(n)].append(n)
    starts = {}                                     # subjob start -> position in the .item (Talend's run order)
    for sj in kids(root, "subjob"):
        for p in kids(sj, "elementParameter"):
            if p.get("name") == "UNIQUE_NAME":
                starts.setdefault(p.get("value"), len(starts))
    incoming_data = {l["to"] for l in links if l["type"] not in TRIGGERS}
    subjobs = []
    for members in groups.values():
        start = next((n for n in members if n in starts), None) or next(
            (n for n in members if n not in incoming_data), members[0])
        subjobs.append({"start": start, "nodes": sorted(members)})
    node_subjob = {n: sj["start"] for sj in subjobs for n in sj["nodes"]}
    triggers = [{"type": l["type"], "from": l["from"], "to": l["to"],
                 "from_subjob": node_subjob.get(l["from"]), "to_subjob": node_subjob.get(l["to"]),
                 **({"condition": l["condition"]} if "condition" in l else {}),
                 **({"order": l["order"]} if "order" in l else {}),
                 **({"active": False} if l.get("active") is False else {})}
                for l in links if l["type"] in TRIGGERS]
    # Talend starts every subjob no active component triggers (a trigger from a deactivated component is
    # dropped, so its target runs from the job's main method), in the .item's subjob order
    has_incoming_trigger = {t["to_subjob"] for t in triggers
                            if t.get("active") is not False and nodes[t["from"]].get("active", True)}
    special = {"tPrejob", "tPostjob", "tLogCatcher", "tStatCatcher", "tFlowMeterCatcher"}
    for sj in subjobs:
        types = {nodes[n]["type"] for n in sj["nodes"]}
        sj["entry"] = (sj["start"] not in has_incoming_trigger) and not (types & special) \
            and nodes[sj["start"]].get("active", True)
        sj["kind"] = next((t for t in ("tPrejob", "tPostjob", "tLogCatcher") if t in types), "main")
    subjobs.sort(key=lambda sj: starts.get(sj["start"], len(starts)))
    job["subjobs"] = subjobs
    job["triggers"] = triggers

    types = collections.Counter(m["type"] for m in nodes.values() if m["active"])
    job["summary"] = {
        "nodes": len(nodes),
        "active_nodes": sum(m["active"] for m in nodes.values()),
        "component_types": dict(types.most_common()),
        "subjobs": len(subjobs),
        # Resolved to real job names in main() by internal id (labels can be stale, e.g. *_old).
        "children": [{"node": n, "label": m.get("params", {}).get("PROCESS", ""),
                      "id": m.get("params", {}).get("PROCESS:PROCESS_TYPE_PROCESS", "").split(":")[-1]}
                     for n, m in sorted(nodes.items()) if m["type"] == "tRunJob" and m["active"]],
        "non_delta_components": sorted(t for t in types if EXTERNAL.match(t)),
        "queries": sum(len(m.get("queries", {})) for m in nodes.values()),
    }
    return job


def main(argv):
    if argv:
        for a in argv:
            print(json.dumps(job_model(Path(a).resolve()), indent=1, ensure_ascii=False))
        return 0
    index, sizes, errors, models = [], [], [], []
    for item in sorted(CLEAN.rglob("process/*.item")):
        try:
            models.append((item, job_model(item)))
        except Exception as exc:  # report and continue; a broken job must not stop the run
            errors.append({"file": str(item.relative_to(CLEAN)), "error": repr(exc)})
    by_id = {}
    for item, model in models:
        by_id.setdefault(model["properties"].get("id"), []).append(model)
    for item, model in models:
        for child in model["summary"]["children"]:
            # The same id can exist in several folders (duplicated exports): prefer the parent's folder.
            cands = by_id.get(child["id"], [])
            hit = next((c for c in cands if c["folder"] == model["folder"]), cands[0] if cands else None)
            child["job"] = hit["job"] if hit else None
            child["file"] = hit["file"] if hit else None
            if hit is None:
                errors.append({"file": model["file"], "error": "tRunJob %s: child id %s not found" % (child["node"], child["id"])})
    for item, model in models:
        dest = OUT / model["folder"] / (item.stem + ".json")
        dest.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(model, indent=1, ensure_ascii=False)
        dest.write_text(text, encoding="utf-8")
        sizes.append(len(text))
        index.append({"folder": model["folder"], "job": model["job"], "file": model["file"],
                      "id": model["properties"].get("id"), "version": model["properties"].get("version"),
                      "compact_chars": len(text), **model["summary"]})
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "_index.json").write_text(json.dumps({"jobs": index, "errors": errors}, indent=1), encoding="utf-8")
    sizes.sort()
    if sizes:
        print(json.dumps({"jobs": len(index), "errors": len(errors), "total_chars": sum(sizes),
                          "median_chars": sizes[len(sizes) // 2], "p90_chars": sizes[int(len(sizes) * 0.9)],
                          "max_chars": sizes[-1]}, indent=1))
    for e in errors[:20]:
        print("ERROR", e)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
