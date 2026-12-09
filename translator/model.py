"""Helpers over the compact job models in build/compact/ (written by translator.extract)."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPACT = ROOT / "build" / "compact"


def load_jobs():
    """Yield every compact job model."""
    for f in sorted(COMPACT.rglob("*.json")):
        if f.name == "_index.json":
            continue
        with open(f, encoding="utf-8") as fh:
            yield json.load(fh)


def load_job(file_or_name: str) -> dict:
    """By compact path, Talend .item path (relative to the clean repo) or bare job name."""
    p = Path(file_or_name)
    if p.suffix == ".json" and p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    with open(COMPACT / "_index.json", encoding="utf-8") as fh:
        index = json.load(fh)["jobs"]
    for j in index:
        if file_or_name in (j["file"], j["job"]):
            stem = Path(j["file"]).stem
            return json.loads((COMPACT / j["folder"] / (stem + ".json")).read_text(encoding="utf-8"))
    raise KeyError(file_or_name)


def node_output_schema(node: dict, name: str, link_name: str | None = None) -> list[dict] | None:
    """Columns a node emits on a link: its own FLOW schema, or the tMap output table."""
    schemas = node.get("schemas", {})
    if link_name and "mapper" in node:
        for o in node["mapper"]["outputs"]:
            if o["name"] == link_name:
                return [{"name": c["name"], "type": c["type"], **({"pattern": c["pattern"]} if "pattern" in c else {})}
                        for c in o["columns"]]
    return schemas.get(name) or (schemas.get(link_name) if link_name else None)


def flow_schemas(job: dict) -> dict:
    """Data link name -> {column: type} for every data link."""
    flows = {}
    for link in job["links"]:
        src = job["nodes"].get(link["from"], {})
        cols = node_output_schema(src, link["from"], link["name"])
        if cols:
            flows[link["name"]] = {c["name"]: c["type"] for c in cols}
    return flows


def context_values(job: dict) -> dict:
    """Translation-time context values: job defaults, overridden by the folder context file.

    Talend loads the folder file at runtime (implicit tContextLoad), so its values
    win. With several files, one whose name contains "prod" is preferred.
    """
    fallbacks = json.loads((ROOT / "config" / "context_fallbacks.json").read_text(encoding="utf-8"))["values"]
    values = {k: f["value"] for k, f in fallbacks.items() if k in job.get("context_types", {})}
    values.update({k: v for k, v in job["contexts"].get(job.get("default_context") or "Default", {}).items()
                   if v not in ("", '""')})
    files = job.get("context_files", {})
    if files:
        name = next((f for f in sorted(files) if "prod" in f.lower()), sorted(files)[0])
        values.update({k: v for k, v in files[name].items() if v != ""})
    return values


def connection_schema(job: dict, node: dict) -> str | None:
    """Java expression for the default schema of a DB component (own SCHEMA_DB or its connection's)."""
    params = node.get("params", {})
    if params.get("USE_EXISTING_CONNECTION") == "true":
        conn = job["nodes"].get(params.get("CONNECTION", ""), {})
        return conn.get("params", {}).get("SCHEMA_DB")
    return params.get("SCHEMA_DB")
