"""Find components with a literal IP host and work out whether that host is really used.

Usage:
    python -I tools/inventory/hardcoded_hosts.py   (from the repo root)

A component that has USE_EXISTING_CONNECTION=true ignores its own HOST field
(Talend uses the referenced tXxxConnection instead), so its literal host is
dead config. Writes metadata/hardcoded_hosts.json and prints a summary.
"""
import collections
import json
import re
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PATHS = json.loads((ROOT / "config" / "paths.json").read_text())
CLEAN = (ROOT / PATHS["clean_repo"]).resolve()
IP = re.compile(r"\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})\b")
WATCH = {"172.23.121.100", "172.23.121.101", "172.23.119.37"}


def params(node):
    return {p.get("name"): (p.get("value") or "") for p in node.iter() if p.tag.endswith("elementParameter")}


def role(component):
    for key in ("Connection", "Input", "OutputBulkExec", "Output", "Row", "Close", "Commit"):
        if component.endswith(key):
            return key
    return "Other"


def main():
    rows = []
    for item in CLEAN.rglob("process/*.item"):
        root = ET.parse(item).getroot()
        nodes = [n for n in root.iter() if n.tag.endswith("node")]
        by_name = {}
        for n in nodes:
            p = params(n)
            by_name[p.get("UNIQUE_NAME")] = (n.get("componentName"), p)
        for name, (comp, p) in by_name.items():
            host_value = p.get("HOST", "") + " " + p.get("URL", "") + " " + p.get("JDBC_URL", "")
            ips = set(IP.findall(host_value))
            if not ips:
                continue
            use_existing = p.get("USE_EXISTING_CONNECTION") == "true"
            conn = p.get("CONNECTION", "")
            effective = None
            if use_existing and conn in by_name:
                cp = by_name[conn][1]
                effective = cp.get("HOST", "") or cp.get("URL", "")
            rows.append({
                "folder": str(item.parent.parent.relative_to(CLEAN)).replace("\\", "/"),
                "job": item.stem,
                "node": name,
                "component": comp,
                "role": role(comp),
                "ips": sorted(ips),
                "active": p.get("ACTIVATE", "true") != "false",
                "use_existing_connection": use_existing,
                "effective_host": effective.replace("&quot;", "") if effective is not None else None,
                "property_type": p.get("PROPERTY:PROPERTY_TYPE", ""),
                "dbname": p.get("DBNAME", "").replace("&quot;", ""),
                "table": p.get("TABLE", "").replace("&quot;", ""),
            })

    watch = [r for r in rows if set(r["ips"]) & WATCH]
    live = [r for r in watch if r["active"] and not r["use_existing_connection"]]
    summary = {
        "nodes_with_literal_ip": len(rows),
        "nodes_on_uat_preprod_ips": len(watch),
        "folders_on_uat_preprod_ips": len({r["folder"] for r in watch}),
        "inactive": sum(not r["active"] for r in watch),
        "ignored_because_use_existing_connection": sum(r["active"] and r["use_existing_connection"] for r in watch),
        "really_used_nodes": len(live),
        "really_used_folders": len({r["folder"] for r in live}),
        "really_used_by_ip_role": collections.Counter("%s %s" % (r["ips"][0], r["role"]) for r in live).most_common(),
        "really_used_by_db": collections.Counter("%s/%s" % (r["ips"][0], r["dbname"]) for r in live).most_common(15),
        "really_used_by_component": collections.Counter(r["component"] for r in live).most_common(),
    }
    out = ROOT / "metadata" / "hardcoded_hosts.json"
    out.write_text(json.dumps({"summary": summary, "really_used": live, "all": rows}, indent=1))
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
