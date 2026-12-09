"""Catalogue every Talend component type and connection type across all clean jobs.

Usage (from repo root):
    python -I tools/inventory/component_catalog.py

Reads `config/paths.json` to locate `../talend_repo_clean` and `gemini`, parses every
`**/process/*.item` file with `xml.etree.ElementTree`, and writes:
  - gemini/out/TASK-001/component_catalog.json
  - gemini/out/TASK-001/component_catalog.md
"""
from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

TASK_ID = "TASK-001"
SKIP_PARAM_SUBSTRINGS = ("SCREEN_", "LABEL", "HINT", "CONNECTION_FORMAT", "INFORMATION")
REDACTED_MARKER = "@@REDACTED@@"
EMPTY_VALUES = {"", '""', "false"}

# 1-line component descriptions and suggested Databricks/PySpark mappings
# aligned with .claude/skills/talend-to-databricks/SKILL.md (Decisions).
COMPONENT_SUGGESTIONS: dict[str, tuple[str, str]] = {
    "tJava": (
        "Executes arbitrary Java snippet at subjob/component control points (banners, init, flags).",
        "Translate init/flag logic to native Python; drop empty/banner placeholders.",
    ),
    "tPostgresqlOutput": (
        "Writes a flow to a PostgreSQL table (INSERT, UPDATE, INSERT_OR_UPDATE, UPDATE_OR_INSERT, DELETE).",
        "common_functions.write_delta (append for INSERT; Delta MERGE for UPDATE/UPSERT/DELETE).",
    ),
    "tPostgresqlInput": (
        "Executes a PostgreSQL SELECT query or table read and emits rows as a flow.",
        "common_functions.read_sql (Spark SQL over Unity Catalog Delta tables, PG->Spark SQL dialect).",
    ),
    "tMap": (
        "Joins main and lookup flows, filters/routes outputs (incl. rejects), and transforms columns.",
        "PySpark DataFrame joins (left/inner + dedupe for UNIQUE_MATCH) and withColumn/select/filter expressions.",
    ),
    "tSendMail": (
        "Sends email alerts on job completion or failure using SMTP parameters and globalMap messages.",
        "Lakeflow Jobs notifications or email helper (open decision: SMTP secret vs job notifications).",
    ),
    "tPostgresqlConnection": (
        "Opens a reusable PostgreSQL DB connection (often in tPrejob).",
        "No-op in Spark/Delta (Unity Catalog session replaces explicit DB connections).",
    ),
    "tPostgresqlClose": (
        "Closes an open PostgreSQL DB connection (often in tPostjob).",
        "No-op in Spark/Delta (no explicit DB connection to close).",
    ),
    "tJavaRow": (
        "Transforms each row or copies scalar query outputs into context/globalMap variables.",
        "PySpark DataFrame column ops (F.date_format, F.lower, etc.) or scalar .collect()[0] assignment.",
    ),
    "tFixedFlowInput": (
        "Generates a fixed 1-row (or small table) flow from context/globalMap expressions (audit/status rows).",
        "spark.createDataFrame([...]) building a single-row DataFrame for control/status/error Delta writes.",
    ),
    "tSetGlobalVar": (
        "Stores key-value expressions into Talend's globalMap dictionary.",
        "Assign entries in the job's Python `globalMap` dict.",
    ),
    "tDie": (
        "Terminates the job immediately with a message and exit code on connection/validation error.",
        "Raise a Python RuntimeError(message) so Lakeflow task fails and tLogCatcher except-block runs.",
    ),
    "tPrejob": (
        "Trigger entry point executed before the main job body (connections, setup).",
        "Top-of-job setup section (load_context, init globalMap/status) per SKILL.md.",
    ),
    "tPostjob": (
        "Trigger entry point executed after the main job body (cleanup, close connections).",
        "Bottom-of-job finally/cleanup section (close/finalize) per SKILL.md.",
    ),
    "tLogCatcher": (
        "Captures runtime/user exceptions and emits an error metadata flow for logging and alerts.",
        "try/except around the job body writing error_logs/control failed row and re-raising.",
    ),
    "tUniqRow": (
        "Deduplicates incoming rows on key columns, splitting UNIQUE and DUPLICATE flows.",
        "DataFrame.dropDuplicates(keys) (or Window row_number == 1; capture >1 rows if DUPLICATE used).",
    ),
    "tWriteJSONField": (
        "Serializes incoming columns into a JSON string field (commonly for rejected_records).",
        "PySpark F.to_json(F.struct(*cols)) into target JSON string column.",
    ),
    "tPostgresqlRow": (
        "Executes an in-DB SQL/PLpgSQL statement (INSERT...SELECT *_hist, TRUNCATE, MV refresh, DQ).",
        "common_functions.run_sql (Spark SQL Delta MERGE/INSERT/TRUNCATE; rewrite PL/pgSQL blocks to Python/SQL).",
    ),
    "JDBCInput": (
        "Reads rows from a generic JDBC source using driver, URL, and SQL query.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tRunJob": (
        "Invokes a child Talend job, optionally transmitting context and passing parameters.",
        "Separate notebook_task/spark_python_task inside the parent's Lakeflow .job.yml.",
    ),
    "tOracleInput": (
        "Reads rows from an Oracle database via SQL query.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFileInputDelimited": (
        "Reads rows from a delimited text/CSV file.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tLoop": (
        "Loops over a range or while-condition, firing an ITERATE link per iteration.",
        "Lakeflow `for_each_task` (orchestration) or Python `for`/`while` loop (in-notebook).",
    ),
    "tSleep": (
        "Pauses job execution for a configured number of seconds.",
        "Python time.sleep(seconds) (or remove if polling is replaced by Lakeflow task dependencies).",
    ),
    "tMSSqlInput": (
        "Reads rows from a Microsoft SQL Server database via SQL query.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "JDBCConnection": (
        "Opens a reusable generic JDBC connection.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFileOutputDelimited": (
        "Writes an incoming flow to a delimited text/CSV file.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tMSSqlConnection": (
        "Opens a reusable Microsoft SQL Server connection.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tMSSqlClose": (
        "Closes an open Microsoft SQL Server connection.",
        "Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub.",
    ),
    "tLibraryLoad": (
        "Loads an external Java JAR library into the Talend job classpath.",
        "Drop if replaced by Spark/Python stdlib, or declare cluster/task library dependency (or stub).",
    ),
    "tOracleConnection": (
        "Opens a reusable Oracle database connection.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFileInputExcel": (
        "Reads rows from an Excel (.xls/.xlsx) workbook.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tMSSqlOutput": (
        "Writes a flow to a Microsoft SQL Server table.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFilterRow": (
        "Filters rows based on column conditions, emitting matching rows on FILTER.",
        "PySpark DataFrame.filter(condition).",
    ),
    "tLogRow": (
        "Prints flow rows to stdout/console for debugging.",
        "df.show() for debug or drop in production PySpark job.",
    ),
    "tFlowToIterate": (
        "Iterates row-by-row over a flow, storing row fields in globalMap and firing ITERATE.",
        "Lakeflow `for_each_task` (for child jobs) or Python loop over df.collect().",
    ),
    "tOracleClose": (
        "Closes an open Oracle database connection.",
        "Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub.",
    ),
    "tFileExist": (
        "Checks whether a file exists on disk and sets globalMap flag for RunIf branching.",
        "Stub + todo.json (category: 'non_delta_source') for local/SFTP file checks.",
    ),
    "tParallelize": (
        "Triggers multiple downstream subjobs/tRunJobs concurrently and synchronizes completion.",
        "Lakeflow tasks sharing the same `depends_on` list (parallel fan-out).",
    ),
    "tFileDelete": (
        "Deletes a specified file or directory from the filesystem.",
        "Stub + todo.json (category: 'non_delta_source') for local filesystem side-effects.",
    ),
    "tHashOutput": (
        "Caches an incoming flow in memory for later reuse in the same job.",
        "Assign PySpark DataFrame to a named Python variable (optionally .cache()).",
    ),
    "tRowGenerator": (
        "Generates synthetic rows from column expressions/functions.",
        "spark.range(n).select(...) or spark.createDataFrame(...) with generated expressions.",
    ),
    "tHashInput": (
        "Reads a flow previously stored in memory by a paired tHashOutput.",
        "Reference the Python DataFrame variable saved by the paired tHashOutput.",
    ),
    "tPostgresqlOutputBulkExec": (
        "Bulk-loads a flow into PostgreSQL via COPY/bulk file staging.",
        "common_functions.write_delta (Delta append/overwrite replaces PG bulk copy).",
    ),
    "tUnite": (
        "Unions multiple compatible input flows into a single output flow.",
        "DataFrame.unionByName(df_other) across input DataFrames.",
    ),
    "JDBCClose": (
        "Closes an open generic JDBC connection.",
        "Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub.",
    ),
    "tAggregateRow": (
        "Groups rows by key columns and computes aggregate functions (sum, count, min, max).",
        "PySpark df.groupBy(*keys).agg(...).",
    ),
    "tPostgresqlCommit": (
        "Commits an open PostgreSQL transaction.",
        "No-op in Spark/Delta (Delta writes are atomically committed per operation).",
    ),
    "tSystem": (
        "Executes an OS shell command or external script (e.g. Python script).",
        "Stub + todo.json (external OS/script execution needs review / Lakeflow python task).",
    ),
    "tMSSqlRow": (
        "Executes an arbitrary SQL statement on Microsoft SQL Server.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFTPConnection": (
        "Opens an FTP/SFTP connection.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFTPGet": (
        "Downloads files from an FTP/SFTP server.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tREST": (
        "Calls an HTTP/REST endpoint and emits the response payload.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tJavaFlex": (
        "Runs start, per-row main, and end Java code blocks in a subjob.",
        "Translate start/main/end logic to Python/PySpark (or stub if complex stateful Java).",
    ),
    "tSortRow": (
        "Sorts incoming rows by one or more columns and sort directions.",
        "PySpark df.orderBy(...).",
    ),
    "tFileList": (
        "Iterates over files matching a pattern in a directory.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
    "tFileArchive": (
        "Compresses files or directories into a zip/tar/gzip archive.",
        "Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule.",
    ),
}


def local_tag(tag: str) -> str:
    """Strip XML namespace prefix from an ElementTree tag."""
    return tag.rpartition("}")[2]


def should_skip_param(name: str) -> bool:
    """Return True if the parameter name matches any excluded substring."""
    return any(sub in name for sub in SKIP_PARAM_SUBSTRINGS)


def is_empty_or_false(val: str | None) -> bool:
    """Return True if a parameter value is missing, empty, quoted-empty, or 'false'."""
    if val is None:
        return True
    return val.strip() in EMPTY_VALUES


def format_top_connectors(counter: Counter[str], limit: int = 3) -> str:
    """Format top connector counts cleanly for Markdown display."""
    if not counter:
        return "-"
    parts = [f"{k}:{v}" for k, v in counter.most_common(limit)]
    if len(counter) > limit:
        parts.append("...")
    return ", ".join(parts)


def scan_jobs(clean_repo: Path) -> tuple[dict, list[dict]]:
    """Parse all process/*.item files under clean_repo and build catalog structures."""
    item_files = sorted(clean_repo.rglob("process/*.item"))

    nodes_total = 0
    nodes_active = 0

    comp_nodes: Counter[str] = Counter()
    comp_active: Counter[str] = Counter()
    comp_jobs: dict[str, dict[str, int]] = defaultdict(dict)  # comp -> {rel_job: size}
    comp_in: dict[str, Counter[str]] = defaultdict(Counter)
    comp_out: dict[str, Counter[str]] = defaultdict(Counter)

    # comp -> param_name -> {"field": str, "nodes_with_value": int, "values": Counter[str], "is_table": bool}
    comp_params: dict[str, dict[str, dict]] = defaultdict(dict)

    conn_counts: Counter[str] = Counter()
    conn_jobs: dict[str, set[str]] = defaultdict(set)

    for item_path in item_files:
        repo_folder = item_path.parent.parent.relative_to(clean_repo).as_posix()
        job_ref = f"{repo_folder}/{item_path.name}"
        file_size = item_path.stat().st_size

        root = ET.parse(item_path).getroot()
        node_id_to_comp: dict[str, str] = {}
        nodes = [elem for elem in root if local_tag(elem.tag) == "node"]
        connections = [elem for elem in root if local_tag(elem.tag) == "connection"]

        for elem in nodes:
            comp_name = elem.attrib.get("componentName", "")
            if not comp_name:
                continue

            nodes_total += 1
            comp_nodes[comp_name] += 1
            comp_jobs[comp_name][job_ref] = file_size

            unique_name = ""
            active = True
            param_elems = [ch for ch in elem if local_tag(ch.tag) == "elementParameter"]

            for ch in param_elems:
                p_name = ch.attrib.get("name", "")
                p_val = ch.attrib.get("value")
                if p_name == "UNIQUE_NAME" and p_val:
                    unique_name = p_val
                elif p_name == "ACTIVATE" and p_val == "false":
                    active = False

            if active:
                nodes_active += 1
                comp_active[comp_name] += 1
            if unique_name:
                node_id_to_comp[unique_name] = comp_name

            for ch in param_elems:
                p_name = ch.attrib.get("name", "")
                if not p_name or should_skip_param(p_name):
                    continue
                p_field = ch.attrib.get("field", "")
                ev_children = [g for g in ch if local_tag(g.tag) == "elementValue"]

                if ev_children:
                    # Table-type parameter: count nodes with rows, do not dump elementValues.
                    entry = comp_params[comp_name].setdefault(
                        p_name,
                        {
                            "field": p_field or "TABLE",
                            "nodes_with_value": 0,
                            "values": Counter(),
                        },
                    )
                    entry["nodes_with_value"] += 1
                    continue

                p_val = ch.attrib.get("value")
                if is_empty_or_false(p_val):
                    continue

                entry = comp_params[comp_name].setdefault(
                    p_name,
                    {
                        "field": p_field,
                        "nodes_with_value": 0,
                        "values": Counter(),
                    },
                )
                if not entry["field"] and p_field:
                    entry["field"] = p_field
                entry["nodes_with_value"] += 1
                assert p_val is not None
                if REDACTED_MARKER not in p_val:
                    entry["values"][p_val] += 1

        for elem in connections:
            conn_name = elem.attrib.get("connectorName", "")
            if not conn_name:
                continue
            conn_counts[conn_name] += 1
            conn_jobs[conn_name].add(job_ref)

            src = elem.attrib.get("source", "")
            tgt = elem.attrib.get("target", "")
            if src in node_id_to_comp:
                comp_out[node_id_to_comp[src]][conn_name] += 1
            if tgt in node_id_to_comp:
                comp_in[node_id_to_comp[tgt]][conn_name] += 1

    components_json: dict[str, dict] = {}
    md_rows: list[dict] = []

    for comp_name, total_n in sorted(comp_nodes.items(), key=lambda kv: (-kv[1], kv[0])):
        example_jobs = [
            j for j, _sz in sorted(comp_jobs[comp_name].items(), key=lambda kv: (kv[1], kv[0]))[:5]
        ]
        connectors_in = dict(comp_in[comp_name].most_common())
        connectors_out = dict(comp_out[comp_name].most_common())

        params_out: dict[str, dict] = {}
        for p_name, p_data in sorted(
            comp_params[comp_name].items(),
            key=lambda kv: (-kv[1]["nodes_with_value"], kv[0]),
        ):
            vals_counter: Counter[str] = p_data["values"]
            # Pick up to 3 distinct non-redacted values (most frequent first, then lexicographical),
            # each truncated to 120 chars.
            top_examples = [
                v[:120]
                for v, _cnt in sorted(vals_counter.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
            ]
            params_out[p_name] = {
                "field": p_data["field"],
                "nodes_with_value": p_data["nodes_with_value"],
                "distinct_values": len(vals_counter),
                "examples": top_examples,
            }

        components_json[comp_name] = {
            "nodes": total_n,
            "nodes_active": comp_active[comp_name],
            "jobs": len(comp_jobs[comp_name]),
            "example_jobs": example_jobs,
            "connectors_in": connectors_in,
            "connectors_out": connectors_out,
            "parameters": params_out,
        }

        desc, mapping = COMPONENT_SUGGESTIONS.get(
            comp_name,
            ("Talend component (unmapped).", "Review parameters and map or stub per SKILL.md."),
        )
        md_rows.append(
            {
                "component": comp_name,
                "nodes": total_n,
                "active": comp_active[comp_name],
                "jobs": len(comp_jobs[comp_name]),
                "connectors": f"in: {format_top_connectors(comp_in[comp_name])} / out: {format_top_connectors(comp_out[comp_name])}",
                "desc": desc.replace("|", "/"),
                "mapping": mapping.replace("|", "/"),
            }
        )

    connections_json = {
        conn_name: {
            "count": count,
            "jobs": len(conn_jobs[conn_name]),
        }
        for conn_name, count in sorted(conn_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    }

    catalog = {
        "_meta": {
            "generated_by": "gemini",
            "date": date.today().isoformat(),
            "task": TASK_ID,
            "status": "unverified",
            "jobs_scanned": len(item_files),
            "nodes_total": nodes_total,
            "nodes_active": nodes_active,
        },
        "components": components_json,
        "connections": connections_json,
    }
    return catalog, md_rows


def render_markdown(meta: dict, md_rows: list[dict], conn_count: int) -> str:
    """Render the Markdown summary table with required provenance header."""
    lines = [
        "---",
        f"generated_by: {meta['generated_by']}",
        f"date: {meta['date']}",
        f"task: {meta['task']}",
        f"status: {meta['status']}",
        "---",
        "",
        "# Talend Component & Connection Catalog",
        "",
        (
            f"Scanned **{meta['jobs_scanned']}** `.item` jobs: "
            f"**{meta['nodes_total']}** total nodes (**{meta['nodes_active']}** active), "
            f"**{len(md_rows)}** component types, **{conn_count}** connection types."
        ),
        "",
        (
            "| component | nodes | active | jobs | main connectors in/out "
            "| what it does (Gemini suggestion) "
            "| suggested Databricks/PySpark mapping (Gemini suggestion) |"
        ),
        "|---|---:|---:|---:|---|---|---|",
    ]
    for r in md_rows:
        lines.append(
            f"| `{r['component']}` | {r['nodes']} | {r['active']} | {r['jobs']} "
            f"| {r['connectors']} | {r['desc']} | {r['mapping']} |"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    paths_cfg = json.loads((repo_root / "config" / "paths.json").read_text(encoding="utf-8"))
    clean_repo = (repo_root / paths_cfg["clean_repo"]).resolve()
    out_dir = (repo_root / paths_cfg["gemini_channel"] / "out" / TASK_ID).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    catalog, md_rows = scan_jobs(clean_repo)

    json_path = out_dir / "component_catalog.json"
    json_path.write_text(json.dumps(catalog, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    md_path = out_dir / "component_catalog.md"
    md_text = render_markdown(catalog["_meta"], md_rows, len(catalog["connections"]))
    md_path.write_text(md_text, encoding="utf-8")


if __name__ == "__main__":
    main()
