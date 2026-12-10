"""End to end: run the generated reference notebook against small local Delta tables.

Job: claims_deduction_reason_master_maximus (the reference job of analysis §2).
Run 1 has no watermark -> full load (INSERT). Run 2 finds the watermark -> incremental (MERGE).
"""
import datetime
import json
import os
import re
from pathlib import Path

import pytest

from conftest import PATHS, ROOT

JOB = "claims_deduction_reason_master_maximus"
NOTEBOOK = (ROOT / PATHS["output_root"]).resolve() / JOB / (JOB + ".py")

SPARK_TYPES = {"String": "string", "Integer": "int", "Long": "bigint", "Date": "timestamp", "BigDecimal": "decimal(38,10)",
               "Double": "double", "Boolean": "boolean", "Short": "smallint", "Float": "float"}


def local_name(uc_fstring: str, ctx: dict) -> str:
    """'f"nivabupa_{env}_x_catalog.schema.{context.t}"' -> 'schema.<value>'."""
    s = re.sub(r"^f?\"|\"$", "", uc_fstring)
    s = re.sub(r"\{context\.(\w+)\}", lambda m: ctx[m.group(1)], s)
    return ".".join(s.split(".")[-2:])


def create_tables(spark, job):
    """Pre-create every output table with the union of the columns written to it (as in Postgres)."""
    from translator.java_expr import Env
    from translator.model import connection_schema, context_values
    from translator.sql import table_ref

    ctx = context_values(job)
    tables = {}
    for name, node in job["nodes"].items():
        if node["type"] != "tPostgresqlOutput" or not node["active"]:
            continue
        p = node["params"]
        t = local_name(table_ref(connection_schema(job, node), p["TABLE"], Env(context_types=job["context_types"]), ctx).code, ctx)
        cols = tables.setdefault(t, {})
        for c in node["schemas"][name]:
            cols.setdefault(c["name"].lower(), SPARK_TYPES.get(c["type"], "string"))
    return ctx, tables


@pytest.fixture
def prepared(spark, cf, local_uc):
    return prepare(spark)


def prepare(spark):
    """Delta tables for the job (outputs + source CL_REJ_CODE with 5 rows). Also used by test_side_by_side."""
    from translator.model import load_job

    job = load_job(JOB)
    ctx, tables = create_tables(spark, job)
    # The target is shared with the Phoenix job in Postgres and has source_application (read by tDBInput_4).
    tables["nivabupa_mdm_master_curated.claims_deduction_reason_master"]["source_application"] = "string"
    for t, cols in tables.items():
        spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % t.split(".")[0])
        spark.sql("DROP TABLE IF EXISTS %s" % t)
        spark.sql("CREATE TABLE %s (%s) USING delta" % (t, ", ".join("`%s` %s" % kv for kv in cols.items())))
    spark.sql("CREATE SCHEMA IF NOT EXISTS nivabupa_maximus_raw")
    spark.sql("DROP TABLE IF EXISTS nivabupa_maximus_raw.CL_REJ_CODE")
    src = job["nodes"]["tDBInput_3"]["schemas"]["tDBInput_3"]
    spark.sql("CREATE TABLE nivabupa_maximus_raw.CL_REJ_CODE (%s) USING delta" %
              ", ".join("`%s` %s" % (c["name"], SPARK_TYPES[c["type"]]) for c in src))
    ts = datetime.datetime(2026, 12, 1, 10, 0, 0)
    rows = [("R%02d" % i, "Y", "A", "A", "N", "T1", "prov %d" % i, "mbr %d" % i, ts, ts, ts) for i in range(1, 6)]
    spark.createDataFrame(rows, ", ".join("`%s` %s" % (c["name"], SPARK_TYPES[c["type"]]) for c in src)) \
        .write.format("delta").mode("append").saveAsTable("nivabupa_maximus_raw.CL_REJ_CODE")
    return job, ctx, tables


def run_notebook(cf, monkeypatch):
    monkeypatch.chdir(NOTEBOOK.parent)
    code = compile(NOTEBOOK.read_text(encoding="utf-8"), str(NOTEBOOK), "exec")
    g = {"__name__": "__main__", "dbutils": None}
    exec(code, g)
    return g


def test_full_then_incremental(spark, cf, prepared, monkeypatch):
    job, ctx, tables = prepared
    target = "nivabupa_mdm_master_curated.claims_deduction_reason_master"
    control = "nivabupa_audit_curated.%s" % ctx["control_table"]
    status = "nivabupa_audit_curated.%s" % ctx["ods_data_load_status_table"]

    g = run_notebook(cf, monkeypatch)
    assert g["context"].incrementalload is False                      # no watermark -> full load
    out = {r["rejection_code"]: r for r in spark.table(target).collect()}
    assert sorted(out) == ["R01", "R02", "R03", "R04", "R05"]
    assert out["R03"]["prov_rejection_description"] == "prov 3"
    ctl = spark.table(control).collect()
    assert [(r["job_name"], r["status"]) for r in ctl] == [(JOB, "success")]
    st = spark.table(status).collect()
    assert len(st) == 1 and st[0]["status"] == "success" and st[0]["record_count"] == 5

    # Run 2: new + changed source rows after the watermark -> incremental MERGE on the key column
    later = datetime.datetime(2026, 12, 5, 9, 0, 0)
    spark.sql("UPDATE nivabupa_maximus_raw.CL_REJ_CODE SET PROV_REJ_DESC = 'changed', REPLICATIONDATETIME = '%s' "
              "WHERE REJ_CODE = 'R02'" % later)
    spark.sql("INSERT INTO nivabupa_maximus_raw.CL_REJ_CODE VALUES ('R06','Y','A','A','N','T1','prov 6','mbr 6',"
              "'%s','%s','%s')" % (later, later, later))
    spark.sql("UPDATE %s SET source_application = 'maximus'" % target)
    cf.globalMap.clear()
    g = run_notebook(cf, monkeypatch)
    assert g["context"].incrementalload is True
    out = {r["rejection_code"]: r for r in spark.table(target).collect()}
    assert sorted(out) == ["R01", "R02", "R03", "R04", "R05", "R06"]
    assert out["R02"]["prov_rejection_description"] == "changed"
    assert len(spark.table(control).collect()) == 2


def test_failure_path_logs_and_mails(spark, cf, prepared, local_uc, monkeypatch):
    """Source table missing -> exception -> tLogCatcher: error_logs row, failed control row, status update, mail."""
    job, ctx, tables = prepared
    spark.sql("DROP TABLE nivabupa_maximus_raw.CL_REJ_CODE")
    with pytest.raises(Exception):
        run_notebook(cf, monkeypatch)
    errors = spark.table("nivabupa_audit_curated.%s" % ctx["error_logs_table"]).collect()
    assert len(errors) == 1 and errors[0]["job"] == JOB and "CL_REJ_CODE" in errors[0]["message"]
    ctl = spark.table("nivabupa_audit_curated.%s" % ctx["control_table"]).collect()
    assert [r["status"] for r in ctl] == ["failed"]
    assert len(local_uc) == 1 and "Talend Job Failed" in local_uc[0]["subject"]
