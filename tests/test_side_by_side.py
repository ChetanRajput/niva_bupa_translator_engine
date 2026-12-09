"""Side by side: the real Talend job (built headlessly) vs our generated notebook, on the same input rows.

Talend runs against the local Postgres (127.0.0.1:54329) under the network guard, with mail going to the dummy
SMTP server; our notebook runs on local Spark + Delta. Same source rows, same two runs (full, then incremental);
the target, control and status tables must match. Prepare once with:
  python tools/talend_headless/talend_build.py --import ../talend_repo_clean/claims_deduction_reason_master_maximus \
      --jobs claims_deduction_reason_master_maximus
Run:  conda run -p .conda python -m pytest tests/test_side_by_side.py -q
"""
import datetime
import sys
from pathlib import Path

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "tools" / "talend_headless"))
import local_talend as lt  # noqa: E402
from smtp_sink import SmtpSink  # noqa: E402
from talend_build import OUT, SMTP_SINK_PORT  # noqa: E402

JOB = "claims_deduction_reason_master_maximus"
pytestmark = pytest.mark.skipif(not list(OUT.glob(JOB + "_*.zip")), reason="Talend build missing (talend_build.py)")

TS1 = datetime.datetime(2026, 12, 1, 10, 0, 0)
TS2 = datetime.datetime(2026, 12, 5, 9, 0, 0)
RUN1 = [("R%02d" % i, "Y", "A", "A", "N", "T1", "prov %d" % i, "mbr %d" % i, TS1, TS1, TS1) for i in range(1, 6)]
RUN2_NEW = [("R06", "Y", "A", "A", "N", "T1", "prov 6", "mbr 6", TS2, TS2, TS2)]


def _norm(v):
    """Compare values as text; timestamps written 'now' by the job become <now>."""
    if v is None or v == "":
        return None
    if isinstance(v, datetime.datetime):
        d = v
    else:
        s = str(v)
        try:
            d = datetime.datetime.fromisoformat(s.replace("T", " ")[:26])
        except ValueError:
            try:
                return str(float(s)) if s.replace(".", "", 1).lstrip("-").isdigit() else s
            except ValueError:
                return s
    if abs((d - datetime.datetime.now()).total_seconds()) < 6 * 3600:
        return "<now>"
    return d.strftime("%Y-%m-%d %H:%M:%S")


# Run ids differ by design (Talend: 6-char random, ours: Databricks run id); compare only how they relate.
RUN_IDS = ("pid", "root_pid", "father_pid")


def _id_shape(rows):
    return sorted((r.get("pid") == r.get("root_pid"), r.get("pid") == r.get("father_pid"))
                  for r in rows if "pid" in r)


def _rows(rows, cols):
    return sorted(tuple(_norm(r[c]) for c in cols) for r in rows)


@pytest.fixture
def talend(prepared):
    """Same tables as the Delta side, in local Postgres: outputs from the Talend output schemas, source from the
    reading node's schema (quoted upper-case, as the job's SQL expects)."""
    from translator.model import connection_schema, context_values
    job, ctx, delta_tables = prepared
    lt.ensure_pg()
    pg_tables = {}
    for name, node in job["nodes"].items():
        if node["type"] != "tPostgresqlOutput" or not node["active"]:
            continue
        schema = ctx[connection_schema(job, node).replace("context.", "")]
        table = ctx[node["params"]["TABLE"].replace("context.", "")]
        cols = pg_tables.setdefault((schema, table), {})
        for c in node["schemas"][name]:
            cols.setdefault(c["name"].lower(), c["type"])
    pg_tables[(ctx["targetdbmainschema"], ctx["target_table_name"])]["source_application"] = "String"
    for (schema, table), cols in pg_tables.items():
        lt.create_table(schema, table, list(cols.items()))
    src = [(c["name"], c["type"]) for c in job["nodes"]["tDBInput_3"]["schemas"]["tDBInput_3"]]
    lt.create_table(ctx["sourcedbmainschema"], "CL_REJ_CODE", src, quote_case=True)
    lt.insert_rows(ctx["sourcedbmainschema"], "CL_REJ_CODE", [c for c, _ in src], RUN1, quote_case=True)

    keys = list(job["context_types"])
    local = lt.local_context(keys, context_values(job))
    ctx_file = lt.RUN_ROOT / JOB / "context_local.csv"
    local["config_file_path"] = str(ctx_file).replace("\\", "/")
    lt.write_context_file(local, ctx_file)
    return job, ctx, local, src


def run_talend(local):
    with SmtpSink(SMTP_SINK_PORT, lt.RUN_ROOT / JOB / "mail") as sink:
        rc, out, blocked = lt.run_job(JOB, {"config_file_path": local["config_file_path"]})
    (lt.RUN_ROOT / JOB / "last_output.txt").write_text(out, encoding="utf-8")
    assert not blocked, "job tried to reach a non-local address: %s" % blocked
    return rc, out, sink.messages


def test_reference_job_matches_talend(spark, cf, local_uc, prepared, talend, monkeypatch):
    from test_reference_job import run_notebook
    job, ctx, local, src = talend
    target = (ctx["targetdbmainschema"], ctx["target_table_name"])
    control = (ctx["targetdblogschema"], ctx["control_table"])
    status = (ctx["targetdblogschema"], ctx["ods_data_load_status_table"])
    delta = {target: "nivabupa_mdm_master_curated.claims_deduction_reason_master",
             control: "nivabupa_audit_curated.%s" % ctx["control_table"],
             status: "nivabupa_audit_curated.%s" % ctx["ods_data_load_status_table"]}

    def compare(stage):
        for key, dt in delta.items():
            pg = lt.read_table(*key)
            dl = [r.asDict() for r in spark.table(dt).collect()]
            cols = sorted((set(pg[0] if pg else {}) & set(dl[0] if dl else {})) - set(RUN_IDS))
            assert _id_shape(pg) == _id_shape(dl), "%s %s: run-id pattern differs" % (stage, key[1])
            assert len(pg) == len(dl), "%s %s: Talend %d rows, ours %d" % (stage, key[1], len(pg), len(dl))
            assert _rows(pg, cols) == _rows(dl, cols), "%s %s differs" % (stage, key[1])

    # run 1: full load
    rc, out, mails = run_talend(local)
    assert rc == 0, out[-3000:]
    assert not mails, "Talend sent a failure mail on the success path"
    run_notebook(cf, monkeypatch)
    compare("full load")

    # run 2: one changed and one new source row after the watermark -> incremental
    for sql in ("""update "MAXIMUS"."CL_REJ_CODE" set "PROV_REJ_DESC" = 'changed', "REPLICATIONDATETIME" = '%s'
                   where "REJ_CODE" = 'R02'""" % TS2,):
        lt.psql(sql.replace('"MAXIMUS"', lt.qi(ctx["sourcedbmainschema"])))
    lt.insert_rows(ctx["sourcedbmainschema"], "CL_REJ_CODE", [c for c, _ in src], RUN2_NEW, quote_case=True)
    lt.psql("update %s.%s set source_application = 'maximus'" % (lt.qi(target[0]), lt.qi(target[1])))
    spark.sql("UPDATE nivabupa_maximus_raw.CL_REJ_CODE SET PROV_REJ_DESC = 'changed', REPLICATIONDATETIME = '%s' "
              "WHERE REJ_CODE = 'R02'" % TS2)
    spark.createDataFrame(RUN2_NEW, spark.table("nivabupa_maximus_raw.CL_REJ_CODE").schema) \
        .write.format("delta").mode("append").saveAsTable("nivabupa_maximus_raw.CL_REJ_CODE")
    spark.sql("UPDATE %s SET source_application = 'maximus'" % delta[target])
    rc, out, mails = run_talend(local)
    assert rc == 0, out[-3000:]
    cf.globalMap.clear()
    run_notebook(cf, monkeypatch)
    compare("incremental")


@pytest.fixture
def prepared(spark, cf, local_uc):
    from test_reference_job import prepare
    return prepare(spark)


def test_failure_path_matches_talend(spark, cf, local_uc, prepared, talend, monkeypatch):
    """Source table missing -> both log an error row and a failed control row, and both send one failure mail.
    Talend's mail must land in the dummy SMTP server, addressed only to the dummy recipient."""
    from test_reference_job import run_notebook
    job, ctx, local, src = talend
    lt.psql("drop table %s.%s" % (lt.qi(ctx["sourcedbmainschema"]), lt.qi("CL_REJ_CODE")))
    spark.sql("DROP TABLE nivabupa_maximus_raw.CL_REJ_CODE")
    rc, out, mails = run_talend(local)
    with pytest.raises(Exception):
        run_notebook(cf, monkeypatch)

    pg_err = lt.read_table(ctx["targetdblogschema"], ctx["error_logs_table"])
    dl_err = spark.table("nivabupa_audit_curated.%s" % ctx["error_logs_table"]).collect()
    assert len(pg_err) == len(dl_err) == 1
    assert pg_err[0]["job"] == dl_err[0]["job"] == JOB
    pg_ctl = [r["status"] for r in lt.read_table(ctx["targetdblogschema"], ctx["control_table"])]
    dl_ctl = [r["status"] for r in spark.table("nivabupa_audit_curated.%s" % ctx["control_table"]).collect()]
    assert pg_ctl == dl_ctl == ["failed"]

    assert len(mails) == len(local_uc) == 1, (len(mails), len(local_uc))
    mail_from, rcpts, data = mails[0]
    assert rcpts == ["<%s>" % lt.DUMMY_EMAIL] and lt.DUMMY_EMAIL in mail_from
    assert b"Talend Job Failed" in data and "Talend Job Failed" in local_uc[0]["subject"]
