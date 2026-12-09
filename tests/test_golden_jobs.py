"""End-to-end tests for golden jobs 2-5 (golden/README.md). Golden 1 is tests/test_reference_job.py."""
import datetime

import pytest

from golden_harness import GoldenRun, auto_rows, node_columns


# --- Golden 5: tLoop polling + RunIf + System.exit -------------------------------------------

def test_g5_dependency_check_exits_when_ready(spark, cf, monkeypatch):
    # count of finished dependency rows: 0, 0, then 1 -> System.exit(0) on the 3rd poll
    run = GoldenRun(spark, cf, monkeypatch, ["agent_hierarchy_dependancy_status_check"],
                    {("cn1",): lambda q, n: [(0,)] if n < 3 else [(1,)]})
    run.run("agent_hierarchy_dependancy_status_check")          # no exception: exit(0) is success
    assert run.calls[("cn1",)] == 3
    assert "MASTER_AGENT_HEIRARCHY_ODS" in run.queries[0]


def test_g5_dependency_check_dies_when_never_ready(spark, cf, monkeypatch):
    run = GoldenRun(spark, cf, monkeypatch, ["agent_hierarchy_dependancy_status_check"], {("cn1",): [(0,)]})
    with pytest.raises(RuntimeError, match="tDie"):
        run.run("agent_hierarchy_dependancy_status_check")
    assert run.calls[("cn1",)] == 21                             # while i <= 20


# --- Golden 4: tMap with 4 + 1 lookups ---------------------------------------------------------

def test_g4_ohi_login_data_joins(spark, cf, monkeypatch):
    from translator.model import load_job
    job = load_job("ohi_login_data")
    main = auto_rows(node_columns(job, "tDBInput_2"), 3, {
        "AGENT_CODE": lambda i: "AG%d" % i, "AM_RM_CODE": lambda i: "RM%d" % i,
        "APPLICATION_ID": lambda i: "APP%d" % i, "CODE": lambda i: i})
    reads = {
        tuple(c for c, _ in node_columns(job, "tDBInput_1")): [(None,)],
        tuple(c for c, _ in node_columns(job, "tDBInput_2")): main,
        # duplicate lookup keys must not multiply main rows (UNIQUE_MATCH keeps one)
        ("agent_code", "sub_channel_id"): [("AG1", "sc1"), ("AG1", "SC1"), ("AG2", "sc2")],
        ("employee_code", "sub_channel_id"): [("RM1", "sc9")],
        ("sub_channel_id", "channel_name", "sub_channel_name"): [("SC1", "Banca", "Bank A"), ("SC2", "Agency", "Agency B")],
        ("APPLICATION_ID", "PAN_NUMBER", "BANK_ACCOUNT_NUMBER", "MODE_OF_PAYMENT_DESCR"): [("APP1", "PAN1", "ACC1", "NEFT")],
        ("CODE", "PRODUCT_ID", "NOMINEE_NAME", "NOMINEE_RELATIONSHIP"): [(2, "P2", "N2", "Spouse")],
    }
    run = GoldenRun(spark, cf, monkeypatch, ["ohi_login_data"], reads)
    run.create_tables()
    run.run("ohi_login_data")
    target = run.table(run.jobs["ohi_login_data"] and "ohi_login_data") if any(t.endswith(".ohi_login_data") for t in run.tables) \
        else None
    rows = target if target is not None else run.table([t.split(".")[1] for t in run.tables if "audit" not in t][0])
    assert len(rows) == 3                                         # left joins: every main row, no duplicates
    flat = [str(v) for r in rows for v in r]
    assert "PAN1" in flat and "Spouse" in flat                    # lookup values arrived
    assert any(v in flat for v in ("Banca", "Agency"))            # second tMap lookup on sub_channel_id
    status = run.table("ods_data_load_status_prod")
    assert [r["status"] for r in status] == ["success"]


# --- Golden 3: iterate + hash + JSON rejects -----------------------------------------------------

def test_g3_member_benefit_premium(spark, cf, monkeypatch):
    from translator.model import load_job
    job = load_job("member_benefit_premium")
    params = [("L1", "BH_01", "Benefit one", 1), ("L2", "BH_02", "Benefit two", 2)]
    summary_cols = node_columns(job, "tDBInput_11")

    def summary(q, n):
        # one good row per parameter, plus one row without POLICY_NUMBER (mandatory -> rejected)
        rows = auto_rows(summary_cols, 1, {"DOC_NO": "D%d" % n, "NAME": "Benefit %d" % n, "AMT": 100 * n}, start=n)
        rows += auto_rows(summary_cols, 1, {"DOC_NO": "BAD%d" % n, "POLICY_NUMBER": None, "AMT": 5}, start=n + 10) \
            if n == 1 else []
        return rows

    reads = {("lookup", "parameter", "name", "rwn"): params,
             tuple(c for c, _ in summary_cols): summary,
             ("last_load_date",): [(None,)]}
    run = GoldenRun(spark, cf, monkeypatch, ["member_benefit_premium"], reads)
    run.create_tables()
    run.run("member_benefit_premium")
    dyn = [q for q in run.queries if "SummaryData" in q]
    assert any("BH_01" in q for q in dyn) and any("BH_02" in q for q in dyn)   # one query per parameter
    rejected = run.table("rejected_records")
    assert rejected, "the row without POLICY_NUMBER must be rejected"
    payload = " ".join(str(v) for r in rejected for v in r)
    assert "policy_number" in payload and "{" in payload                       # JSON record + reason
    status = [r["status"] for r in run.table("ods_data_load_status_prod")]
    assert "success" in status


# --- Golden 2: parent with two children ------------------------------------------------------------

def test_g2_claims_payment_parent_runs_children(spark, cf, monkeypatch):
    from translator.model import load_job
    child = load_job("claims_payment_maximus")
    pay_cols = node_columns(child, "tDBInput_2")
    reads = {("last_load_date",): [(None,)],
             # (a 1900 value cannot be collected by PySpark on Windows; fine on Databricks/Linux)
             ("last_load_date2",): [(datetime.datetime(2020, 1, 1),)],
             tuple(c for c, _ in pay_cols): auto_rows(pay_cols, 4),
             ("SEQ_NO",): []}
    run = GoldenRun(spark, cf, monkeypatch, ["claims_payment", "claims_payment_maximus", "claims_payment_phoenix"], reads)
    run.create_tables()
    run.run("claims_payment")
    assert run.children == ["claims_payment_maximus", "claims_payment_phoenix"]
    control = run.table("control_prod")
    assert sorted(r["job_name"] for r in control) == ["claims_payment_maximus", "claims_payment_phoenix"]
    assert all(r["status"] == "success" for r in control)
    target = run.table("claims_payment")
    assert len(target) >= 4
