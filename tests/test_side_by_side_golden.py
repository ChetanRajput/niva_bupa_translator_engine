"""Side by side for golden jobs 2-5: real Talend (local Postgres, dummy SMTP, network guard) vs our notebooks
(local Delta) on the same synthetic source rows (tools/talend_headless/synth.py). See tests/sbs_harness.py.

Build the Talend side once:  python tools/talend_headless/talend_build.py --import ... --jobs ...
"""
import datetime

import pytest

from sbs_harness import SideBySide, lt


def built(job):
    return pytest.mark.skipif(not list(lt.OUT.glob(job + "_*.zip")), reason="Talend build of %s missing" % job)


def assert_same(sbs, **kw):
    diffs = sbs.compare(**kw)
    msg = []
    for t, (a, b) in diffs.items():
        cols = sorted(set(sbs.column_diffs.get(t, [])), key=str)
        msg.append("%s: Talend %d rows, ours %d; differing (column, Talend, ours): %s"
                   % (t, len(a), len(b), cols[:20]))
    assert not diffs, "\n".join(msg)


# --- Golden 5: dependency ready on the first poll -> both exit cleanly without sleeping -------------

@built("agent_hierarchy_dependancy_status_check")
def test_g5_dependency_ready(spark, cf, local_uc, monkeypatch):
    now = datetime.datetime.now().replace(microsecond=0)
    sbs = SideBySide(spark, cf, monkeypatch, ["agent_hierarchy_dependancy_status_check"],
                     values={("log_db", "control_prod", "created_date"): now,
                             ("log_db", "control_prod", "modified_date"): now}).create()
    rc, out = sbs.run_talend()
    assert rc == 0, out[-2000:]
    assert "has been completed" in out                         # Talend took the "ready" branch
    sbs.run_ours()                                              # exit(0) on our side: no exception
    assert len(sbs.ours.queries) == 1                           # ready on the first poll, like Talend
    assert not sbs.talend_mails


def seed(sbs, key, rows):
    """Pre-existing rows for a table the job also writes (same rows on both sides)."""
    import synth
    t = sbs.schema.tables[key]
    sbs.rows[key] = [dict({c: synth._default(c, ty, i) for c, ty in t.cols.items()}, **r) for i, r in enumerate(rows, 1)]


# --- Golden 4: OHI login data, 7 source queries (main one joins ~20 OHI tables) --------------------

@built("ohi_login_data")
def test_g4_ohi_login_data(spark, cf, local_uc, monkeypatch):
    sbs = SideBySide(spark, cf, monkeypatch, ["ohi_login_data"]).create()
    rc, out = sbs.run_talend()
    assert rc == 0, out[-3000:]
    sbs.run_ours()
    assert_same(sbs)


# --- Golden 2: parent + two children (Maximus, Phoenix) --------------------------------------------

@built("claims_payment")
def test_g2_claims_payment(spark, cf, local_uc, monkeypatch):
    sbs = SideBySide(spark, cf, monkeypatch, ["claims_payment", "claims_payment_maximus", "claims_payment_phoenix"])
    # existing target rows, so the watermark query does not fall back to 1900 (PySpark on Windows cannot
    # collect pre-1970 timestamps; fine on Databricks)
    ts = datetime.datetime(2020, 1, 1)
    seed(sbs, ("cur_claims", "claims_payment"),
         [{"source_application": "MAXIMUS", "upd_datetime_src": ts, "replicationdatetime": ts, "claim_id": "OLD1"},
          {"source_application": "PHOENIX", "upd_datetime_src": ts, "replicationdatetime": ts, "claim_id": "OLD2"}])
    # a previous successful run of each child: the children build SQL text from last_load_date, and with no
    # watermark Talend writes the Java string "null" into it, which Postgres rejects (never the case in prod)
    seed(sbs, ("log_db", sbs.ctx["control_table"]),
         [{"job_name": j, "status": "success", "last_load_date": ts, "table_name": sbs.ctx.get("target_table_name")}
          for j in ("claims_payment_maximus", "claims_payment_phoenix")])
    sbs.create()
    rc, out = sbs.run_talend()
    assert rc == 0, out[-3000:]
    sbs.run_ours()
    assert sbs.ours.children == ["claims_payment_maximus", "claims_payment_phoenix"]
    assert_same(sbs)
    target = lt.read_table("cur_claims", "claims_payment")
    assert len(target) > 2                                         # new rows beyond the two seeded ones


# --- Golden 3: dynamic per-parameter query, iterate, hash, JSON rejects ------------------------------

@built("member_benefit_premium")
def test_g3_member_benefit_premium(spark, cf, local_uc, monkeypatch):
    from translator.model import load_job
    job = load_job("member_benefit_premium")
    params = ["BH_01", "BH_02", "BH_03"]
    dyn = {p["e"].strip() for n in job["nodes"].values() for q in n.get("queries", {}).values()
           for p in q["parts"] if "e" in p and ".parameter" in p["e"]}
    sbs = SideBySide(spark, cf, monkeypatch, ["member_benefit_premium"], dynamic={e: params for e in dyn},
                     values={("File_Staging", "parameter", "parameter"): lambda i: params[i - 1].lower(),
                             # Postgres CONCAT skips NULLs (Spark's would not): POLICY_NUMBER must still be built
                             ("MAXIMUS", "MR_CONTRACT", "RENEW_YEAR_NO"): lambda i: None if i == 2 else str(i)})
    sbs.create()
    rc, out = sbs.run_talend()
    assert rc == 0, out[-3000:]
    sbs.run_ours()
    assert_same(sbs)
    target = lt.read_table("cur_sales", sbs.ctx["target_table_name"])
    assert len(target) >= 4 and all(r["policy_number"] for r in target)
