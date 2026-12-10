"""Batch side-by-side: every unit of a wave (build/sbs/units_<wave>.json) run by real Talend and by our notebooks
on the same generated data, each unit in its own process (own Spark session, UNIT_TIMEOUT), results written
after every unit (resumable).

  conda run -p .conda python tests/run_side_by_side_batch.py [units_wave_0] [--redo] [--only job1,job2]
Report: build/sbs/report_<wave>.json  (status per unit: match | mismatch | talend_failed | ours_failed |
both_failed | no_build | timeout | harness_error, plus timings, row counts, differing columns, error tails).
"""
import datetime
import json
import sys
import time
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from conftest import COMMON, ROOT, strip_catalog  # noqa: E402,F401  (sets sys.path for common_functions)

from _pytest.monkeypatch import MonkeyPatch  # noqa: E402

import sbs_harness  # noqa: E402
from sbs_harness import SideBySide, lt  # noqa: E402

PREVIOUS_RUN = datetime.datetime(2020, 1, 1)


def spark_session():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    # fresh warehouse per batch run: Delta refuses to create a table over files left by an earlier session
    import shutil
    for old in (ROOT / "build" / "sbs").glob("warehouse*"):
        shutil.rmtree(old, ignore_errors=True)
    wh = ROOT / "build" / "sbs" / ("warehouse_%d" % int(time.time()))
    builder = (SparkSession.builder.master("local[2]").appName("sbs-batch")
               .config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "4g")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "Asia/Kolkata")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(wh).replace("\\", "/")))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def local_uc(cf, mp):
    """Same routing as the local_uc test fixture: 3-part UC names -> local 2-part names; mail recorded."""
    orig = {n: getattr(cf, n) for n in ("read_sql", "run_sql", "read_table", "write_delta", "create_table_if_not_exists")}
    mp.setattr(cf, "read_sql", lambda q: orig["read_sql"](strip_catalog(q)))
    mp.setattr(cf, "run_sql", lambda q: orig["run_sql"](strip_catalog(q)))
    mp.setattr(cf, "read_table", lambda t: orig["read_table"](strip_catalog(t)))
    mp.setattr(cf, "write_delta", lambda df, t, *a, **k: orig["write_delta"](df, strip_catalog(t), *a, **k))
    mp.setattr(cf, "create_table_if_not_exists", lambda df, t: orig["create_table_if_not_exists"](df, strip_catalog(t)))


def seed_previous_run(sbs):
    """Production always has an earlier successful run: one success row per job in the control table
    (the job's watermark), unless the job never reads one. Other jobs the SQL looks up there (dependency
    checks: job_name IN (...) AND created today) finished successfully today, so a polling job is ready
    on its first poll instead of sleeping."""
    table = sbs.ctx.get("control_table")
    schema = sbs.ctx.get("targetdblogschema")
    t = sbs.schema.tables.get((schema, table))
    if not t or not {"job_name", "status"} <= set(t.cols):
        return
    import synth
    now = datetime.datetime.now().replace(microsecond=0)
    others = [h for h in t.hints.get("job_name", []) if isinstance(h, str) and h not in sbs.names]
    rows = []
    for i, (job, when) in enumerate([(j, PREVIOUS_RUN) for j in sbs.names] + [(j, now) for j in others], 1):
        r = {c: synth._default(c, ty, i) for c, ty in t.cols.items()}
        r.update({"job_name": job, "status": "success"})
        for c, ty in t.cols.items():
            if ty == "ts":
                r[c] = when
        if "table_name" in r:
            r["table_name"] = sbs.ctx.get("target_table_name") or r["table_name"]
        rows.append(r)
    sbs.rows[(schema, table)] = rows


def tail(text, n=1500):
    return (text or "")[-n:]


def run_unit(spark, cf, unit):
    mp = MonkeyPatch()
    cf.globalMap.clear()
    cf._sequences.clear()
    cf._hash_store.clear()
    sbs_harness.TIMINGS.clear()
    rec = {"job": unit["job"], "jobs": unit["jobs"], "started": datetime.datetime.now().isoformat(timespec="seconds")}
    try:
        if not lt.builds(unit["job"]):
            rec["status"] = "no_build"
            return rec
        local_uc(cf, mp)
        sbs = SideBySide(spark, cf, mp, unit["jobs"])
        seed_previous_run(sbs)
        sbs.create()
        rc, out = sbs.run_talend()
        rec["talend_rc"] = rc
        rec["talend_tail"] = tail(out)
        rec["talend_errors"] = [l[:400] for l in (out or "").splitlines()
                                if "Exception" in l and not l.lstrip().startswith("at ")][:8]
        rec["talend_mails"] = len(sbs.talend_mails)
        ours_error = None
        try:
            sbs.run_ours()
        except BaseException as exc:          # noqa: BLE001 - JobExit etc. are BaseException
            ours_error = "%s: %s" % (type(exc).__name__, exc)
            rec["ours_trace"] = tail(traceback.format_exc(), 2500)
        rec["ours_error"] = ours_error and ours_error[:1500]
        diffs = sbs.compare()
        rec["diff_tables"] = {t: {"talend_rows": len(a), "our_rows": len(b),
                                  "columns": sorted({str(c) for c, _, _ in sbs.column_diffs.get(t, [])})[:15],
                                  "examples": [list(map(str, x)) for x in sbs.column_diffs.get(t, [])[:5]],
                                  **({"talend_sample": [str(x) for x in a[:6]], "our_sample": [str(x) for x in b[:6]]}
                                     if len(a) != len(b) else {})}
                              for t, (a, b) in diffs.items()}
        rec["talend_rows"] = {"%s.%s" % k: len(lt.psql("select 1 from %s.%s" % (lt.qi(k[0]), lt.qi(k[1])),
                                                       csv_out=True)) for k in sorted(sbs.outputs)}
        talend_ok, ours_ok = rc == 0, ours_error is None
        if talend_ok and ours_ok:
            rec["status"] = "match" if not diffs else "mismatch"
        elif not talend_ok and not ours_ok:
            rec["status"] = "both_failed" + ("" if not diffs else "_differently")
        else:
            rec["status"] = "ours_failed" if talend_ok else "talend_failed"
    except BaseException as exc:              # noqa: BLE001
        rec["status"] = "harness_error"
        rec["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:1500])
        rec["trace"] = tail(traceback.format_exc(), 2500)
    finally:
        rec["timings"] = {p: round(s, 1) for _, p, s in sbs_harness.TIMINGS}
        mp.undo()
    return rec


UNIT_TIMEOUT = 1800


def child(name, job, out):
    """Run one unit in this (child) process and write its record to `out`."""
    unit = next(u for u in json.loads((ROOT / "build" / "sbs" / (name + ".json")).read_text(encoding="utf-8"))["units"]
                if u["job"] == job)
    spark = spark_session()
    import common_functions as cf
    rec = run_unit(spark, cf, unit)
    Path(out).write_text(json.dumps(rec, default=str), encoding="utf-8")


def run_isolated(name, unit):
    """One process per unit: a notebook that hangs or kills the Spark JVM costs only its own unit."""
    import subprocess
    out = ROOT / "build" / "sbs" / "unit_result.json"
    out.unlink(missing_ok=True)
    cmd = [sys.executable, str(Path(__file__).resolve()), name, "--child=" + unit["job"], "--out=" + str(out)]
    log = ROOT / "build" / "sbs" / "unit_child.log"
    import os
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(filter(None, [str(HERE / "win_site"), os.environ.get("PYTHONPATH")])))
    with open(log, "w", encoding="utf-8") as fh:
        proc = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env)
        try:
            proc.wait(timeout=UNIT_TIMEOUT)
        except subprocess.TimeoutExpired:
            # /T: the Spark JVM is a grandchild and would otherwise outlive the python child
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)
            proc.wait()
            return {"job": unit["job"], "jobs": unit["jobs"], "status": "timeout",
                    "error": "unit did not finish in %ds" % UNIT_TIMEOUT}
    if out.exists():
        return json.loads(out.read_text(encoding="utf-8"))
    return {"job": unit["job"], "jobs": unit["jobs"], "status": "harness_error",
            "error": "child process died", "trace": tail(log.read_text(encoding="utf-8", errors="replace"), 2500)}


def main(argv):
    name = next((a for a in argv if not a.startswith("--")), "units_wave_0")
    opt = dict(a[2:].split("=", 1) for a in argv if a.startswith("--") and "=" in a)
    if "child" in opt:
        return child(name, opt["child"], opt["out"])
    redo = "--redo" in argv
    only = opt["only"].split(",") if "only" in opt else None
    units = json.loads((ROOT / "build" / "sbs" / (name + ".json")).read_text(encoding="utf-8"))["units"]
    report_path = ROOT / "build" / "sbs" / (name.replace("units", "report") + ".json")
    report = json.loads(report_path.read_text(encoding="utf-8")) if report_path.exists() else {}
    todo = [u for u in units if (only is None or u["job"] in only) and (redo or u["job"] not in report)]
    print("%d units to run (%d already in the report)" % (len(todo), len(report)), flush=True)
    for i, unit in enumerate(todo, 1):
        t0 = time.time()
        rec = run_isolated(name, unit)
        rec["seconds"] = round(time.time() - t0, 1)
        report[unit["job"]] = rec
        report_path.write_text(json.dumps(report, indent=1, default=str), encoding="utf-8")
        print("[%d/%d] %-55s %-18s %5.0fs" % (i, len(todo), unit["job"], rec["status"], rec["seconds"]), flush=True)
    counts = {}
    for r in report.values():
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    print("summary:", counts)


if __name__ == "__main__":
    main(sys.argv[1:])
