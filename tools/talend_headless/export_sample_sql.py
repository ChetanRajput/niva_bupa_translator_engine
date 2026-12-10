"""Write, next to each side-by-side-tested job's notebook, a testing_setup_sql/ folder that recreates the job's inputs on a
Databricks workspace: catalogs, schemas, the tables the job reads and writes, and the same generated sample rows
the side-by-side test used (so the notebook can be run there and its output compared with the test).

  conda run -p .conda python tools/talend_headless/export_sample_sql.py [units_wave_0] [--env=dev] [--only=a,b]

Only units whose report status is "match" are exported. Postgres is used only to settle the column types
(same repair loop as the test), in its own database so a running batch is not disturbed.
"""
import datetime
import decimal
import functools
import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
from conftest import ROOT as _R  # noqa: E402,F401  (sets sys.path)

import local_talend as lt  # noqa: E402
import run_side_by_side_batch as batch  # noqa: E402
import synth  # noqa: E402
from sbs_harness import SideBySide  # noqa: E402
from translator.sql import uc_location  # noqa: E402

ARTIFACTS = (ROOT / json.loads((ROOT / "config" / "paths.json").read_text(encoding="utf-8"))["output_root"]).resolve()
FOLDER = "testing_setup_sql"
EXPORT_DB = "nbexport"


def literal(v, typ):
    if v is None:
        return "NULL"
    if typ == "bool":
        return "TRUE" if v in (True, "t", "true", 1) else "FALSE"
    if typ in ("int", "i32", "num"):
        return str(decimal.Decimal(str(v)))
    if typ == "ts":
        if isinstance(v, datetime.datetime):
            v = v.strftime("%Y-%m-%d %H:%M:%S")
        return "TIMESTAMP'%s'" % v
    return "'%s'" % str(v).replace("\\", "\\\\").replace("'", "\\'")


def q(name):
    return "`%s`" % name.replace("`", "``")


def export_unit(unit, env, out_dir):
    sbs = SideBySide(None, None, None, unit["jobs"])
    batch.seed_previous_run(sbs)
    sbs.repair_types()
    catalogs, schemas, tables, inserts = set(), set(), [], []
    for (pg_schema, name), t in sorted(sbs.schema.tables.items()):
        cat, uc_schema, _ = uc_location(pg_schema)
        cat = cat.replace("{env}", env)
        full = "%s.%s.%s" % (q(cat), q(uc_schema), q(name))
        catalogs.add(cat)
        schemas.add("%s.%s" % (q(cat), q(uc_schema)))
        cols = list(t.cols.items())
        role = "written by the job (starts empty unless seeded)" if (pg_schema, name) in sbs.outputs else "read by the job"
        tables.append("-- %s.%s in Postgres; %s\nCREATE TABLE IF NOT EXISTS %s (\n  %s\n) USING DELTA;\n" % (
            pg_schema, name, role, full, ",\n  ".join("%s %s" % (q(c), synth.SPARK[ty]) for c, ty in cols)))
        rows = sbs.rows.get((pg_schema, name), [])
        if rows:
            inserts.append("INSERT INTO %s (%s) VALUES\n  %s;\n" % (
                full, ", ".join(q(c) for c, _ in cols),
                ",\n  ".join("(%s)" % ", ".join(literal(r.get(c), ty) for c, ty in cols) for r in rows)))
    out_dir.mkdir(parents=True, exist_ok=True)
    head = "-- Sample setup for %s (jobs: %s), env = %s.\n-- Generated %s from the side-by-side test data " \
           "(Talend and the notebook gave identical outputs on it).\n\n" % (
               unit["job"], ", ".join(unit["jobs"]), env, datetime.date.today().isoformat())
    (out_dir / "01_catalogs_schemas.sql").write_text(head + "".join(
        "CREATE CATALOG IF NOT EXISTS %s;\n" % q(c) for c in sorted(catalogs)) + "\n" + "".join(
        "CREATE SCHEMA IF NOT EXISTS %s;\n" % s for s in sorted(schemas)), encoding="utf-8")
    (out_dir / "02_tables.sql").write_text(head + "\n".join(tables), encoding="utf-8")
    (out_dir / "03_sample_data.sql").write_text(head + "\n".join(inserts), encoding="utf-8")
    (out_dir / "04_cleanup.sql").write_text(head + "".join(
        "DROP TABLE IF EXISTS %s.%s.%s;\n" % (q(uc_location(s)[0].replace("{env}", env)), q(uc_location(s)[1]), q(n))
        for s, n in sorted(sbs.schema.tables)), encoding="utf-8")
    (out_dir / "README.md").write_text(README % {"job": unit["job"], "jobs": ", ".join(unit["jobs"]), "env": env,
                                                 "n": len(tables), "rows": sum(len(sbs.rows.get(k, []))
                                                                               for k in sbs.schema.tables)},
                                       encoding="utf-8")
    return len(tables)


README = """# Sample data for %(job)s

Recreates what the notebook needs on a Databricks workspace, with the generated rows the side-by-side test
used (Talend and this notebook produced identical outputs on them). Jobs covered: %(jobs)s.

Run in order, in a SQL editor or a `%%sql` cell:

1. `01_catalogs_schemas.sql` - catalogs and schemas (Unity Catalog names for env `%(env)s`)
2. `02_tables.sql` - %(n)s Delta tables: inputs, and the tables the job writes (control / log / target)
3. `03_sample_data.sql` - %(rows)s sample rows (a previous successful run is seeded in the control table,
   so the job does an incremental load from 2020-01-01)
4. run the notebook with the widget `env` = `%(env)s`
5. `04_cleanup.sql` - drops the tables again

Notes
- For Databricks Free Edition (Unity Catalog). Catalog names follow config/uc_mapping.json.
- Values are synthetic (`COLUMN_1`, 1, 2, ...) and timestamps are near the generation date.
- Column types were inferred from the SQL and settled by running the job's queries in Postgres; they are
  what the test used, not necessarily the production DDL.
"""


def notebook_dirs(job):
    """Every folder holding the job's notebook: a few jobs are exported both under OHI JOBS/ and at the root."""
    return sorted({p.parent for p in ARTIFACTS.rglob(job + ".py") if "common_artifacts" not in p.parts})


def main(argv):
    name = next((a for a in argv if not a.startswith("--")), "units_wave_0")
    opt = dict(a[2:].split("=", 1) for a in argv if a.startswith("--") and "=" in a)
    env = opt.get("env", "dev")
    only = opt["only"].split(",") if "only" in opt else None
    units = json.loads((ROOT / "build" / "sbs" / (name + ".json")).read_text(encoding="utf-8"))["units"]
    report = json.loads((ROOT / "build" / "sbs" / (name.replace("units", "report") + ".json")).read_text(encoding="utf-8"))
    # own database: the side-by-side batch may be using the default one right now
    lt.ensure_pg()
    if not lt.psql("select 1 from pg_database where datname = '%s'" % EXPORT_DB, db="postgres", csv_out=True):
        lt.psql("create database %s" % EXPORT_DB, db="postgres")
    orig = lt.psql
    lt.psql = functools.partial(orig, db=EXPORT_DB)
    lt.ensure_pg = lambda: None
    done = []
    for unit in units:
        if report.get(unit["job"], {}).get("status") != "match" or (only and unit["job"] not in only) \
                or unit["job"] in done:
            continue
        dirs = notebook_dirs(unit["job"])
        if not dirs:
            print("no notebook folder for", unit["job"])
            continue
        n = export_unit(unit, env, dirs[0] / FOLDER)
        for d in dirs[1:]:
            shutil.copytree(dirs[0] / FOLDER, d / FOLDER, dirs_exist_ok=True)
        done.append(unit["job"])
        print("%-55s %3d tables -> %s" % (unit["job"], n, ", ".join(str(d / FOLDER) for d in dirs)))
    print("exported", len(done))


if __name__ == "__main__":
    main(sys.argv[1:])
