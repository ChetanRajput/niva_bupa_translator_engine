"""List the side-by-side units of a wave: each top-level job (standalone or parent) with its tRunJob children
(recursively) and the source folders to import. Only units whose jobs are all stub-free are listed.

  python tools/talend_headless/wave_units.py "Wave 0"   ->  build/sbs/units_wave_0.json
"""
import json
import os
import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from translator.model import load_jobs  # noqa: E402

PATHS = json.loads((ROOT / "config" / "paths.json").read_text(encoding="utf-8"))


def main(wave):
    jobs = {j["job"]: j for j in load_jobs()}
    status = json.loads((ROOT / "status.json").read_text(encoding="utf-8"))
    stubs = {os.path.basename(f["job"]).rsplit("_", 1)[0]: f["stubs"] for f in status["files"]}
    wb = openpyxl.load_workbook(ROOT / PATHS["inventory_xlsx"], read_only=True, data_only=True)
    rows = list(wb["Assignment"].iter_rows(values_only=True))
    sheet = [dict(zip(rows[0], r)) for r in rows[1:] if r[0]]
    clean_root = (ROOT / PATHS["clean_repo"]).resolve()

    def family(name, seen):
        seen.append(name)
        for c in jobs[name]["summary"].get("children", []):
            if c.get("job") and c["job"] not in seen and c["job"] in jobs:
                family(c["job"], seen)
        return seen

    units, skipped = [], []
    for d in sheet:
        if d["Waves"] != wave or d["Role"] == "Child Job" or d["Job_Name"] not in jobs:
            continue
        names = family(d["Job_Name"], [])
        dirty = [n for n in names if stubs.get(n, 1) != 0]
        if dirty:
            skipped.append({"job": d["Job_Name"], "jobs_with_stubs": dirty})
            continue
        folders = sorted({str((clean_root / jobs[n]["file"]).parents[1]) for n in names})
        units.append({"job": d["Job_Name"], "jobs": names, "folders": folders, "role": d["Role"]})
    out = ROOT / "build" / "sbs" / ("units_%s.json" % wave.lower().replace(" ", "_"))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"units": units, "skipped": skipped}, indent=1), encoding="utf-8")
    print("%s: %d units ready, %d skipped (stubs) -> %s" % (wave, len(units), len(skipped), out))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "Wave 0")
