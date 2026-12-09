"""Add (or rebuild) the "Assignment" progress-tracking sheet in the inventory workbook.

Usage:
    python -I tools/make_assignment_sheet.py ../Talend_Jobs_Inventory_v2.xlsx

Rows come from Jobs_Master. Re-running keeps whatever was typed into the
tracking columns (matched on Job_ID), so it is safe to run after the
inventory is regenerated.
"""
import shutil
import sys
from datetime import datetime
from pathlib import Path

import openpyxl
from openpyxl.formatting.rule import CellIsRule
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.worksheet.datavalidation import DataValidation

SHEET = "Assignment"
FROM_MASTER = ["Job_ID", "Job_Name", "Waves", "Repo_Folder", "Role", "Parent_Job", "Source_Pipeline"]
TRACKING = [
    ("Owner", 16),
    ("Status", 14),
    ("Start_Dt", 12),
    ("End_Dt", 12),
    ("Golden", 8),
    ("Stubs_Open", 11),
    ("Non_Delta_Sources", 16),
    ("Verification", 13),
    ("Reviewer", 14),
    ("Output_Path", 60),
    ("Comments", 50),
]
STATUSES = ["Not Started", "In Progress", "Translated", "Stubs Open", "In Review",
            "Testing", "Verified", "Blocked", "Deferred", "Out of Scope"]
VERIFICATION = ["Not Run", "Pass", "Fail", "Partial"]
YES_NO = ["Yes", "No"]
STATUS_COLOURS = {"Verified": "C6EFCE", "Blocked": "FFC7CE", "In Progress": "FFEB9C",
                  "Testing": "DDEBF7", "Deferred": "EDEDED"}


def main(path):
    path = Path(path)
    wb = openpyxl.load_workbook(path)
    master = wb["Jobs_Master"]
    header = [c.value for c in master[1]]
    idx = {h: header.index(h) for h in FROM_MASTER}

    kept = {}
    if SHEET in wb.sheetnames:
        old = wb[SHEET]
        old_header = [c.value for c in old[1]]
        for row in old.iter_rows(min_row=2, values_only=True):
            rec = dict(zip(old_header, row))
            kept[rec.get("Job_ID")] = {k: rec.get(k) for k, _ in TRACKING}
        wb.remove(old)

    ws = wb.create_sheet(SHEET, index=wb.sheetnames.index("Jobs_Master") + 1)
    columns = FROM_MASTER + [k for k, _ in TRACKING]
    ws.append(columns)
    for row in master.iter_rows(min_row=2, values_only=True):
        if not row[idx["Job_ID"]]:
            continue
        base = [row[idx[h]] for h in FROM_MASTER]
        prev = kept.get(base[0], {})
        out_path = "translated_databricks_artifacts/%s/%s.py" % (base[3], base[1])
        defaults = {"Status": "Not Started", "Golden": "No", "Verification": "Not Run", "Output_Path": out_path}
        ws.append(base + [prev.get(k) if prev.get(k) is not None else defaults.get(k) for k, _ in TRACKING])

    last = ws.max_row
    head_font = Font(bold=True, color="FFFFFF")
    head_fill = PatternFill("solid", fgColor="1F4E78")
    for c in ws[1]:
        c.font, c.fill = head_font, head_fill
        c.alignment = Alignment(vertical="center", wrap_text=True)
    widths = {"Job_ID": 10, "Job_Name": 48, "Waves": 9, "Repo_Folder": 48, "Role": 20,
              "Parent_Job": 30, "Source_Pipeline": 18, **dict(TRACKING)}
    for i, name in enumerate(columns, start=1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = widths[name]
    ws.freeze_panes = "C2"
    ws.auto_filter.ref = "A1:%s%d" % (openpyxl.utils.get_column_letter(len(columns)), last)

    def col(name):
        return openpyxl.utils.get_column_letter(columns.index(name) + 1)

    def dropdown(name, values):
        dv = DataValidation(type="list", formula1='"%s"' % ",".join(values), allow_blank=True)
        dv.add("%s2:%s%d" % (col(name), col(name), last))
        ws.add_data_validation(dv)

    dropdown("Status", STATUSES)
    dropdown("Verification", VERIFICATION)
    dropdown("Golden", YES_NO)
    dropdown("Non_Delta_Sources", YES_NO)
    dates = DataValidation(type="date", operator="greaterThan", formula1="DATE(2026,1,1)", allow_blank=True)
    for name in ("Start_Dt", "End_Dt"):
        dates.add("%s2:%s%d" % (col(name), col(name), last))
        for r in range(2, last + 1):
            ws["%s%d" % (col(name), r)].number_format = "yyyy-mm-dd"
    ws.add_data_validation(dates)
    status_range = "%s2:%s%d" % (col("Status"), col("Status"), last)
    for value, colour in STATUS_COLOURS.items():
        ws.conditional_formatting.add(status_range, CellIsRule(
            operator="equal", formula=['"%s"' % value], fill=PatternFill("solid", fgColor=colour)))

    backup = path.with_name(path.stem + "_backup_%s.xlsx" % datetime.now().strftime("%Y%m%d_%H%M%S"))
    shutil.copy2(path, backup)
    wb.save(path)
    print("Assignment sheet: %d jobs, %d rows with earlier tracking kept. Backup: %s"
          % (last - 1, sum(1 for v in kept.values() if any(v.values())), backup.name))


if __name__ == "__main__":
    main(sys.argv[1])
