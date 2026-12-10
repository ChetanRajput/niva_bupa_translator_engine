TASK-ID: TASK-002
STATUS: ASSIGNED

# Java snippet catalogue (tJava / tJavaRow / tJavaFlex)

Read `gemini/PROTOCOL.md` first. TASK-001 was accepted (see `gemini/TASK_LOG.md`).

## Goal

List every distinct piece of hand-written Java in the jobs, de-duplicated by a normalised hash. The hash becomes the ID of a translation answer (`answers.json`), so the normalisation rules below must be followed exactly.

## Input

- `../talend_repo_clean/**/process/*.item`, parsed with `xml.etree.ElementTree` as in `tools/inventory/component_catalog.py` (reuse its parsing helpers by importing or copying them).
- Code lives in `elementParameter` values (ElementTree already un-escapes `&quot;` etc.):
  - `tJava`: `CODE`
  - `tJavaRow`: `CODE`
  - `tJavaFlex`: `CODE_START`, `CODE_MAIN`, `CODE_END` (catalogue each part separately, with `part` set to `start`, `main` or `end`)
- Include deactivated nodes, but set `"active": false` on their locations.

## Normalisation (exactly this, in this order)

Put it in a function `normalize_java(code: str) -> str` that the translator will import later:

1. Remove `//` line comments and `/* */` block comments. Don't remove anything inside string literals (`"..."`, with `\"` escapes) or char literals.
2. Replace every Talend flow name matching `\b(row|copyOfrow)\d+\b` with `ROW`. Don't touch anything inside string literals.
3. Collapse every run of whitespace (outside string literals) to a single space, then strip the ends.
4. Never change string literals, `context.<name>`, `globalMap` keys, column names or numbers.

The ID is `"J" + sha1(normalized.encode("utf-8")).hexdigest()[:10]`. An empty normalised string gets the ID `J_EMPTY`.

## Output

1. `tools/inventory/java_snippets.py`: the script, with `normalize_java` and `snippet_id` as importable functions. It runs with `python -I tools/inventory/java_snippets.py` from the repo root.
2. `gemini/out/TASK-002/java_snippets.json`:

```json
{
  "_meta": {"generated_by": "gemini", "date": "YYYY-MM-DD", "task": "TASK-002", "status": "unverified",
            "code_blocks": 0, "distinct_ids": 0, "top20_coverage_pct": 0.0},
  "snippets": [
    {
      "id": "J0123456789",
      "components": {"tJava": 0, "tJavaRow": 0, "tJavaFlex:main": 0},
      "count": 0, "jobs": 0,
      "category_guess": "one of: empty_placeholder | watermark | status_message | dead_locals | print_only | job_init | context_from_query | counter_sum | job_specific",
      "uses": {"context": ["names"], "globalMap_put": ["keys"], "globalMap_get": ["keys"],
               "talend_functions": ["TalendDate.formatDate", "..."], "input_row_cols": ["..."], "output_row_cols": ["..."]},
      "normalized": "the normalised code",
      "original_example": "original code of the first location (not normalised)",
      "locations": [{"folder": "<Repo_Folder>", "job": "<job file stem>", "node": "tJava_3", "active": true}]
    }
  ]
}
```

   - Sort `snippets` by `count`, descending. Keep only the first 20 entries in `locations`, but count all of them.
   - `category_guess`: use the categories from `docs/analysis_README.md` §5. It's your guess, so mark doubtful ones `job_specific`.
   - `talend_functions`: every `Word.word(` call where the first word starts with a capital letter (e.g. `TalendDate.formatDate`, `StringHandling.UPCASE`, `Numeric.sequence`, `NumberUtils.safeBigDecimal`).
3. `gemini/out/TASK-002/java_snippets.md`: a summary covering totals, a table of counts per category, the top 30 snippets (id, count, jobs, category, first 100 chars of the normalised code), and every `talend_functions` name with its count.

## Acceptance check (run it, paste the output in RESULT)

```bash
python -I tools/inventory/java_snippets.py
python -I -c "import json,sys;sys.path.insert(0,'tools/inventory');from java_snippets import normalize_java as n;assert n('int a = 1; // x\n  row3.b = \"row5 // y\";')=='int a = 1; ROW.b = \"row5 // y\";', n('int a = 1; // x\n  row3.b = \"row5 // y\";');d=json.load(open('gemini/out/TASK-002/java_snippets.json'));m=d['_meta'];print(m['code_blocks'],m['distinct_ids'],m['top20_coverage_pct']);print(sum(s['count'] for s in d['snippets'])==m['code_blocks'])"
```

Expected roughly: about 4,500 code blocks (the analysis found 4,518 nodes, 3,914 with code), a few hundred distinct IDs at most, and top-20 coverage around 85–90%. Explain big differences.

## Don't

- Don't write anywhere except the 3 output paths above.
- Don't translate the snippets to PySpark yet (that's a later task).
- Don't use packages outside the standard library.

---
RESULT:
(Gemini: fill in when DONE or BLOCKED)
