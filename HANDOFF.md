# HANDOFF

Update this file before you stop, hit a usage limit, or pass the work to someone else. Keep it short. The next chat has no memory of earlier chats, so this file is its only history.

Last updated: 2026-12-10, by: Claude (Opus 5.5) with Chetan

## 2026-12-10: secrets clean-up and back-test of the translator

- Notebooks / job .yml no longer carry connection settings, the `secretkey` value or alert emails (D9). IPs remain only where the code prints them ("connectivity failed for : <server>").
- Back-test found translator gaps, all fixed with rules checked against Talend Studio 8.0.1's own templates: ADD_COLS encryption ignored (P8), `TRIM_ALL_COLUMN` ignored (D11), root-subjob failure / System.exit semantics (D10), tFixedFlowInput inline table.
- Back-test tools: `tools/inventory/ignored_settings.py` (Talend settings no writer reads; review its output after adding writers), `tools/inventory/diff_regen.py OLD NEW` (classifies every changed line of a regeneration; anything UNEXPECTED is a regression to look at). Generate into a scratch folder first (`build/gen_new`, see the script docstring).
- Tests take ~25 min (side-by-side tests run real Talend). Run them with `~/miniconda3/Scripts/conda.exe run -p .conda python -m pytest tests -q -p no:cacheprovider` (`conda` is not on the bash PATH; plain `.conda/python.exe` fails with JAVA_GATEWAY_EXITED because the env variables are missing).
- `tools/mask_clean_repo.py` makes `talend_repo_clean_masked` (IPs, emails, hosts, leftover secrets replaced) for sharing.

## Where we are

- The translator runs end to end on all jobs: extract → generate → todo/status.
- Current counts (`status.json`): jobs 352, **jobs clean 201**, stubs 631, syntax errors 0. `todo.json`: 536 entries.
- Stubs by category (occurrences): non_delta_source 324 (expected, D2), component 7 (tJavaFlex 2, multi-row tFixedFlowInput 2, tFileList iterate 1, 2 broken designs), target_table/sql ~217 (mostly the 39 jobs without context files), java_expression 71, java_block 38.
- Converter coverage: tMap expressions 99.74% (`tools/inventory/expr_coverage.py`), Postgres queries 94.7% (`tools/inventory/sql_coverage.py`).
- **Tests: 14 passing on local Spark + Delta** (`conda run -p .conda python -m pytest tests -q -p no:cacheprovider`, about 5 min). 12 unit tests for common_functions (incl. write_json_field, hash store). 2 end-to-end tests run the generated reference job `claims_deduction_reason_master_maximus` on fake Delta tables: full load → incremental MERGE via watermark, and the failure path (error_logs + failed control row + mail).
- Bugs those tests found and fixed: UDF not importable on executors; MERGE insert required every target column; `null` in generated code; UTC vs IST (decided D8: keep IST).
- **Golden jobs chosen (5): see `golden/README.md`** (also Golden=Yes in the Assignment sheet). All 5 have end-to-end tests (`tests/test_reference_job.py`, `tests/test_golden_jobs.py`, harness `tests/golden_harness.py`). Golden jobs verified against real Talend output: **5 of 5** (synthetic data generated from each job's SQL; see tools/talend_headless/README.md) (the end-to-end tests check behaviour, not equality with Talend).

## How to run

```bash
cd niva_bupa_translator_engine
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt     # once
.venv/Scripts/python -m translator.extract       # talend_repo_clean -> build/compact/*.json (5 s)
.venv/Scripts/python -m translator.codegen       # -> ../niva_bupa_translated_artifacts + todo.json + status.json (15 s)
.venv/Scripts/python -m translator.codegen <job_name>   # one job, prints its todos
```

Local Spark: conda env at `.conda/` (conda-forge only: Python 3.11, OpenJDK 17, PySpark 3.5.3, sqlglot; delta-spark 3.2.1 via pip; set `JAVA_HOME=.conda/Library`). **Spark + Delta work locally** (tested: Delta write and MERGE). Run with `conda run -p .conda python <script>` or `conda activate <repo>/.conda`; the env sets its own variables (`conda env config vars`): `HADOOP_HOME=.conda/hadoop`, `JAVA_HOME=.conda/Library`, `PYSPARK_PYTHON`, and `JAVA_TOOL_OPTIONS` with the java temp dir under `build/jtmp`. Without that temp dir, JDK 17 fails with "Unable to establish loopback connection" because of the 8.3 TEMP path `CHETAN~1`. `winutils.exe`, `hadoop.dll` and `hdfs.dll` were copied from Chetan's hadoop-3.5.0 into `.conda/hadoop/bin` (and `hadoop.dll` into `.conda/Library/bin`). No account-wide variables were changed. Use `spark.sql.warehouse.dir=build/warehouse` for local tables.
The user's conda env `translator` (miniconda3/envs/translator) has Python 3.15 and no packages. PySpark 3.5 / Databricks runtimes need Python 3.11–3.12, so use `.conda/` (3.11) or recreate `translator` with python=3.11.

## Next step

1. Check `gemini/TASK.md` (TASK-002 Java snippet catalogue). On DONE: check that Gemini's `normalize_java` agrees with `translator/ids.py` on all snippets (they share a contract), then log it.
2. Writers added 2026-12-09: tWriteJSONField, tLoop, tFlowToIterate (iterate loops in emit_body), tFilterRow, tUnite, tAggregateRow, tSortRow, tHashInput/Output, tRowGenerator, BulkExec, tParallelize (sequential). Their generated code has not run end to end yet (only helpers are tested); cover it through golden jobs. tWriteJSONField JSON typing / null quoting is unverified against Talend output.
3. Compare the 5 golden jobs with real Talend output on the same sample data (row counts + per-column checksums, README §5). Talend side is automated (`tools/talend_headless/`, see its README): headless builds of all 5 golden jobs, local Postgres 127.0.0.1:54329, dummy SMTP, JVM network guard (non-local connects/DNS refused). **All 5 golden jobs match real Talend** (`tests/test_side_by_side.py`, `tests/test_side_by_side_golden.py`; source data generated from each job's SQL by `tools/talend_headless/synth.py`). Fixes found: Talend read types (`talend_schema`), write casts to target types (`write_delta`), child run-id lineage (`child_job_args`). Next: run the side-by-side on more jobs (per wave), starting with Wave 0.
4. Spark parse check: `conda run -p .conda python tools/inventory/spark_parse_check.py`. All 1,776 converted queries currently parse; re-run after any SQL rule change.

## Decisions made (do not reopen without a reason)

See `docs/DECISIONS.md` (D1–D7) and the skill's "Decisions". New today: D6 hardcoded hosts are stale; D7 follow naming_convention_pfl.xlsx; context fallback for `targetdblogschema=log_db` (unanimous in 306 files).

## Open problems

- Pending decisions P1–P4, P6, P7 in `docs/DECISIONS.md`. P1 needs a domain for each of the 26 Postgres schemas (list: `metadata/schema_usage.json`).
- 39 jobs have no context file, so their target schemas are unknown (117 target_table stubs). Need their TAC context values.
- Semantics chosen without proof, to verify with the sample-data comparison: tMap join keys are null-safe (`eqNullSafe`); UNIQUE_MATCH keeps the last lookup row; tLogCatcher row values; parseDate ignores trailing text (like SimpleDateFormat).
- Nothing committed yet. Confirm the GitHub repo is private before pushing (docs contain internal IPs).

## Files changed since last handoff

- `translator/`: `extract.py` (XML → compact JSON), `model.py`, `java_expr.py` (Java expr → Column/Python), `java_stmt.py` (tJava blocks), `sql.py` (sqlglot + UC mapping), `ids.py`, `codegen.py` (notebooks, Lakeflow yml, todo/status)
- `config/uc_mapping.json` (interim P1/P2 rules), `config/context_fallbacks.json`, `requirements.txt` (sqlglot 30.30.0)
- `tools/inventory/`: `hardcoded_hosts.py`, `expr_coverage.py`, `sql_coverage.py`; outputs in `metadata/`
- `../niva_bupa_translated_artifacts/`: 352 notebooks + Lakeflow `.job.yml` for non-child jobs; `common_artifacts/common_functions.py` grew to a full runtime (Talend scalar classes, Java helpers, fixed_flow, dedupe_lookup, log_catcher_row, run_child_job, ...)
- `docs/DECISIONS.md`: P1/P2 from the naming standard, P5 closed, INUBE finding, P7 added

## Notes for the next chat

- Read this file, then the skill. Use `docs/analysis_README.md` and `metadata/*.json` instead of re-measuring.
- Never hand-edit files in `niva_bupa_translated_artifacts/` (its own git repo, github.com/ChetanRajput/niva_bupa_translated_artifacts) except `common_artifacts/`; fix the translator and re-run.
- Write fix scripts to files (or use Edit) instead of bash heredocs: heredocs mangled `\b`, `\n`, `\$` several times today.
