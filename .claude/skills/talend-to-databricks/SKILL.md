---
name: talend-to-databricks
description: Conventions, decisions and workflow for translating the Niva Bupa Talend jobs into PySpark on Databricks (Delta on S3, Lakeflow Jobs). Use for any work on the translator engine, generated jobs, common_functions.py, todo/answers files, the Gemini task channel or the Assignment tracker.
---

# Talend → Databricks translation

Living skill: update the **Decisions** and **Learned rules** sections whenever a decision is made or a pattern is learned. Keep it short; details belong in `docs/`.

## Start of every session

1. Read `HANDOFF.md` (state, next step), then only the parts of `docs/PLAN.md` / `docs/analysis_README.md` the step needs. Use the numbers in `docs/analysis_README.md` instead of re-measuring.
2. Check `gemini/TASK.md`. If `STATUS: DONE`, verify the output (see Gemini channel), log it, then assign the next task.
3. Work one small step at a time; update `HANDOFF.md` before stopping.

## Locations (see `config/paths.json`)

- Talend source: `../talend_repo_clean/<Repo_Folder>/{process,context,code/routines,metadata/connections}/` plus folder-level context files. Credential-free. Never read the original zip.
- Output: `../translated_databricks_artifacts/<Repo_Folder>/`, same structure as the Talend repo.
- Shared code: `../translated_databricks_artifacts/common_artifacts/common_functions.py` (hand-written).
- Tracker: `../Talend_Jobs_Inventory_v2.xlsx`, sheet `Assignment` (rebuild with `tools/make_assignment_sheet.py`, which keeps typed values).

## Decisions (do not reopen without a reason)

- **Naming:** follow `../naming_convention_pfl.xlsx` (D7). Hardcoded UAT hosts are stale and ignored (D6).
- **Target:** Databricks, PySpark, Delta tables on S3 (Unity Catalog). Orchestrator: **Lakeflow Jobs**.
- **All tPostgresql\* reads/writes become Delta.** Input query → Spark SQL over Delta (`read_sql`); Output → `write_delta` (INSERT=append, UPDATE / INSERT_OR_UPDATE / UPDATE_OR_INSERT / DELETE = MERGE); Row → `run_sql`.
- **Anything not Postgres** (Oracle, SQL Server, generic JDBC, files, SFTP, REST, Excel) → stub + `todo.json` entry with `category: "non_delta_source"`; the human decides later.
- **Per Talend job:** one Python file `<Job_Name>.py` in Databricks notebook-source format, importing `common_functions`.
- **Per non-child job:** one Lakeflow job definition `<Job_Name>.job.yml` (Databricks Asset Bundle resource) next to it: one notebook task, parameters = `env` + non-secret context variables. Child jobs run through `run_child_job()` inside the parent (interim P7).
- **Pipeline (all code in `translator/`):** `extract.py` (XML → `build/compact/*.json`) → `codegen.py` (uses `java_expr.py`, `java_stmt.py`, `sql.py`, `ids.py`, `model.py`) → notebooks + `todo.json` + `status.json`. Re-run both after any rule change.
- **Execution model inside a notebook** (mirrors Talend's generated Java): one function `sj_<start>()` per subjob (nodes joined by data links); after the body, COMPONENT_OK / RUN_IF targets (ordered by outputId), then SUBJOB_OK; COMPONENT_ERROR / SUBJOB_ERROR targets run in `except`, and the error is re-raised. `main()` runs tPrejob + entry subjobs, calls tLogCatcher's function in `except`, and runs tPostjob in `finally`.
- **Data:** link `X` → DataFrame `df_X`; Input → `read_sql(f"""...""").toDF(*talend_schema)` (Talend maps result columns **by position**); tMap → aliased joins (`eqNullSafe` keys, `dedupe_lookup` for UNIQUE_MATCH/FIRST_MATCH), `__var_*` columns, one `select` per output, reject = rows matching no other output; tJavaRow / tSendMail with an input flow → driver loop over `collect()`; Java locals stay visible to later nodes of the same subjob (Python function scope).
- **Expressions:** `java_expr.to_column` (row expressions) / `to_scalar` (driver expressions). Context, globalMap and job variables inside column expressions become `F.lit(<python>)`. Talend static classes exist in `common_functions` under the same names (scalar) plus Column functions with Talend names.
- **SQL:** sqlglot postgres → databricks. Schema from a context variable is resolved at translation time (context file, then `config/context_fallbacks.json`) and mapped with `config/uc_mapping.json`. Table names held in context stay runtime f-string fields. Postgres-only statements (REFRESH MV, CALL, ALTER OWNER) and multi-statement scripts → stub.
- Context variables → job parameters (defaults from the Talend context file, non-secret keys only); passwords → `get_secret()` (Databricks secret scope).
- **Talend function names are kept** in `common_functions.py` (`getCurrentDate`, `formatDate`, `ISNULL`, `safeBigDecimal`, ...). Framework helpers are snake_case.
- **Stub marker:** `# @@STUB:<id>@@` followed by `raise NotImplementedError("<id>")`. Never a silent guess. The id is the normalised-block hash (`docs/PLAN.md` §3).
- **Never hand-edit generated files.** Fixes go into translator rules or `answers.json`.
- LLM-written answers are `unverified` until the sample-data comparison passes.

## Pending decisions: `docs/DECISIONS.md` (use the interim choice; never hard-code around it)

- P1 UC names (naming standard, `config/uc_mapping.json`): `cur_<d>` → `nivabupa_{env}_<d>_catalog.nivabupa_<d>_curated`; staging → `_staged`; source systems → `nivabupa_{env}_<src>_catalog.nivabupa_<src>_raw`; table names unchanged; only `{env}` is runtime.
- P2 log_db: `nivabupa_{env}_audit_catalog.nivabupa_audit_curated.<same table>`.
- P3 email: keep `tSendMail()` (SMTP mail.nivabupa.com:25); Lakeflow notifications is the alternative.
- P4 secret scope `sc-kv-nivabupa-{env}-aps1-001`, key = Talend context variable name.
- Lakeflow job names: `nivabupa-{env}-<source_pipeline>-<job_name>-etl` (naming standard; child jobs are tasks named after the Talend child job).
- P6 scope gaps (INEU, missing zips/contexts): translate what exists; `missing_context` todo.

## Gemini channel (cheap labour; Antigravity can read/write this repo)

- Files: `gemini/PROTOCOL.md` (rules), `gemini/TASK.md` (exactly one task), `gemini/TASK_LOG.md` (one line per finished task), `gemini/out/<TASK-ID>/` (Gemini's outputs).
- Give Gemini: scripts to write from an exact spec, inventories/catalogues, drafts of simple writers, answers.json drafts, unit tests. Keep for Claude: schemas, translator architecture, decisions, review of risky items.
- Each task states inputs, exact output paths and formats, an acceptance check that a script can verify, and what not to touch.
- On `DONE`: run the acceptance check (do not re-read everything), then append to `TASK_LOG.md` (`TASK-ID | date | accepted/rejected | note`), move accepted scripts/outputs to their final place, and overwrite `TASK.md` with the next task.

## Learned rules

- Windows MAX_PATH: Talend Studio sub-folders are flattened in the clean repo (`process/<file>.item`); `Studio_Path` in the inventory keeps the original.
- `procedure_call_monthly_snap` was exported twice into one folder; the clean repo keeps whichever zip was extracted last (task_1965 vs task_2017; not yet checked which is current).
- Routine `.item` files under `code/routines` are plain Java source (not base64).
- Components with USE_EXISTING_CONNECTION=true ignore their own HOST/DB fields; always resolve via the referenced connection node.
- Most jobs load context at runtime from a file (`IMPLICIT_TCONTEXTLOAD_FILE = context.config_file_path`); the folder-level context file is the real source of values.
- Catalogues to reuse instead of re-scanning: `metadata/component_catalog.json` (TASK-001), `metadata/hardcoded_hosts.json`, `metadata/expr_coverage.json`, `metadata/sql_coverage.json`, `metadata/schema_usage.json` (26 Postgres schemas).
- tRunJob labels can be stale (`*_old`, main↔log swaps); children are resolved by the internal id `PROCESS:PROCESS_TYPE_PROCESS`.
- tJavaRow code may read other flows' rowN fields (Talend keeps every flow's current row in scope) → `single_row(df_rowN)`, which fails loudly unless the flow has one row.
- Java `SimpleDateFormat.parse` ignores trailing text, and the jobs rely on it (they parse `...ss.SSS` with `...ss`); `TalendDate.parseDate` in Python does the same.
- Local tools: `.venv` (translator, sqlglot) and `.conda` (conda-forge only: Java 17, PySpark 3.5.3; delta-spark 3.2.1 via pip, as it isn't on conda-forge). Never use the Anaconda default channels (ToS not accepted). Local Spark + Delta work: run via `conda run -p .conda python ...` (the env carries HADOOP_HOME = .conda/hadoop with winutils, JAVA_HOME, and JAVA_TOOL_OPTIONS with the java temp dir under build/jtmp, which avoids the "loopback connection" error). Use warehouse dir `build/warehouse`. `build/smoke_delta.py` is a working example.
- **Tests:** `conda run -p .conda python -m pytest tests -q -p no:cacheprovider` (about 5 min). `tests/conftest.py` maps UC 3-part names to local `schema.table` and fakes tSendMail. `test_reference_job.py` runs the generated reference notebook end to end (full load, incremental MERGE, failure path). Add a test like it for each golden job.
- UDFs in common_functions must be pickled by value (`fn.__module__ = "__main__"`): executors can't import common_functions.
- Talend inserts only the flow's columns. MERGE uses `whenNotMatchedInsert(values=flow columns)`, never InsertAll.
- Generated Python literals must use `pprint.pformat`/`repr`, not `json.dumps` (`null`).
- `System.exit(n)` in Java → `job_exit(n)` (JobExit, a BaseException): skips tLogCatcher like Talend; notebooks end with `run_job(main)`, where exit 0 = success.
- Golden jobs: `golden/README.md`; tests in `tests/test_golden_jobs.py` via `tests/golden_harness.py` (fake reads that are parse-checked by Spark, real Delta writes, in-process child jobs). Re-run after every rule change.
- SQL target is Spark 3.5-compatible (runtime not decided): `string_agg` → ARRAY_JOIN(COLLECT_LIST..) with ORDER BY kept; `::bpchar` → STRING; CTE `MATERIALIZED` dropped; `UPDATE..FROM` (one source) → MERGE INTO; invalid source SQL (e.g. `IN )`) → stub. `tools/inventory/spark_parse_check.py` checks every converted query with Spark's parser.
- Windows-only limits of local tests: PySpark can't convert pre-1970 datetimes (mktime/fromtimestamp). fixed_flow passes timestamps as text; avoid collecting pre-1970 values in tests.
- `set_job_timezone()` also sets parquet datetime rebase mode CORRECTED (else '1900-01-01' IST fails with WRITE_ANCIENT_DATETIME).
- Iteration: nodes after an ITERATE link (tLoop, tFlowToIterate) are generated inside a Python loop by `emit_body`; COMPONENT_OK/RUN_IF of those nodes fire inside the loop; nested iterate loops → stub.
- tWriteJSONField (repo shape: root + single-value branches + one loop element, grouped) → `write_json_field`: one value → JSON scalar, several → array; typing unverified.
- Time zone (D8, keep IST): notebooks call `set_job_timezone()` (IST, decision D8); tests run with session time zone Asia/Kolkata.
- Write fix scripts with the Write/Edit tools, not bash heredocs (escapes like `\b`, `\n`, `\$` get mangled).
- **Reads take Talend's schema types** (`talend_schema` after every DB read). Talend's JDBC read converts each
  column to its schema type; a source date column read into a String field must arrive as text.
- **Writes cast to the target table's types** (`write_delta` → `_align_to_table`), as Postgres does for Talend's
  inserts. Delta otherwise rejects a different decimal precision or scale.
- **tRunJob passes run-id lineage.** The child gets its own pid, rootPid = the root's, fatherPid = the parent's
  (`child_job_args`, read by `run_ids`).
- **Verify a job against real Talend with the side-by-side harness**, before calling it done
  (`tools/talend_headless/README.md`):
  - build it headless;
  - generate source rows from its SQL (`synth.py`);
  - run both sides;
  - compare every output table.

  Talend runs only against dummies: local Postgres, the dummy SMTP server, and the network guard.
