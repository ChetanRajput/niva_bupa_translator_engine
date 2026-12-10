---
generated_by: gemini
date: 2026-12-09
task: TASK-001
status: unverified
---

# Talend Component & Connection Catalog

Scanned **352** `.item` jobs: **16630** total nodes (**16279** active), **56** component types, **11** connection types.

| component | nodes | active | jobs | main connectors in/out | what it does (Gemini suggestion) | suggested Databricks/PySpark mapping (Gemini suggestion) |
|---|---:|---:|---:|---|---|---|
| `tJava` | 3585 | 3559 | 347 | in: SUBJOB_OK:1722, COMPONENT_OK:585, RUN_IF:543, ... / out: COMPONENT_OK:3118, SUBJOB_OK:2214, RUN_IF:522, ... | Executes arbitrary Java snippet at subjob/component control points (banners, init, flags). | Translate init/flag logic to native Python; drop empty/banner placeholders. |
| `tPostgresqlOutput` | 2597 | 2526 | 295 | in: FLOW:2486, UNIQUE:93 / out: COMPONENT_OK:21, COMPONENT_ERROR:9 | Writes a flow to a PostgreSQL table (INSERT, UPDATE, INSERT_OR_UPDATE, UPDATE_OR_INSERT, DELETE). | common_functions.write_delta (append for INSERT; Delta MERGE for UPDATE/UPSERT/DELETE). |
| `tPostgresqlInput` | 1873 | 1776 | 316 | in: COMPONENT_OK:976, SUBJOB_OK:171, RUN_IF:49, ... / out: FLOW:1851, SUBJOB_OK:213, COMPONENT_ERROR:2, ... | Executes a PostgreSQL SELECT query or table read and emits rows as a flow. | common_functions.read_sql (Spark SQL over Unity Catalog Delta tables, PG->Spark SQL dialect). |
| `tMap` | 1153 | 1106 | 294 | in: FLOW:1768, UNIQUE:16, DUPLICATE:10 / out: FLOW:2116 | Joins main and lookup flows, filters/routes outputs (incl. rejects), and transforms columns. | PySpark DataFrame joins (left/inner + dedupe for UNIQUE_MATCH) and withColumn/select/filter expressions. |
| `tSendMail` | 1016 | 1005 | 294 | in: COMPONENT_OK:672, FLOW:291, SUBJOB_OK:47, ... / out: COMPONENT_OK:260, COMPONENT_ERROR:6, SUBJOB_OK:4 | Sends email alerts on job completion or failure using SMTP parameters and globalMap messages. | Lakeflow Jobs notifications or email helper (open decision: SMTP secret vs job notifications). |
| `tPostgresqlConnection` | 958 | 950 | 326 | in: COMPONENT_OK:551, SUBJOB_OK:399 / out: COMPONENT_ERROR:473, SUBJOB_OK:418, COMPONENT_OK:226, ... | Opens a reusable PostgreSQL DB connection (often in tPrejob). | No-op in Spark/Delta (Unity Catalog session replaces explicit DB connections). |
| `tPostgresqlClose` | 925 | 925 | 326 | in: SUBJOB_OK:565, COMPONENT_OK:360 / out: SUBJOB_OK:540, COMPONENT_OK:62 | Closes an open PostgreSQL DB connection (often in tPostjob). | No-op in Spark/Delta (no explicit DB connection to close). |
| `tJavaRow` | 924 | 899 | 323 | in: FLOW:914, FILTER:10 / out: FLOW:291, COMPONENT_OK:204, RUN_IF:59 | Transforms each row or copies scalar query outputs into context/globalMap variables. | PySpark DataFrame column ops (F.date_format, F.lower, etc.) or scalar .collect()[0] assignment. |
| `tFixedFlowInput` | 858 | 853 | 295 | in: COMPONENT_OK:846, SUBJOB_OK:5, SUBJOB_ERROR:4, ... / out: FLOW:858, SUBJOB_OK:48, COMPONENT_OK:2 | Generates a fixed 1-row (or small table) flow from context/globalMap expressions (audit/status rows). | spark.createDataFrame([...]) building a single-row DataFrame for control/status/error Delta writes. |
| `tSetGlobalVar` | 509 | 504 | 284 | in: SUBJOB_OK:503, COMPONENT_OK:6 / out: RUN_IF:11, COMPONENT_OK:6, SUBJOB_OK:5 | Stores key-value expressions into Talend's globalMap dictionary. | Assign entries in the job's Python `globalMap` dict. |
| `tDie` | 382 | 379 | 149 | in: COMPONENT_OK:267, COMPONENT_ERROR:81, SUBJOB_OK:33, ... / out: - | Terminates the job immediately with a message and exit code on connection/validation error. | Raise a Python RuntimeError(message) so Lakeflow task fails and tLogCatcher except-block runs. |
| `tPostjob` | 326 | 326 | 326 | in: - / out: COMPONENT_OK:326 | Trigger entry point executed after the main job body (cleanup, close connections). | Bottom-of-job finally/cleanup section (close/finalize) per SKILL.md. |
| `tPrejob` | 326 | 326 | 326 | in: - / out: COMPONENT_OK:326 | Trigger entry point executed before the main job body (connections, setup). | Top-of-job setup section (load_context, init globalMap/status) per SKILL.md. |
| `tLogCatcher` | 291 | 291 | 290 | in: - / out: FLOW:291 | Captures runtime/user exceptions and emits an error metadata flow for logging and alerts. | try/except around the job body writing error_logs/control failed row and re-raising. |
| `tUniqRow` | 110 | 110 | 49 | in: FLOW:110 / out: UNIQUE:110, DUPLICATE:10 | Deduplicates incoming rows on key columns, splitting UNIQUE and DUPLICATE flows. | DataFrame.dropDuplicates(keys) (or Window row_number == 1; capture >1 rows if DUPLICATE used). |
| `tWriteJSONField` | 108 | 97 | 36 | in: FLOW:101 / out: FLOW:108 | Serializes incoming columns into a JSON string field (commonly for rejected_records). | PySpark F.to_json(F.struct(*cols)) into target JSON string column. |
| `tPostgresqlRow` | 105 | 102 | 71 | in: SUBJOB_OK:65, COMPONENT_OK:33, RUN_IF:3 / out: COMPONENT_OK:33, SUBJOB_OK:18, COMPONENT_ERROR:5, ... | Executes an in-DB SQL/PLpgSQL statement (INSERT...SELECT *_hist, TRUNCATE, MV refresh, DQ). | common_functions.run_sql (Spark SQL Delta MERGE/INSERT/TRUNCATE; rewrite PL/pgSQL blocks to Python/SQL). |
| `JDBCInput` | 93 | 89 | 24 | in: COMPONENT_OK:91, SUBJOB_OK:2 / out: FLOW:93 | Reads rows from a generic JDBC source using driver, URL, and SQL query. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tRunJob` | 80 | 79 | 25 | in: COMPONENT_OK:72, PARALLELIZE:5, SUBJOB_OK:3 / out: COMPONENT_ERROR:34, SUBJOB_OK:1, SUBJOB_ERROR:1 | Invokes a child Talend job, optionally transmitting context and passing parameters. | Separate notebook_task/spark_python_task inside the parent's Lakeflow .job.yml. |
| `tOracleInput` | 44 | 30 | 14 | in: COMPONENT_OK:44 / out: FLOW:44 | Reads rows from an Oracle database via SQL query. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFileInputDelimited` | 40 | 40 | 20 | in: COMPONENT_OK:2 / out: FLOW:40 | Reads rows from a delimited text/CSV file. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tLoop` | 39 | 39 | 32 | in: SUBJOB_OK:10 / out: ITERATE:39, SUBJOB_OK:39 | Loops over a range or while-condition, firing an ITERATE link per iteration. | Lakeflow `for_each_task` (orchestration) or Python `for`/`while` loop (in-notebook). |
| `tSleep` | 29 | 24 | 29 | in: COMPONENT_OK:24 / out: - | Pauses job execution for a configured number of seconds. | Python time.sleep(seconds) (or remove if polling is replaced by Lakeflow task dependencies). |
| `JDBCConnection` | 24 | 24 | 24 | in: COMPONENT_OK:24 / out: COMPONENT_OK:24, COMPONENT_ERROR:24 | Opens a reusable generic JDBC connection. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tMSSqlInput` | 24 | 24 | 10 | in: COMPONENT_OK:24 / out: FLOW:24 | Reads rows from a Microsoft SQL Server database via SQL query. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFileOutputDelimited` | 21 | 19 | 20 | in: FLOW:21 / out: - | Writes an incoming flow to a delimited text/CSV file. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tMSSqlConnection` | 17 | 17 | 17 | in: COMPONENT_OK:11, SUBJOB_OK:6 / out: COMPONENT_ERROR:18, COMPONENT_OK:10, SUBJOB_OK:7 | Opens a reusable Microsoft SQL Server connection. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tMSSqlClose` | 15 | 15 | 15 | in: COMPONENT_OK:9, SUBJOB_OK:6 / out: SUBJOB_OK:14 | Closes an open Microsoft SQL Server connection. | Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub. |
| `tLibraryLoad` | 14 | 14 | 7 | in: COMPONENT_OK:14 / out: COMPONENT_OK:14 | Loads an external Java JAR library into the Talend job classpath. | Drop if replaced by Spark/Python stdlib, or declare cluster/task library dependency (or stub). |
| `tOracleConnection` | 14 | 14 | 14 | in: COMPONENT_OK:14 / out: COMPONENT_ERROR:17, COMPONENT_OK:14 | Opens a reusable Oracle database connection. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFileInputExcel` | 12 | 8 | 7 | in: COMPONENT_OK:7, SUBJOB_OK:1, ITERATE:1 / out: FLOW:12, SUBJOB_OK:2 | Reads rows from an Excel (.xls/.xlsx) workbook. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFilterRow` | 10 | 10 | 3 | in: FLOW:10 / out: FILTER:10 | Filters rows based on column conditions, emitting matching rows on FILTER. | PySpark DataFrame.filter(condition). |
| `tMSSqlOutput` | 10 | 8 | 7 | in: FLOW:10 / out: - | Writes a flow to a Microsoft SQL Server table. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tLogRow` | 9 | 2 | 6 | in: FLOW:6 / out: FLOW:2 | Prints flow rows to stdout/console for debugging. | df.show() for debug or drop in production PySpark job. |
| `tFlowToIterate` | 8 | 8 | 4 | in: FLOW:8 / out: ITERATE:8 | Iterates row-by-row over a flow, storing row fields in globalMap and firing ITERATE. | Lakeflow `for_each_task` (for child jobs) or Python loop over df.collect(). |
| `tOracleClose` | 8 | 8 | 8 | in: COMPONENT_OK:8 / out: SUBJOB_OK:8 | Closes an open Oracle database connection. | Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub. |
| `tFileExist` | 7 | 7 | 6 | in: SUBJOB_OK:3, RUN_IF:3, COMPONENT_OK:1 / out: RUN_IF:13 | Checks whether a file exists on disk and sets globalMap flag for RunIf branching. | Stub + todo.json (category: 'non_delta_source') for local/SFTP file checks. |
| `tFileDelete` | 6 | 6 | 6 | in: COMPONENT_OK:6 / out: - | Deletes a specified file or directory from the filesystem. | Stub + todo.json (category: 'non_delta_source') for local filesystem side-effects. |
| `tHashInput` | 6 | 6 | 3 | in: SUBJOB_OK:6 / out: FLOW:6 | Reads a flow previously stored in memory by a paired tHashOutput. | Reference the Python DataFrame variable saved by the paired tHashOutput. |
| `tHashOutput` | 6 | 6 | 3 | in: FLOW:6 / out: FLOW:2 | Caches an incoming flow in memory for later reuse in the same job. | Assign PySpark DataFrame to a named Python variable (optionally .cache()). |
| `tParallelize` | 6 | 6 | 6 | in: - / out: PARALLELIZE:39 | Triggers multiple downstream subjobs/tRunJobs concurrently and synchronizes completion. | Lakeflow tasks sharing the same `depends_on` list (parallel fan-out). |
| `tRowGenerator` | 6 | 6 | 3 | in: ITERATE:6 / out: COMPONENT_OK:6, FLOW:2 | Generates synthetic rows from column expressions/functions. | spark.range(n).select(...) or spark.createDataFrame(...) with generated expressions. |
| `tPostgresqlOutputBulkExec` | 5 | 5 | 5 | in: FLOW:4, UNIQUE:1 / out: COMPONENT_OK:5 | Bulk-loads a flow into PostgreSQL via COPY/bulk file staging. | common_functions.write_delta (Delta append/overwrite replaces PG bulk copy). |
| `JDBCClose` | 4 | 4 | 4 | in: COMPONENT_OK:4 / out: SUBJOB_OK:4 | Closes an open generic JDBC connection. | Stub + todo.json (category: 'non_delta_source') or no-op paired with connection stub. |
| `tAggregateRow` | 4 | 4 | 2 | in: FLOW:4 / out: FLOW:4 | Groups rows by key columns and computes aggregate functions (sum, count, min, max). | PySpark df.groupBy(*keys).agg(...). |
| `tUnite` | 4 | 4 | 4 | in: FLOW:8 / out: FLOW:4 | Unions multiple compatible input flows into a single output flow. | DataFrame.unionByName(df_other) across input DataFrames. |
| `tPostgresqlCommit` | 3 | 3 | 3 | in: COMPONENT_OK:3 / out: - | Commits an open PostgreSQL transaction. | No-op in Spark/Delta (Delta writes are atomically committed per operation). |
| `tSystem` | 3 | 3 | 2 | in: COMPONENT_OK:3 / out: SUBJOB_OK:5, SUBJOB_ERROR:2 | Executes an OS shell command or external script (e.g. Python script). | Stub + todo.json (external OS/script execution needs review / Lakeflow python task). |
| `tFTPConnection` | 2 | 2 | 2 | in: COMPONENT_OK:1, SUBJOB_OK:1 / out: COMPONENT_ERROR:2, COMPONENT_OK:1, SUBJOB_OK:1, ... | Opens an FTP/SFTP connection. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFTPGet` | 2 | 2 | 2 | in: COMPONENT_OK:1, RUN_IF:1 / out: SUBJOB_OK:2 | Downloads files from an FTP/SFTP server. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tJavaFlex` | 2 | 2 | 1 | in: ITERATE:2 / out: COMPONENT_OK:2 | Runs start, per-row main, and end Java code blocks in a subjob. | Translate start/main/end logic to Python/PySpark (or stub if complex stateful Java). |
| `tMSSqlRow` | 2 | 2 | 2 | in: SUBJOB_OK:1, COMPONENT_OK:1 / out: SUBJOB_OK:1 | Executes an arbitrary SQL statement on Microsoft SQL Server. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tREST` | 2 | 2 | 2 | in: - / out: SUBJOB_OK:4, FLOW:2, SUBJOB_ERROR:2 | Calls an HTTP/REST endpoint and emits the response payload. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFileArchive` | 1 | 1 | 1 | in: COMPONENT_OK:1 / out: COMPONENT_OK:1 | Compresses files or directories into a zip/tar/gzip archive. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tFileList` | 1 | 1 | 1 | in: COMPONENT_OK:1 / out: ITERATE:1, SUBJOB_OK:1 | Iterates over files matching a pattern in a directory. | Stub + todo.json (category: 'non_delta_source') per SKILL.md non-Postgres rule. |
| `tSortRow` | 1 | 1 | 1 | in: FLOW:1 / out: FLOW:1 | Sorts incoming rows by one or more columns and sort directions. | PySpark df.orderBy(...). |
