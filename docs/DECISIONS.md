# Decisions

Pending items have an **interim choice** that the translator uses until someone decides. Every interim choice is kept behind one config value or one helper, so changing it later is a single edit plus a re-run, not a re-translation by hand.

When a pending item is decided: move it to "Decided", note the date and who decided, and update `.claude/skills/talend-to-databricks/SKILL.md`.

## Pending

### P1. Unity Catalog names for Postgres databases, schemas and tables
- **Question:** how does Postgres `<server>/<database>.<schema>.<table>` map to `<catalog>.<schema>.<table>`?
- **Input:** `naming_convention_pfl.xlsx` (company naming standard):
  - Catalog `<company>_<environment>_<application>_catalog`, e.g. `nivabupa_dev_claims_catalog` (underscores only).
  - Schema `<company>_<domain>_<layer>`, layer = raw / staged / curated / gold, e.g. `nivabupa_claims_curated`.
  - Delta table name = exactly the source table name.
- **Interim rule (one generic rule, overridable per Postgres schema in `config/uc_mapping.json`):**
  - ODS target schemas `cur_<domain>` → `nivabupa_{env}_<domain>_catalog.nivabupa_<domain>_curated.<table>`
  - staging schemas (`stg_*`, `file_staging`, `*_staging`) → `nivabupa_{env}_<domain>_catalog.nivabupa_<domain>_staged.<table>`
  - source-system schemas on the datalake server (maximus, phoenix, ohi, godseye, beacon, ...) → `nivabupa_{env}_<source>_catalog.nivabupa_<source>_raw.<table>`
  - table names unchanged; `{env}` is the only runtime value (job parameter `env`), everything else is resolved when translating.
- **To decide:** the `<application>`/`<domain>` for each Postgres schema (Gemini will list every schema used; then fill `config/uc_mapping.json`).
- **Conflict to decide:** the standard names notebooks `<source>-<destination>-<purpose>`; we currently keep the Talend job name as the file name (traceability, same folder structure as Talend).

### P2. Where the log_db tables live
- **Question:** `log_db.control_prod`, `ods_data_load_status_prod`, `error_logs`, `rejected_records`, `null_and_blank_counts`: which catalog/schema, and should the `_prod` suffix be dropped?
- **Interim:** treated like a curated domain `audit`: `nivabupa_{env}_audit_catalog.nivabupa_audit_curated.<same table name>`, columns unchanged. One entry in `config/uc_mapping.json`.

### P3. tSendMail: our own email vs Lakeflow notifications
- **Facts (TASK-001 catalogue):** 1,016 tSendMail nodes in 294 jobs. They all use SMTP `mail.nivabupa.com:25`, HTML body, `context.toemail`/`context.fromemail`, and mostly no authentication. About 42 distinct message bodies and 12 subjects, mostly "Talend Job Failed - <job>".
- **Interim:** keep the email. `tSendMail()` in `common_functions.py` sends the same message through SMTP, with the host and port as job parameters.
- **Check before go-live:** whether Databricks compute can reach `mail.nivabupa.com:25` (network/firewall).
- **Alternative to decide:** drop tSendMail on failure paths and use the Lakeflow job's `email_notifications.on_failure` instead (simpler, but the message text changes).

### P4. Databricks secret scope
- **Interim (naming standard `sc-<resource>-<company>-<environment>-<region>-<number>`):** scope `sc-kv-nivabupa-{env}-aps1-001`. Each key is named after the Talend context variable it replaces (`smtp_password`, `sftp_password`, `<conn>dbpassword` for non-Delta sources). Read only through `get_secret()`.
- With Delta sources, most DB passwords disappear. Secrets remain only for SMTP (if authenticated), SFTP/FTP, REST and non-Postgres sources.

### P6. Scope gaps from the analysis
- INEU pipeline is missing from the export (analysis §8). **INUBE check (2026-12-09):** INUBE is not a separate pipeline in this export. It is one Beacon staging job, `NIVA_BEACON_XXNB_AR_PRMIM_INUBE_DATA_STAGING` (JDBC read of `XXMB.XXNB_AR_PRMIM_INUBE_DATA` → Postgres staging via BulkExec), plus a filter value in 3 jobs (`fact_policy_premium_esr_travel`: `source_application <> 'INUBE'`; `operations_tat`, `reconciliation_beacon`: `ATTRIBUTE8 not like '%INUBE%'`). If "INEU" meant INUBE, Wave 0 has 1 job for it (a non-Delta JDBC source → todo); if INEU is something else, its exports are still missing.
- 23 folders have a context file but no job zip; 43 jobs have no context file (analysis §10).
- `procedure_call_monthly_snap` was exported twice (task_1965 / task_2017). The clean repo keeps one, and it hasn't been checked which.
- **Interim:** translate what exists. Jobs without a context file get parameters with no defaults. Their unresolved schemas show up in `todo.json` as `target_table` / `sql` stubs. **39 jobs** are affected (117 target-table stubs), mainly the NIVA_* staging families.
- Values that are identical in every context file go to `config/context_fallbacks.json` (so far only `targetdblogschema = log_db`, 306 of 306 files).

### P7. tRunJob: child as a notebook call vs. a Lakeflow task
- **Interim:** the parent notebook calls the child with `run_child_job()` (`dbutils.notebook.run`), passing the whole context like Talend's `TRANSMIT_WHOLE_CONTEXT` (78 of 80 links). The parent is one Lakeflow task. This is faithful and needs no rework of the parent's control flow.
- **Alternative:** each child becomes its own Lakeflow task (depends_on / condition_task / for_each_task). That's better for monitoring and retries, but the parent notebook has to be split at each tRunJob call.
- tParallelize branches currently run one after another (correct results, slower). Real parallelism can come later via threads or Lakeflow tasks.

### P8. Column encryption (`pgp_sym_encrypt`)
- 9 jobs encrypt PII columns on write in Talend: tPostgresqlOutput additional column `pgp_sym_encrypt(?, context.secretkey)::varchar` replacing the column (66 entries: Abacus partner/broker, Beacon AP invoices/suppliers, Godseye call data, LG master/RA, new lead details, old dialer). Until 2026-12-10 the translator ignored ADD_COLS, so the notebooks wrote these columns in clear text.
- **Interim:** `pgp_encrypt_col()` = AES-GCM, 256-bit key = SHA-256 of secret `secretkey` in scope P4, base64 text; `pgp_decrypt_col()` reads it back. On Databricks the key is read inside Spark with `secret()`; never a parameter or default.
- **Open:** not compatible with Postgres `pgp_sym_decrypt`. If anything downstream decrypts these columns with pgcrypto, or existing encrypted rows are migrated as they are, agree the method with Niva Bupa first. The old key value was in the artifacts repo history: rotate it.
- Any other ADD_COLS SQL becomes a stub.

## Decided

| # | Date | Who | Decision |
|---|---|---|---|
| D1 | 2026-12-09 | Chetan | Target is Databricks, PySpark, Delta on S3; Lakeflow Jobs orchestrate |
| D2 | 2026-12-09 | Chetan | All Postgres connectors become Delta; non-Postgres sources become a todo (`non_delta_source`) |
| D3 | 2026-12-09 | Chetan | Output goes in `translated_databricks_artifacts/`, mirroring the Talend folder structure (moved 2026-12-10 to its own repo, `../niva_bupa_translated_artifacts`) |
| D4 | 2026-12-09 | Chetan | Shared helpers live in `common_artifacts/common_functions.py`, keeping Talend function names |
| D5 | 2026-12-09 | Chetan | Credentials are removed from the working copy (`talend_repo_clean`); sharing code with Gemini is allowed |
| D6 | 2026-12-09 | Chetan | Hardcoded UAT/preprod hosts are stale: all 923 active nodes use "existing connection" (host from context), 74 are inactive, 0 really connect. Translator ignores component host fields. Evidence: `metadata/hardcoded_hosts.json` |
| D7 | 2026-12-09 | Chetan | Follow `naming_convention_pfl.xlsx` for Databricks object names (catalog, schema, secret scope, Lakeflow jobs) |
| D8 | 2026-12-09 | Chetan | Jobs keep IST like Talend: every notebook calls `set_job_timezone()` (`Asia/Kolkata` for the Spark session time zone and the driver `TZ`), so timestamps and watermarks match existing data |
| D9 | 2026-12-10 | Chetan | No connection settings in notebooks or job parameters: a server/port/url/host/driver/class/user context variable is kept only if the generated code (or a child job it passes its context to) reads it (today: "connectivity failed for : <server>" messages). `secretkey` counts as a secret. Alert addresses (`toemail`, `fromemail`, ...) have no notebook default; the job parameter is the bundle variable `${var.<name>}`, set per target. `tSendMail` with no recipients prints and skips |
| D10 | 2026-12-10 | Chetan | Talend runtime semantics, checked in Studio 8.0.1's templates (`jet_stub/footer_java.skeleton`, `tDie_main.javajet`): tPrejob and each root subjob run in their own try/catch, so after a failure (tLogCatcher runs) the next root subjob still runs, then tPostjob, then the job fails. `System.exit` and tDie "Exit JVM" end the job at once: no tPostjob (tDie runs tLogCatcher first) |
| D11 | 2026-12-10 | Chetan | tPostgresqlInput "Trim all String/Char columns" / per-column TRIM = Java `String.trim()` (strips chars up to U+0020), applied after the read by `java_trim()` (209 reads in 59 jobs) |
