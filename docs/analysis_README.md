# Niva Bupa — Talend Jobs Repository: Analysis Report

*Generated 2026-12-09 · Source: `talend jobs_without_lib.zip` (exported TAC task bundles) · Companion workbook: `Talend_Jobs_Inventory_v2.xlsx` (per-job detail, Wave-0 view, issues log)*

Every number below was parsed programmatically from the archive itself (all 273 task zips unpacked in memory, 353 job `.item` XMLs, 252 context files, 46 Python scripts). Nothing is hand-entered.

---

## 1. Repository at a glance

| Artifact | Count | Notes |
|---|---:|---|
| Repo folders (one per pipeline) | 295 | 249 at root + 46 under `OHI JOBS/` |
| Exported task zips (`*_task_<id>.zip`) | 273 | 265 unique TAC task IDs; **8 zips duplicated** in Root & OHI JOBS |
| Talend jobs (`.item` processes) | 353 | 248 standalone + 80 child + 25 parent orchestrators |
| Parent→child tRunJob links | 80 | All resolve to bundled child jobs by internal ID; 10 nodes carry stale configured labels |
| External context files (`.csv`/`.txt`) | 252 | Runtime DB/table/audit/alert config; **plaintext DB passwords present** |
| Metadata DB connections | 25 | 22 PostgreSQL, 2 SQL Server, 1 Oracle (+2 unlabeled `BeaconSource` items) |
| Custom Java routines | 2 classes, 5 methods | `data_quality` (email/date/mobile validators), `NumberUtils.safeBigDecimal` |
| EPRI Python scripts | 46 | 43 numbered pipeline steps + 3 helper modules (`fbc_paths`, `fbc_secrets`, `network_safe_io`) |
| Total component nodes across all jobs | 16,654 | 56 distinct component types |

**Folder families:** `NIVA_*` TAC staging jobs = 66 (Godseye 40, Beacon 13, Abacus 7, CRM 3, CCM 3, others 3) · `*_dependancy_status_check` = 39 · the rest are the standard ODS loaders.

**Gap summary:** 23 folders have a context file but **no job zip**; 43 jobs (43 folders) have **no external context file** (TAC task-level values not exported); 3 jobs could not be classified (`flexi_transaction`, `group_manual_issuance_b2o`, `renewed_info`).

---

## 2. Job anatomy — the standard skeleton

327 of 353 jobs share the same frame. Traced end-to-end on `claims_deduction_reason_master_maximus` (47 components) as the reference example:

```
tPrejob
 ├─ open source + target connections (failure → message + email)
 ├─ [1] read watermark:  SELECT max(last_load_date) FROM log_db.control_prod WHERE job_name = <this job>
 │        → tJavaRow: if null → use context.load_from_date, incrementalload = false; else true
 ├─ [2] write "started" row → log_db.ods_data_load_status_prod
 ├─ [3] FULL path      : source SQL (all rows)                    → tMap → target INSERT
 │     INCREMENTAL path: source SQL WHERE upd_ts > watermark      → tMap → target INSERT_OR_UPDATE
 │     (chosen by RunIf on context.incrementalload; 218 jobs have this switch)
 ├─ [4] reject flow (77 jobs): duplicate-key / validation rejects → log_db.rejected_records (JSON record + reason)
 ├─ [5] history merge (72 jobs): tPostgresqlRow INSERT…SELECT into *_hist table
 ├─ [6] new watermark: SELECT max(replicationdatetime) FROM target → INSERT into control_prod
 └─ [7] write "finished" row → ods_data_load_status_prod
tLogCatcher (any error) → error_logs + control "failed" + status UPDATE + email   (291 jobs)
tPostjob → close connections
```

tMaps per job: median **3**; but most tMaps only build status/control/error rows — typically 1–2 per job feed the business target.

---

## 3. Source & target connectors

| Connector | Nodes | Jobs | Role |
|---|---:|---:|---|
| tPostgresqlInput | 1,874 | 317 | Source extracts (1,942 custom SQL queries; 93 table-only reads) |
| tPostgresqlOutput | 2,600 | 296 | Target loads (see action mix below) |
| JDBCInput / JDBCConnection | 93 / 24 | 24 | Generic JDBC sources (Abacus, CCM/CRM staging families) |
| tOracleInput / tOracleConnection | 44 / 14 | 14 | Oracle sources (CCD + legacy) |
| tMSSqlInput / tMSSqlOutput | 24 / 10 | 10 / 7 | SQL Server — CRM `PROD_CRM_Spectrum_Sync` (172.23.119.20) |
| tFileInputDelimited / tFileInputExcel | 40 / 12 | 20 / 7 | CSV / Excel inputs |
| tFileOutputDelimited | 21 | 20 | CSV outputs (mostly file-staging feeds) |
| tPostgresqlRow | 106 | 72 | In-DB statements: `INSERT…SELECT` into `*_hist`, TRUNCATE, REFRESH MATERIALIZED VIEW, PL/pgSQL DQ block |
| tWriteJSONField | 108 | 36 | JSON payload construction |

**Target write actions (all engines):** INSERT 1,721 · UPDATE 457 · INSERT_OR_UPDATE 222 · UPDATE_OR_INSERT 181 · DELETE 19 · BulkExec 5 → in Delta terms: mostly append + MERGE; the DELETE surface is tiny.

**Servers:**

| Host | Role |
|---|---|
| 172.23.119.185 | Source datalake (PG): MAXIMUS, PHOENIX, OHI_POLICY, WDMS, INFINITY, CYPHER, godseye, beacon, UNO, AR/LIBRA (Beacon), OTC, CTP, HUMS |
| 172.23.119.186 | ODS target (PG): cur_sales, cur_mdm_master, cur_claims, cur_finance, cur_operations, cur_ohi, cur_presales, cur_aml + log_db |
| 172.23.119.20 | SQL Server — CRM Spectrum Sync (8 jobs write `dbo.*`) |
| 172.23.121.100 / 121.101 | Staging/UAT PG: file_staging, maximus_STG_UAT_100, MDM_MASTER, cur_sales_ODS_UAT, log_db_UAT |
| 172.23.119.37 | Preprod/audit PG (33 connections named PREPROD/audit_Script) |

⚠️ **Hardcoded hosts:** 173 job folders contain components with hardcoded IPs instead of context-driven hosts — 172.23.121.100 (111 folders), 172.23.121.101 (59), 172.23.119.37 (39). ~940 of those nodes are **active**, and most sit on *Repository* connections named `*_STG_UAT_*` / `PREPROD` / `log_db_UAT`. Either these jobs genuinely read UAT environments or the connection labels are stale — **needs verification before migration** (highest-suspicion families: NIVA_GODSEYE_* staging 65 folders, MDM_MASTER 59, dependancy checks 27).

---

## 4. Where the transformation logic lives

Per non-orchestrator job (first match wins):

| Primary transformation type | Jobs | % |
|---|---:|---:|
| Simple extract + load (select/cast/filter only) | 123 | 37.5% |
| tMap lookup joins | 111 | 33.8% |
| All logic inside the source SQL (joins / row_number / union / group by) | 73 | 22.3% |
| Orchestrator (calls child jobs) | 25 | 7.6% |
| Dedupe / aggregate components | 20 | 6.1% |
| Row-level Java logic | 1 | 0.3% |

**tMap profile (1,154 maps):** inputs histogram — 924 maps single-input (pure projection), 230 with 2–18 lookups. Lookups: 635 `UNIQUE_MATCH + LOAD_ONCE`, 5 `ALL_MATCHES`, 1 `ALL_ROWS` — i.e. left-join semantics with first-match dedupe. Join operator: `=` in all 761 cases.

**What the 33,581 tMap output expressions actually are:**

| Kind | Share | Count |
|---|---:|---:|
| Plain passthrough (`row1.col`) | 67.9% | 22,324 |
| Context var / constant / system value (current date, job name, source_system, sequence) | 19.7% | 6,461 |
| Real expression (concatenation, date-string logic, arithmetic) | 11.0% | 3,618 |
| Ternary conditionals | 0.7% | 244 |
| ISNULL → default | 0.5% | 180 |
| String functions (UPCASE/TRIM/LEFT/LEN) | 0.1% | 28 |

Functions used in expressions: `getCurrentDate` (1,605), `ISNULL` (478), `UPCASE` (86), `LEFT` (38), `TRIM` (36), `parseDate` (31), `LEN` (17), `formatDate` (15), `Numeric.sequence` (12), `safeBigDecimal` (6) — **all have native Spark equivalents; zero UDFs needed.**

Source-SQL features (1,942 queries): 784 filter on `last_load_date` (incremental) · 660 use a replication/update timestamp column · 497 contain joins · 277 use `row_number()` · 178 contain UNIONs.

---

## 5. What the Java code actually does

4,518 tJava/tJavaRow/tJavaFlex nodes; code templates collapse 3,914 coded nodes → **143 distinct templates; top-20 cover 89%**:

| Purpose (classified per node) | Share | Nodes |
|---|---:|---:|
| Empty placeholder (Talend's default `String foo = "bar";`) | 47.5% | 2,147 |
| Watermark logic (read `last_load_date`, set `incrementalload`) | 15.0% | 679 |
| Status / error message strings for email (`globalMap.put("message_src", …)`) | 15.0% | 676 |
| Dead locals (error-row variables never used) | 6.4% | 291 |
| Print only ("Starting/Finished Job", banners) | 5.3% | 238 |
| Job init (start time, counter resets) | 3.8% | 170 |
| Job-specific logic | 3.9% | 175 |
| Copy query result into context var | 2.1% | 97 |
| Counter sums (rows inserted/updated/rejected) | 1.0% | 45 |

tJavaRow size: p50 = 197 chars, p90 = 478, max = 670. Constructs used: `formatDate` (495), `equals` (168), `toLowerCase` (167) — all native in Spark (`F.date_format`, `==`, `F.lower`).

**Only ~175 nodes (3.9%) carry logic that needs individual attention during translation.**

---

## 6. Common patterns (→ candidates for `common_functions.py`)

| Pattern | Coverage | Talend implementation |
|---|---:|---|
| Watermark read/default + incremental switch | 218 jobs | control_prod query + tJavaRow + RunIf |
| Job status rows (started/finished/failed) | 295 jobs | tFixedFlowInput → ods_data_load_status_prod (INSERT / INSERT_OR_UPDATE) |
| Control-table watermark write | ~all standard jobs | tFixedFlowInput → control_prod INSERT |
| Error capture + email | 291 / 295 jobs | tLogCatcher → error_logs + control failed + tSendMail |
| Reject flow with JSON record + reason | 77 jobs | tMap reject output → rejected_records; `Numeric.sequence` for rejection_id |
| Dedupe on business keys | 49 jobs | tUniqRow |
| History table merge | 72 jobs | tPostgresqlRow `INSERT…SELECT` into `*_hist` |
| Null/blank DQ report | few jobs | PL/pgSQL `DO $$` block → log_db.null_and_blank_counts |
| Full↔incremental dual query | 218 jobs | two source queries behind RunIf |
| Loop/iterate orchestration | 32 jobs | tLoop (+tSleep 29) over plan/parameter lists |

---

## 7. Orchestration

25 parents call 80 children via tRunJob (`TRANSMIT_WHOLE_CONTEXT=true` in 78/80): Parallel (tParallelize) 39 links · Sequential (OnSubjobOk/ComponentOk) 25 · Conditional (RunIf, e.g. Maximus-vs-Phoenix routing) 14 · Iterative (tFlowToIterate) 2. Two-level hierarchy only — no nested parents, no joblets. Shared/cloned job IDs across folders: 10 (9 from the duplicated zips + qlik_api_call exported twice under different task IDs).

---

## 8. Source systems & Wave-0 classification

Per-job source pipeline (evidence: context `source_system` / `sourcedbmainschema` → literal schemas in SQL → folder name → child names):

| Primary pipeline | Jobs | of which Wave 0 |
|---|---:|---:|
| Maximus | 84 | 84 |
| OHI | 53 | 53 |
| Godseye | 49 | 0 |
| Infinity | 45 | 1 |
| ODS-Internal (control/dependancy) | 27 | 0 |
| ODS-Internal (MV/utility) | 22 | 0 |
| Beacon | 15 | 0 |
| File (Excel) | 13 | 0 |
| Abacus | 7 | 0 |
| WDMS | 7 | 4 |
| UNO 6 · Cypher 5 · CCM 3 · CRM Spectrum 3 · File (CSV/Excel) 3 · Phoenix 3 · Unknown 3 · Stored Procedure 2 · AR 1 · CTP 1 · HUMS 1 | 28 | 3 |
| **Total** | **353** | **145** |

**Wave-0 source combinations (145 jobs):** Maximus+Phoenix 60 · OHI 53 · Maximus only 9 · M+P+WDMS 5 · Phoenix 3 · mixed-with-ODS/File-Staging 12 · dual 7-source jobs 2 · Maximus+File-Staging 1. Source-side usage: Maximus 87, Phoenix 73, OHI 53; 68 jobs read Maximus *and* Phoenix.

⚠️ **INEU does not exist in this export** — 0 of 571 files mention it (nearest string: "INUBE", a Beacon table name + filter value in 2 jobs). Wave-0 scope cannot be finalized until the name is confirmed or its exports are added.

---

## 9. Metadata connections (25)

| Connection | Type | Host | Jobs |
|---|---|---|---:|
| postgre_100 | PostgreSQL | context.targetdbserver | 65 |
| DATALAKE_85_PROD | PostgreSQL | 172.23.119.185 | 35 |
| PREPROD_172.23.119.37 | PostgreSQL | 172.23.119.37 | 33 |
| 100_postgres | PostgreSQL | 172.23.121.100 | 22 |
| 186_postgres / PROD_86 / 186_connection / cur_preprod_sales_ODS_PROD | PostgreSQL | 172.23.119.186 | 22 |
| maximus_STG_PROD / source_maximus_185 / 185Server / 185_postgres | PostgreSQL | 172.23.119.185 | 21 |
| file_staging_STG_UAT / maximus_STG_UAT_100 / UAT_stg_100_file_staging | PostgreSQL | 172.23.121.100 | 13 |
| sql_db_con / CRM | SQL Server | 172.23.119.20 / context.CRM_Server | 7 |
| CCD | Oracle | context.CCD_Server | 3 |
| MDM_MASTER / cur_sales_ODS_UAT / log_db_UAT | PostgreSQL | 172.23.121.101 | 8 |
| db_37 / audit_Script / 37_preprod_postgres | PostgreSQL | 172.23.119.37 | 6 |
| (unlabeled BeaconSource items) | — | — | 2 |

Naming drift for the same servers (185Server vs 185_postgres vs source_maximus_185; 186_connection vs 186_postgres) — standardization recommended.

---

## 10. Repository hygiene findings

| # | Severity | Finding |
|---|---|---|
| 1 | High | INEU pipeline absent from export (see §8) |
| 2 | High | 23 folders: context file but no job zip (portability_master, claims_workflow_sp, partner_master_maximus/phoenix, mv_refresh_script, lead_master_mv, customer_master_cypher, nominee_master_cypher, claims_payment_details, 12 dependancy checks…) |
| 3 | High | 43 jobs without external context file — whole NIVA_ABACUS/BEACON/GODSEYE/CCM/CRM staging families, NBFC_CYPHER, mv_refresh, member_benefit_limit, infinity_app_merged_tbl_function_call(+hourly), ohi_data_load_python_code |
| 4 | Medium | 8 zips byte-identical in Root & OHI JOBS (customer_master_mv + 7 ohi_policy_*); procedure_call_monthly_snap exported twice (task_1965/2017) |
| 5 | Medium | 10 stale tRunJob labels (`claims_payment_maximus_old`, main↔log swaps, `ado_master_*_old`) — resolve correctly by internal ID |
| 6 | Medium | 12 jobs where TAC build version ≠ last Studio-modified version |
| 7 | Medium | 173 job folders with hardcoded UAT/preprod hosts (§3) — verify |
| 8 | Low | Connection naming drift; 2 unlabeled BeaconSource items |
| 9 | Low | v1 inventory issues fixed in v2 (stale summary counts, mangled descriptions, case inconsistencies, constant columns) |
| 10 | Low | `21a_Flexi_Query_check_new.py` has 4 inline credential literals; 14/46 EPRI scripts already use env-based `fbc_secrets` |
| 11 | Info | **Plaintext DB passwords in all 252 context files** + hashed user password in talend.project — vault & rotate |

---

## 11. Talend versions & change activity

| 8.0.1 patch build | Jobs | | Last modified | Jobs |
|---|---:|---|---|---:|
| 20240418 | 16 | | 2026-06 | 16 |
| 20240524 | 28 | | 2026-07 | 13 |
| 20240920 | 89 | | 2026-08 | 17 |
| 20241016 | 24 | | 2026-09 | 26 |
| 20241203 | 12 | | 2026-10 | 17 |
| 20250423 | 34 | | **2026-11** | **29** |
| 20250822 | 77 | | | |
| 20260319–20260925 | 70 | | | |

Created: 2024 → 206 jobs, 2025 → 87, 2026 → 60. The repo is **actively developed** (29 jobs modified in Nov 2026). Studio layout is fragmented: 41 top-level folders (NewJobs 39, Phase_2 33, NIVA 27, month-named release folders…).

---

## 12. EPRI Python pipeline (separate from Talend)

43 numbered scripts (`01_MRR_DATA_IMPORT…34_Travel_1BY_N_Remaining_Days`) + 3 helpers. Stage groups: MHP Processing (8), EMI/Product Adjustments (8), Reconciliation & Final Output (8), Travel (7), Reinsurance & Bill Cycle (6), MRR Ingestion (3), OHI Data Prep (3), IIHA (2), Summary (1). Stack: pandas/pyarrow → Parquet + Excel, PostgreSQL ODS + **Oracle Maximus/Phoenix** (via `fbc_secrets`, env-var credentials), FBC/SAS network shares (`network_safe_io`). Largest: `16_EP_RI_v2.py` (227 KB), `25_EP_Calculation_with_EMI_Adjustment_fbc_v3.py` (230 KB). One REST call (Beacon). These run the **premium-end computation pipeline** and will be translated as Python-to-Python (not PySpark rewrites) with shared `fbc_paths`/`fbc_secrets` kept.

---

## 13. Implications for the Databricks (Delta + S3) translation

1. **One job template covers ~330 of 353 jobs** — the skeleton in §2 becomes common functions (`get_watermark`, `write_load_status`, `write_error_log`, `send_alert`, `apply_changes`, `write_rejects`, `dedupe`, `merge_history`, `reconcile_counts`); jobs become thin, readable flows that mirror the Talend graph section by section.
2. **No UDFs are needed.** 68% of tMap expressions are passthrough, 20% audit constants, and every Talend function used has a native Spark equivalent; the only row-level Java is trivial (≤670 chars, string/date ops).
3. **The real per-job work is PostgreSQL→Spark SQL dialect conversion** of the 1,942 source queries (`::cast`, `||`, `ILIKE`, `DISTINCT ON`, intervals, `to_char`).
4. **Write pattern is Delta-friendly:** append-heavy (INSERT 1,721) + MERGE for the 860 update/upsert targets; only 19 DELETEs.
5. **Audit parity is free:** status/control/error/rejected tables translate 1:1 into `log_db` Delta tables — debugging stays the same experience as today.
6. **Verify before migrating:** hardcoded UAT/preprod hosts (§3) and the 23 missing exports (§10) affect scope.

*Detailed per-job data: see `Talend_Jobs_Inventory_v2.xlsx` — Jobs_Master (353 rows), Wave0_View, Parent_Child, Context_Configs, Connections, EPRI_Scripts, Issues_Log.*
