# Golden jobs

Hand-checked jobs that prove the translator on real Talend designs. Each one gets an end-to-end test
(like `tests/test_reference_job.py`) and, later, a comparison with real Talend output on the same sample data
(row counts + per-column checksums, README §5). Re-run their tests after every translator rule change.

Chosen 2026-12-09: all are stub-free, together they cover the standard skeleton and every new writer,
and 4 of 5 are Wave 0.

| # | Job (folder) | Wave | Why it is golden | Test |
|---|---|---|---|---|
| 1 | `claims_deduction_reason_master_maximus` | 0 | Reference job (analysis §2): standard skeleton used by ~330 jobs. Watermark, full vs incremental RunIf, INSERT and INSERT_OR_UPDATE (MERGE), status/control/error rows, tLogCatcher + mail | done: `tests/test_reference_job.py` (full → incremental, failure path); **matches real Talend**: `tests/test_side_by_side.py` |
| 2 | `claims_payment` (parent) + `claims_payment_maximus`, `claims_payment_phoenix` (children) | 0 | Orchestration: tRunJob parent with stale `_old` child labels resolved by id; Maximus + Phoenix pair (68 jobs read both) | `tests/test_golden_jobs.py::test_g2_*`: parent runs both children in order; 2 success control rows; target rows written |
| 3 | `member_benefit_premium` | 0 | tWriteJSONField reject payload, tFlowToIterate loop, tHashOutput/tHashInput, tRowGenerator, reject flow to rejected_records | `test_g3_*`: one dynamic query per parameter; row without POLICY_NUMBER → JSON reject row; success status |
| 4 | `ohi_login_data` | 0 | Join-heavy tMap (5 lookups: UNIQUE_MATCH dedupe, left/inner joins) on the OHI pipeline (53 jobs) | `test_g4_*`: 3 main rows stay 3 with duplicate lookup keys; lookup values arrive; success status |
| 5 | `agent_hierarchy_dependancy_status_check` | – | tLoop polling a control table + RunIf + System.exit(0): the pattern of the 39 `*_dependancy_status_check` jobs | `test_g5_*`: exits cleanly on the 3rd poll; fails via tDie after 21 polls |

Backup candidate: `policy_benefit_limit_login` (Wave 0; tAggregateRow, tUnite, tFilterRow, tLoop) once its 3 SQL stubs are answered.

**All 5 match real Talend** on generated data: `tests/test_side_by_side.py` (job 1) and `tests/test_side_by_side_golden.py` (jobs 2-5); see tools/talend_headless/README.md.

## How the golden tests run (`tests/golden_harness.py`)

Source reads are faked: every converted query must pass Spark's own SQL parser, and the test supplies the rows
(in the reading node's Talend schema). Everything after the read runs for real (tMap, loops, JSON, hash,
child jobs, Delta writes to local tables). So these tests prove the job logic, not the source SQL's results.
That comes with the comparison against real Talend output on sample data (README §5).
