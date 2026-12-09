# Headless Talend build

Builds Talend jobs with the local Talend Open Studio 8.0.1, with no GUI clicks. The output is the same zip you get from
right-click → *Build Job* (launcher `.bat`/`.sh`, job jars, child jobs, libraries). It is the Talend side of the
side-by-side comparison with our PySpark output.

```bash
python tools/talend_headless/talend_build.py --import ../talend_repo_clean/claims_payment --jobs claims_payment
```

- `--import <folder>`: an exported job folder from `talend_repo_clean` (repeatable). Imported items stay in the
  private workspace, so later runs can build them without importing again.
- `--jobs a,b`: job labels to build. Children of a tRunJob are built into the parent's zip.
- Output: `%USERPROFILE%\nbt\out\<job>_<version>.zip`. The full log is in `%USERPROFILE%\nbt\last_run.log`; lines
  starting with `[headless]` are ours. The exit code is 0 only if every job built.
- Takes about 1 minute for login and code-generator start-up, then roughly 30 seconds to 2 minutes per job.

## How it works

- `src/nb/talend/headless/BuildApp.java` is a small Eclipse application (`nb.talend.headless.build`). It calls the
  same Talend classes the GUI uses:
  1. log on to `LOCAL_PROJECT`;
  2. start a workbench that never opens a window (Build Job needs one);
  3. initialise the code-generation templates;
  4. import the items;
  5. call `BuildJobManager.buildJob`.
- `talend_build.py` compiles that application against Studio's own jars with Java 11 from `.conda_talend`. It then
  launches Studio's runtime with a **private configuration and workspace** in `%USERPROFILE%\nbt`.
  - Studio's own install, configuration and workspace are only read. Studio itself is never modified.
  - The Maven repository is shared through a junction.
  - The short `nbt` path is deliberate: Talend workspaces exceed Windows MAX_PATH under the repo path.
- Your Studio GUI can stay open while this runs.

## Fixes applied while staging an import (`stage_import`)

1. **Missing project file.** The import requires a `talend.project` file, which the clean extract left out. The
   local project's file is copied in. Its migrations are already complete, so Studio doesn't try to migrate items
   that came from a newer 8.0.1 patch.
2. **Redacted secrets.** `@@REDACTED@@` becomes the Java string `"redacted"`. Without this the generated code
   doesn't compile. Local runs supply their own credentials through context parameters.
3. **Stale tRunJob child labels** (e.g. `claims_payment_phoenix_old`). The label is reset from the child's id, as
   the GUI does when a job is opened.

After import, `BuildApp` also fills in tRunJob child ids. Import leaves them blank for these exports, which makes
code generation fail with "child cannot be resolved to a type".

## Known limits

- **Version mismatch.** The jobs were made with Talend Data Services Platform 8.0.1 (patches up to 2025-08), and
  this Studio is Open Studio 8.0.1 (2021-11). All 5 golden jobs build. A job that uses a component or option only
  the commercial or newer product has will fail to compile; that shows up as `BUILD FAILED` in the log.
- Run built jobs only through `local_talend.run_job` (below); never with their own `.bat`.

## Running built jobs locally (`local_talend.py`): dummies only

Three layers of protection keep a built job off real servers and real mailboxes:

1. **Context.** `local_context` builds the job's context file. Schema and table names stay real, so the SQL matches
   what the translator produced. Every host, port, database, user, password, key and email key is replaced by a local
   dummy:
   - database `localhost:54329/nbtest`, user `nbtest`;
   - email `talend-local@dummy.invalid`.

   It refuses to write the file if any value still looks like a real IP, URL, host or email address.
2. **Mail.** At import, every tSendMail node is pointed at `localhost:2525`, the dummy SMTP server `smtp_sink.py`.
   Its SSL/STARTTLS options are turned off. The dummy accepts any message, delivers nothing, and saves each one as a
   `.eml` file.
3. **Network guard.** The job JVM runs under `guard/nb/guard/LocalOnlySecurityManager`. Every connection or DNS
   lookup that isn't loopback is refused and logged. The one exception is a lookup (never a connection) of this PC's
   own name, which JavaMail does for its SMTP greeting.
   - The self-test checks that 8.8.8.8, `mail.nivabupa.com` and this PC by name are all blocked.
   - It runs before every job, and a job won't start if it fails.
   - Any blocked attempt fails the side-by-side test.

Postgres 16 comes from `.conda_talend`. Its data lives in `%USERPROFILE%/nbt/pgdata`, it listens on 127.0.0.1:54329
only, it uses trust auth, and its time zone is Asia/Kolkata. `ensure_pg()` initialises and starts it when needed.

## Side-by-side tests (`tests/test_side_by_side.py`)

The test puts the same input rows into local Postgres (for Talend) and local Delta (for our notebook), runs both, and
compares the output tables:
- values are compared as text;
- timestamps written "now" by the job count as equal;
- run-id columns (`pid`, `root_pid`, `father_pid`) are compared only by how they relate, because each side generates
  its own random ids.

Reference job `claims_deduction_reason_master_maximus`, verified 2026-12-09:
- **Full load:** target, control and status tables identical.
- **Incremental (MERGE):** target, control and status tables identical.
- **Failure path:**
  - same error_logs row and same failed control row;
  - both sides send one failure mail, and Talend's lands in the dummy server addressed only to the dummy.

```bash
conda run -p .conda python -m pytest tests/test_side_by_side.py -q
```

## Golden jobs 2–5 (`tests/test_side_by_side_golden.py`, harness `tests/sbs_harness.py`)

Source data for these jobs is generated from each job's own SQL by `synth.py`:
- **Tables and columns:** found by following every column through CTEs, subqueries and `SELECT *`.
- **Types:** inferred from the Talend schema, column names, comparisons, `SUM`/`AVG` and casts.
- **Values:** join keys share values across tables, filter literals are used as values, and the last row
  deliberately misses every filter.

The same rows go into Postgres and into Delta (under the Unity Catalog names our SQL uses). A job can override
types or values where the inference falls short.

Result (2026-12-10): **all 5 golden jobs match real Talend.** Every table they write is identical, compared as for
job 1.

| Job | What was compared |
|---|---|
| 2 `claims_payment` (+ maximus, phoenix) | parent runs both children; target, control and status identical, including child run-id lineage |
| 3 `member_benefit_premium` | one dynamic query per parameter; 6 target rows; NULL in a `CONCAT` argument handled like Postgres |
| 4 `ohi_login_data` | 7 queries (main one joins about 20 OHI tables) on 31 generated tables; target and logs identical |
| 5 `agent_hierarchy_dependancy_status_check` | dependency ready on the first poll; both exit cleanly |

**Translator and runtime fixes these runs found:**
1. **Read types.** Reads now give each column its Talend schema type (`talend_schema`). A source date read into a
   String field arrives as text, as Talend's JDBC read does. Before this, writing it into a string column failed.
2. **Write types.** `write_delta` casts the flow to the target table's column types, as Postgres does for Talend's
   inserts. Example: a `decimal(20,0)` SUM written into a `decimal(38,10)` column.
3. **Child job run ids.** A child started by tRunJob now gets its own `pid`; `root_pid` is the root job's id and
   `father_pid` is the parent's. Before this, all three were the same new id, which broke parent–child lineage in
   the control and status tables.

**Findings that need no code change:**
- **Null watermark.** With no previous successful run, Talend writes the text "null" into SQL built from
  `last_load_date`, and Postgres rejects it. The tests seed a previous run, as production always has one.
- **Decimal rendering.** Talend renders a decimal by the scale stored in Postgres (`100` in an unconstrained
  `numeric` column, `100.0000000000` in `numeric(38,10)`). Our output follows the Delta column's scale. Text built
  from decimals therefore matches only if the migrated Delta column keeps the Postgres scale.
- **Not covered here.** Job 3's reject path isn't exercised, because Postgres `CONCAT` can't produce a NULL policy
  number; the unit test covers it. Job 5's "never ready" path isn't run either, because it sleeps 900 s per poll.

**Time per job:**

| Phase | Time |
|---|---|
| Talend run | about 1 s |
| Setup | 15–50 s |
| Our notebook on local Spark | 75–135 s |
| Compare | about 10 s |

The local Spark time is fixed per-operation overhead, not data volume.
