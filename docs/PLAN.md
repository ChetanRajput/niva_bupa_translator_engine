# Talend to PySpark migration: plan, findings, how to continue

Written 9 Dec 2026 from a planning chat. Everything marked (estimate) is an estimate, not a measurement. Re-check prices and limits before relying on them.

## 1. Goal and constraints

- Migrate the Talend jobs to PySpark and build a reusable skill/tool for it.
- Budget: one Claude Pro subscription (about $20/month). Pro has no API access; the API is a separate pay-per-token product.
- Main fear: running out of Claude usage limits once translation starts.
- Short-term extra: GLM access (glm-5.4 and glm-5.3 flash) for 3 more days, to be used for generating metadata and draft answers (section 8).

## 2. What the uploaded repo contains (measured with scripts, no LLM)

Source: `talend_jobs_without_lib.zip` (214 MB, 571 files).

- **273 Talend jobs**, each an exported job zip (so "about 300" is really 273). 24 other folders hold only context files or scripts.
- `EPRI Codes/`: 46 `.py` files using pandas/polars. They are not Talend jobs and not PySpark; treat as a separate workstream.
- Inside each job zip, the file that matters is `process/<job>.item` (XML design of the job). Ignore the generated `.java` (often 1.5 MB), the `.jar`, the `.screenshot` and the `.settings` indexes.
- **56 distinct component types, 16,654 component nodes.** The repo is Postgres-centric.
- Raw `.item` XML totals about 123M characters (median 343K per job, p90 776K, max 5.5M). That is roughly 40M tokens (estimate, about 3 characters per token). Sending raw jobs to any LLM is not feasible on a $20 plan. Compacting first is mandatory.

### Most common components (jobs using it / total nodes)

| Component | Jobs | Nodes |
|---|---|---|
| tPrejob / tPostjob | 272 | 327 each |
| tPostgresqlConnection / Close | 272 | 960 / 927 |
| tJava | 270 | 3,590 |
| tJavaRow | 269 | 926 |
| tPostgresqlInput | 262 | 1,874 |
| tPostgresqlOutput | 241 | 2,600 |
| tMap | 240 | 1,154 |
| tSendMail | 240 | 1,018 |
| tFixedFlowInput | 240 | 859 |
| tLogCatcher | 236 | 292 |
| tSetGlobalVar | 229 | 509 |
| tDie | 143 | 383 |
| tPostgresqlRow | 56 | 106 |
| tLoop | 32 | 39 |
| tWriteJSONField | 31 | 108 |
| tRunJob | 25 | 80 |
| JDBCInput | 24 | 93 |
| tUniqRow | 18 | 110 |

### How many jobs a translator could fully cover

Support the N most common component types and the number of jobs made only of those types:

| Top N types | Jobs fully covered |
|---|---|
| 20 | 167 (61%) |
| 30 | 233 (85%) |
| 40 | 254 (93%) |
| 50 | 266 (97%) |

### The real logic is small and repetitive

- **tJava:** 3,590 blocks, 2,940 non-empty, only **232 unique** bodies. 1,473 are the placeholder `String foo = "bar";` (likely does nothing). Most of the rest is `globalMap.put`, `System.out.println`, `TalendDate` formatting.
- **tJavaRow:** 926 blocks, only **81 unique**. Typical: the incremental-load `last_load_date` logic and error-message extraction.
- **SQL (tPostgresqlInput/Row):** 1,980 queries, median 375 chars, p90 2,166, max 14,071. 1,494 use `context.` variables (become parameters). Only 23 build SQL by string concatenation.
- **tMap:** 1,154 nodes, about 29 output expressions each, about 659K characters of expressions in total. 230 tMaps have 2 or more inputs (joins). Expression content has NOT been analysed yet.

## 3. Decision: hybrid translator (rules first, LLM only for leftovers)

A rule-based translator is more accurate and repeatable than an LLM for patterns it knows, and costs zero tokens per run. An LLM is better at the unknown cases. So:

1. The translator handles every block it has a rule for.
2. For anything else it writes a **stub that raises an error** (never a silent guess) and records the block in `todo.json`.
3. The LLM fills `todo.json` into `answers.json`.
4. The translator is re-run with `answers.json`; stubs disappear. Repeating patterns get promoted into new rules.

### How the translator is built (not regex-based)

- **Parse:** an XML parser reads each `.item` into an in-memory model of components, settings and connections (arrows).
- **Naming:** fixed rules. Talend flow names are unique per job (`row3`), so `row3` becomes dataframe `df_row3`. Context variables go into one config object; `globalMap` becomes a dictionary.
- **Writers:** one small function/template per component type. No writer means stub.
- **Java expressions (tMap, tJava):** parsed with a Java parser library into a tree, converted piece by piece using a lookup table of known Java/Talend functions to Spark equivalents. An unknown function stubs only that one column, not the whole tMap.
- **Watch for semantic differences** (null handling in string concatenation, tMap join modes, date formats). The sample-data comparison catches these.

### How duplicates are detected

Normalise a block (strip comments, collapse whitespace, replace flow names like `row3` with a placeholder), then hash it. Same hash means same to-do entry; the hash is the ID. Literal strings and column names are never normalised away. When unsure, treat blocks as different.

## 4. The loop (automation)

A `run_cycle` script does one cycle with no tokens:

1. Run the translator on all jobs.
2. Run the stub checker (scans generated files for the stub marker, checks every file compiles, writes `status.json`).
3. Write `todo.json` (unresolved blocks only, capped at about 25 per cycle) and a short log tail.

The LLM reads only `status.json`, `todo.json` and the log tail, never raw XML or whole generated jobs. It then either writes an entry into `answers.json` (one-off) or adds a translator rule (repeating pattern), and the cycle runs again.

- **Proposed stub marker (not yet confirmed):** `# @@STUB:<id>@@`
- **Stop rules:** success when stubs = 0 and syntax errors = 0; hard cap on cycles; stop and ask the human if the stub count does not drop between two cycles.
- **Safety:** commit every cycle to git; keep 5 or so hand-verified "golden" jobs and re-test them after every rule change.
- **Never hand-edit generated files**; the next run overwrites them. Fixes go into `answers.json` or translator rules.
- **"No stubs" is not "correct".** Mark LLM-written answers as unverified until the sample-data comparison passes.

## 5. Verification (cannot be skipped)

Run the original Talend job and the new PySpark job on the same sample data and compare row counts and per-column checksums. This is the only real correctness check.

## 6. Suggested folder layout

```
talend2pyspark/
  README.md
  HANDOFF.md         # updated before every stop or handoff
  translator/        # parser, writers, rules, java-function table
  metadata/          # inventories, function table, snippet catalogue (section 8)
  todo.json          # generated: unresolved blocks
  answers.json       # evolving: block ID to PySpark code (+ status: unverified/verified)
  status.json        # generated by the stub checker
  golden/            # hand-verified jobs + expected outputs
  generated/         # output PySpark jobs (never hand-edited)
  run_cycle.py
```

## 7. Claude usage: what we found

- Claude chat and Claude Code **share one usage pool** (a 5-hour session limit plus a weekly limit). Reviewing in chat does not add capacity.
- Savings come from the design (compaction, rules, de-duplicated to-do), not from which Claude surface you use.
- My judgment (not a published figure): a long automated Claude Code loop probably burns more per step than a few focused chat messages, so start with copy-paste batches in chat and move to Claude Code once the to-do format is stable.
- If `ANTHROPIC_API_KEY` is set on your machine, Claude Code bills the API instead of your subscription. Make sure it is not set.
- Extra capacity options: usage credits on Pro (billed at API rates, opt-in), or a separate vendor such as GLM as a second reviewer.
- **Model roles:** Opus 5.5 for design review and hard tMap/Java cases; Sonnet 5.5 for the extractor, rule-writing and bulk translation.
- **Collaboration:** project sharing by email is Team/Enterprise only; usage is per person and not transferable; a Team plan needs at least 2 seats. Practical alternative: share the git repo, split `todo.json` into batches, each person fills theirs from their own account, merge `answers.json`. Check employer policy first.

### GLM facts (as of Dec 2026, verify)

- GLM-5.4 launched 23 Nov 2026 with no official benchmarks; early testers rate it well for bug-finding but report speed problems, very long reasoning and a gap to Opus 5.5. Treat it as a draft generator and reviewer, not the source of truth.
- Lite plan: 2,000 credits per 5 hours, 10,000 per week. Peak hours (Mon-Fri 14:00-18:00 Singapore time, about 11:30-15:30 IST) reportedly cost more credits; run bulk work outside them.

## 8. Using the 3-day GLM window

**Rule 1: do not spend GLM on anything a script can do.** Inventories and counts come from local Python scripts (free). Use GLM only for generative work, and treat every output as a **draft to verify later**.

Local scripts first (no LLM):
1. Component inventory per job (done once in the chat; re-create as a script).
2. Unique tJava/tJavaRow snippet catalogue with normalised hashes, counts and which jobs use each (about 320 entries).
3. SQL query catalogue (1,980) with context variables used.
4. Context-variable and globalMap key inventory.
5. **Distinct function list across all tMap expressions, with counts** (shows how big the expression translator must be).
6. Compact per-job JSON summaries (components, connections, schemas, expressions) to feed any LLM.

Then GLM, in this priority order:
1. **Draft `answers.json` entries** for the unique tJava/tJavaRow snippets (one batch of about 20 at a time, JSON in, JSON out, with the input/output contract per entry).
2. **Draft the Java/Talend-function to PySpark lookup table** from the distinct function list (item 5 above). Ask for notes on null-handling differences.
3. **Draft component writers/templates** for the top components (connections, Postgres input/output, tMap basics, tSendMail, tLogCatcher, tSetGlobalVar, tDie, tFixedFlowInput).
4. **Second-opinion review** of the translator design and the hardest 5 to 10 snippets or tMaps.
5. Use glm-5.3 flash for the high-volume mechanical items (snippet drafts, function table); glm-5.4 for the hard or review items. I did not verify flash's limits or quality, so check before relying on it.

Before sending anything to GLM (a Chinese vendor): confirm your employer's policy allows it; strip connection strings, hostnames and credentials; **do not send the `context_*_prod.csv/.txt` files** (likely production connection details).

Save every GLM output into `metadata/` with a header noting model, date and "unverified". Later, have Claude Pro review the riskiest entries, then verify with the sample-data comparison.

## 9. How to continue (small steps)

1. Create the git repo with the layout in section 6; set the stub marker.
2. Write the extractor: one `.item` to compact JSON. Pilot on one small job (one tMap, a few tJava blocks) and check it by eye.
3. Generate the inventories in section 8 (local scripts).
4. Pick about 5 golden jobs (small, medium, one with joins, one with tRunJob, one heavy in tJava).
5. Build the translator skeleton plus writers for the top components; stub everything else.
6. Build the stub checker and `run_cycle.py`.
7. Fill `todo.json` (GLM drafts now, Claude Pro review later); re-run until stubs reach 0.
8. Build the sample-data comparison harness; verify golden jobs first, then the rest.
9. Scale to all 273 jobs; promote repeated answers into rules.

## 10. Open questions

- Target platform and runtime for the PySpark jobs (not discussed), and how Postgres reads should work there.
- How tSendMail, tLogCatcher and tDie should map in the new environment (alerting, logging, failure handling).
- Parent/child job dependencies (tRunJob in 25 jobs), loops (tLoop) and parallel components.
- Where secrets will live instead of the Talend context files.
- Actual tMap expression complexity and null/date semantics (not yet analysed).
- Whether the 24 folders without job zips (scripts, context files) need migration too.

## 11. Handing off to another account or person

Neither a chat nor a usage limit transfers between accounts. State lives in files, so a new chat on any account can continue from the repo.

**When you hit your limit (or want a friend to take over):**
1. Update `HANDOFF.md` (template in the repo root) before stopping: last step finished, next step, open problems, decisions made.
2. Commit and push the repo (never include `context_*_prod` files or credentials).
3. The other person clones the repo and opens a fresh chat in **their own** Pro account.
4. They paste the starting prompt from section 12 and attach or point to `README.md` and `HANDOFF.md`.
5. Nothing else is needed: `todo.json`, `answers.json`, `status.json` and the translator code carry the state.

**Splitting work between two people:** split `todo.json` into batches, each person fills their batch from their own account, then merge the `answers.json` files in git (IDs are hashes, so merges rarely conflict).

**Rules:**
- Each person spends their own usage limits; never share one login. Team plan seats are for one named individual, and the same spirit applies to Pro.
- Check employer policy before sharing the code with personal accounts.
- If the limit is a 5-hour session limit, waiting for the reset may be easier than handing off. The weekly limit is the real cap.

## 12. Starting prompt for the next chat

Paste this to continue in a new Claude Pro chat:

> I'm migrating 273 Talend jobs (Postgres-centric) to PySpark using a hybrid approach: a rule-based translator that stubs unknown blocks and writes todo.json, an LLM that fills answers.json, and a loop with a stub checker. I have the README with findings and the plan, and HANDOFF.md with the current state. Read HANDOFF.md first and continue from its "Next step". If HANDOFF.md is empty, start with step 2 of "How to continue": write the extractor for one small job. I prefer one small step at a time.
