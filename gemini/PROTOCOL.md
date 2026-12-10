# Claude ↔ Gemini task protocol

Claude (Claude Code) assigns tasks; Gemini (Antigravity) performs them. The human only says "Gemini, read `niva_bupa_translator_engine/gemini/TASK.md` and do the task".

## Files

| File | Who writes | Purpose |
|---|---|---|
| `gemini/PROTOCOL.md` | Claude | These rules (read once per session) |
| `gemini/TASK.md` | Claude creates, Gemini updates only the `STATUS` and `RESULT` blocks | Exactly one task at a time |
| `gemini/TASK_LOG.md` | Claude | One line per finished task: accepted / rejected |
| `gemini/out/<TASK-ID>/` | Gemini | All outputs of that task, unless the task names another path |

## Status values (first lines of TASK.md)

```
TASK-ID: TASK-001
STATUS: ASSIGNED        # Claude sets this
```

- `ASSIGNED`: Gemini may start. Gemini sets `IN_PROGRESS` when it starts.
- `DONE`: Gemini finished and filled `RESULT`. Claude verifies.
- `BLOCKED`: Gemini cannot continue; it writes the reason and question in `RESULT`.
- `ACCEPTED` / `REJECTED`: Claude's verdict (rejected tasks get a reason and a new TASK-ID for the redo).

If `STATUS` is anything except `ASSIGNED` or `IN_PROGRESS`, Gemini does nothing and tells the human: "No open task."

## Rules for Gemini

1. Do only what TASK.md asks. Write only to the paths it names. Do not edit any other file in the repo (especially not `HANDOFF.md`, `.claude/`, `translator/`, or anything in `../translated_databricks_artifacts/`).
2. Read Talend sources only from `../talend_repo_clean/` (credential-free). Never open `../talend jobs*.zip`.
3. Scripts: Python 3.12, standard library only unless the task allows a package, runnable as `python -I <script>` from the repo root, paths read from `config/paths.json`.
4. Every generated data file starts with (or contains, for JSON, a top-level `"_meta"`) the following: `generated_by: gemini`, the date, the task ID, and `status: unverified`.
5. Run the task's acceptance check yourself before setting `DONE`, and paste its output in `RESULT`.
6. When unsure, do not guess. Say so in `RESULT` (list the doubtful items) or set `BLOCKED`.
7. Keep `RESULT` short: what was produced (paths), the acceptance-check output, and doubts. No long explanations.
