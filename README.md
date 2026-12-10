# niva_bupa_translator_engine

Translator that turns the Niva Bupa Talend jobs into PySpark for **Databricks** (Delta on S3), orchestrated by **Lakeflow Jobs**.

- Plan and design: [docs/PLAN.md](docs/PLAN.md)
- Repository analysis (counts, patterns, risks): [docs/analysis_README.md](docs/analysis_README.md)
- Current state and next step: [HANDOFF.md](HANDOFF.md) (read this first)
- Working conventions for Claude: [.claude/skills/talend-to-databricks/SKILL.md](.claude/skills/talend-to-databricks/SKILL.md)
- Claude ↔ Gemini task channel: [gemini/PROTOCOL.md](gemini/PROTOCOL.md)

## Folders (siblings of this repo, never committed)

| Path | What |
|---|---|
| `../talend jobs_without_lib.zip` | Original Talend export (contains credentials, do not share) |
| `../talend_repo_clean/` | Credential-free working copy made by `tools/extract_clean_repo.py`; **the only Talend source used from here on** |
| `../translated_databricks_artifacts/` | Generated PySpark + Lakeflow job files, same folder structure as the Talend repo |
| `../translated_databricks_artifacts/common_artifacts/common_functions.py` | Hand-written shared helpers imported by generated jobs |
| `../Talend_Jobs_Inventory_v2.xlsx` | Inventory; `Assignment` sheet tracks per-job progress |

## Rebuild the clean repo

```bash
python -I tools/extract_clean_repo.py "../talend jobs_without_lib.zip" ../talend_repo_clean
```

The script keeps only job designs (`process/`), contexts, routines and connection metadata, redacts every password/token/username, and fails if any secret value seen in the input survives in the output.

## Folders in this repo

| Path | What |
|---|---|
| `tools/` | Extraction and inventory scripts (no LLM) |
| `translator/` | Parser, component writers, expression converter |
| `metadata/` | Generated inventories and catalogues (Gemini/GLM drafts carry an `unverified` header) |
| `golden/` | Hand-verified jobs and expected outputs |
| `gemini/` | Task file, log and outputs for Gemini |
| `config/paths.json` | Locations of the sibling folders |
