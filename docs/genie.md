# Use dlt-doctor with Databricks Genie Code

Genie Code can call dlt-doctor as an MCP tool. It then checks pipeline code with real rules and returns concrete
fixes, instead of guessing.

There are two parts. You can use either on its own.

| Part | What it gives Genie Code | Where it goes |
| :--- | :--- | :--- |
| **MCP server** (`app.yaml`, `requirements.txt`) | The tools: analyze notebooks and pipelines, heal `expect_or_drop`, generate late-data and CDC MERGE SQL | A Databricks App named `mcp-...` |
| **Skill** (`skills/dlt-doctor-review/SKILL.md`) | When and how to use those tools | `/Workspace/.assistant/skills/` or `/Users/<you>/.assistant/skills/` |

Genie Code supports MCP servers and skills in **Agent mode** only.

## 1. Deploy the MCP server as a Databricks App

1. Copy `app.yaml` and `requirements.txt` from this folder to a workspace folder, for example
   `/Workspace/Users/<you>/mcp-dlt-doctor/`.
2. In your workspace open **Compute > Apps > Create app**, name it `mcp-dlt-doctor` (the name must start with `mcp-`),
   and deploy from that folder. With the Databricks CLI:
   ```bash
   databricks apps create mcp-dlt-doctor
   databricks sync . "/Users/$DATABRICKS_USERNAME/mcp-dlt-doctor"
   databricks apps deploy mcp-dlt-doctor --source-code-path "/Workspace/Users/$DATABRICKS_USERNAME/mcp-dlt-doctor"
   ```
3. The endpoint is `https://<app-url>/mcp`. Anyone who calls it needs `CAN USE` on the app.

The server has no login of its own. Databricks Apps authenticates callers, so do not expose it any other way.
It runs offline on the text it is given and never reads your tables.

## 2. Connect it to Genie Code

Open Genie Code, then **Settings > MCP Servers > Add Server > Databricks App**, and pick `mcp-dlt-doctor`.

## 3. Add the skill (optional but recommended)

Upload `skills/dlt-doctor-review/` from **Genie Code > Customizations > Skills > New > Upload**, or copy it to
`/Workspace/.assistant/skills/dlt-doctor-review/SKILL.md` (everyone) or
`/Users/<you>/.assistant/skills/dlt-doctor-review/SKILL.md` (just you).

## Try it

- "Review this notebook with dlt-doctor and fix anything critical."
- "This table silently loses rows with `expect_or_drop`. Show me the quarantine version."
- "Late data arrived for 1-7 March in `main.sales.orders`. Generate the bounded MERGE."
- "My CDC MERGE fails with multiple source rows matched. Fix it."

## Tools

| Tool | Use |
| :--- | :--- |
| `analyze_notebook_source` | Findings for a Databricks source notebook, with `Cell N, line M` locations |
| `analyze_pyspark_source` | Findings for a `.py` pipeline |
| `analyze_sql_source` | Findings for SQL / DLT SQL |
| `heal_dlt_source` | Rewrite `expect_or_drop` tables to route failing rows to quarantine; returns a diff |
| `generate_late_data_merge` | Bounded, partition-pruned MERGE for late-arriving data |
| `generate_cdc_merge` | Deduplicating MERGE for CDC micro-batches |
| `forecast_dbu_cost`, `audit_compaction_debt` | Cost forecast and small-file report from numbers you supply |
| `scan_pipeline_directory` | Scan a directory on the machine running the server (not your workspace) |

## Run locally instead

```bash
pip install dlt-doctor
dlt-doctor mcp --transport http --port 8000   # http://127.0.0.1:8000/mcp
```
