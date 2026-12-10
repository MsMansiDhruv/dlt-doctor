# Use dlt-doctor from Databricks Genie Code

Genie Code can call dlt-doctor as an MCP tool. It then checks pipeline code with real rules and returns concrete
fixes, instead of guessing.

There are two parts. You can use either on its own.

| Part | What it gives Genie Code | Where it goes |
| :--- | :--- | :--- |
| **MCP server** (`app.yaml`, `requirements.txt`) | The tools: analyze notebooks and pipelines, heal `expect_or_drop`, generate late-data and CDC MERGE SQL | A Databricks App named `mcp-...` |
| **Skill** (`skills/dlt-doctor-review/SKILL.md`) | When and how to use those tools | `/Workspace/.assistant/skills/` or `/Users/<you>/.assistant/skills/` |

Genie Code supports MCP servers and skills in **Agent mode** only.

**Status:** the MCP server was deployed on a Databricks Free Edition workspace, added to Genie Code, and Genie Code
called `analyze_pyspark_source` through it. The skill file has not been tested in Genie Code yet.

## 1. Deploy the MCP server as a Databricks App

Easiest, from a Git repository (no files to copy):

1. In your workspace open **Compute > Apps > Create app > Create a custom app**.
2. Name it `mcp-dlt-doctor` (the name must start with `mcp-`).
3. On the Git step enter `https://github.com/MsMansiDhruv/dlt-doctor`, the branch `main`, and the source path
   `integrations/databricks`. Create the app and wait for it to reach **Running** (about 3 minutes).
4. The endpoint is `https://<app-url>/mcp`, and `https://<app-url>/health` should return `{"status": "ok", ...}`.
   Anyone who calls it needs `CAN USE` on the app.

To use the Databricks CLI instead:
```bash
databricks apps create mcp-dlt-doctor
databricks sync . "/Users/$DATABRICKS_USERNAME/mcp-dlt-doctor"
databricks apps deploy mcp-dlt-doctor --source-code-path "/Workspace/Users/$DATABRICKS_USERNAME/mcp-dlt-doctor"
```

The server has no login of its own. Databricks Apps authenticates callers, so do not expose it any other way.
It runs offline on the text it is given and never reads your tables.

**Redeploying after a new release:** `requirements.txt` installs the package from GitHub. Databricks keeps the old
copy if the version number has not changed, so pin to a commit or a new version when you want an update.

## 2. Connect it to Genie Code

Open Genie Code, then **Customizations > Connectors > Add MCP server**, choose **Custom MCP Server**, pick
`mcp-dlt-doctor`, and save. The first time you open the app URL in a browser, Databricks asks you to authorize the app.
Use a new chat and ask for the tool by name the first time, for example:
"Do not edit anything. Call `analyze_pyspark_source` on this code and tell me the findings."

Genie Code may edit notebooks when it works in Agent mode. Keep it away from notebooks you care about until you trust it.

## 3. Add the skill (optional but recommended)

Upload `skills/dlt-doctor-review/` from **Genie Code > Customizations > Skills > New > Upload**, or copy it to
`/Workspace/.assistant/skills/dlt-doctor-review/SKILL.md` (everyone) or
`/Users/<you>/.assistant/skills/dlt-doctor-review/SKILL.md` (just you).

If you cannot attach the MCP server, use `skills/dlt-doctor-review-cli/` instead. It tells Genie Code to run the installed
`dlt-doctor` package (`%pip install dlt-doctor`, then `dlt-doctor analyze`). It has not been tested in Genie Code.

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
