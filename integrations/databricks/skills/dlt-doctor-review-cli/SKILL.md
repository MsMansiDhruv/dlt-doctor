---
name: dlt-doctor-review-cli
description: Review Databricks pipeline code (DLT / Lakeflow, PySpark notebooks) with the dlt-doctor package before handing it back. Use when writing, reviewing or debugging pipeline code, notebooks with Python UDFs, repeated actions, expect_or_drop, or MERGE problems.
---

# dlt-doctor review (no MCP server needed)

This version runs the `dlt-doctor` Python package directly. Use it when the `dlt-doctor` MCP server is not attached.

## Steps

1. **Install once per session.** In a notebook cell: `%pip install -q dlt-doctor` (then restart Python if asked).
2. **Check the code.** Save the code or notebook to a file (a `.py` or `.ipynb` or the notebook's exported source), then run:
   `dlt-doctor analyze <path>`
   Run `dlt-doctor analyze --help` first if you need output-format flags.
3. **Report findings by severity.** Quote the rule ID (for example `PYSPARK-001`) and the line. Do not claim a speedup;
   the benchmark numbers depend on data size.
4. **Fix only what the user asked for.**
   - `DD001` (`expect_or_drop` drops rows silently): run `dlt-doctor heal <path>`, show the diff, apply it only after the user agrees.
   - Late-arriving data: `dlt-doctor restate --help`. Duplicate-key MERGE failures: `dlt-doctor cdc --help`.
5. **Re-run `dlt-doctor analyze`** on the changed code and confirm the finding is gone.

## Honest limits

- The tool reads code text only. It cannot see table sizes, so compaction and skew advice needs real numbers from the user.
- If a command fails, say so; never pretend a check ran.
