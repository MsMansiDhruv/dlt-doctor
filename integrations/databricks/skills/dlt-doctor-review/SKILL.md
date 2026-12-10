---
name: dlt-doctor-review
description: Review and fix Databricks pipeline code (DLT / Lakeflow, PySpark notebooks, late-data MERGE, CDC) using the dlt-doctor MCP tools. Use when writing, reviewing or debugging pipeline code, notebooks that use expect_or_drop, Python UDFs, repeated actions, or MERGE failures.
---

# dlt-doctor review

Use the `dlt-doctor` MCP server (tools named `analyze_*`, `heal_dlt_source`, `generate_*`) before you
hand back pipeline code. If the server is not available, say so and review by hand; do not pretend a check ran.

## When to run

- You are about to write or change a DLT / Lakeflow pipeline, a PySpark job or a notebook.
- The user asks for a review, a performance check or help with a MERGE error.

## Steps

1. **Check the code.**
   - Notebook text (`# Databricks notebook source`): call `analyze_notebook_source`.
   - A `.py` pipeline file: call `analyze_pyspark_source`.
   - SQL or DLT SQL: call `analyze_sql_source`.
2. **Report findings by severity.** Quote the rule ID (for example `PYSPARK-001`) and the line or cell.
   Do not claim a specific speedup. Measured results are in the dlt-doctor benchmark docs and vary with data size.
3. **Fix only what the user asked for.**
   - `DD001` (`expect_or_drop` drops rows silently): call `heal_dlt_source`, show the `diff`, and apply it only
     after the user agrees. If `can_heal` is false, explain the `reason`. Do not write your own rewrite.
   - Late-arriving data: call `generate_late_data_merge` with the table names, first affected date and window.
   - `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`: call `generate_cdc_merge`.
4. **Run the tests again.** After any rewrite, re-run `analyze_*` on the new code and confirm the finding is gone.

## Rules of thumb

- Treat `PYSPARK-001` (Python UDF), `PYSPARK-006` (cross join) and `DD002`/`DD004` (broken expectations) as the ones to fix first.
- `DD001` is `LOW` unless the table matches the regulated-table patterns. Raise it for tables that hold regulated or audited data.
- The tools run offline on the text you give them. They do not read the workspace and cannot see table sizes, so
  compaction and skew advice needs real numbers from the user.
