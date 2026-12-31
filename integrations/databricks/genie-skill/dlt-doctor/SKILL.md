---
name: dlt-doctor
description: Review Lakeflow / Spark Declarative Pipelines (DLT) and PySpark code for silent data loss, slow patterns and Unity Catalog problems using the dlt-doctor MCP tools. Use before writing, changing or approving pipeline code.
---

# dlt-doctor review

Use the `mcp-dlt-doctor` connector for pipeline code reviews. It is read-only and
checks code statically, so it never touches data or compute.

## When to use it

- You wrote or changed pipeline code (`@dp.table`, `@dlt.table`, `CREATE STREAMING TABLE`, PySpark).
- The user asks to review, audit, optimize or "check" a pipeline.
- Before suggesting `expect_or_drop`, `withColumn` loops, `collect()` or `repartition`.

## Which tool

| Code you have | Tool |
|---|---|
| A Python pipeline in the editor | `analyze_pyspark_source` (pass the full file as `source_code`) |
| SQL pipeline | `analyze_sql_source` |
| A notebook | `analyze_notebook_source` |
| A folder in the server's own working directory | `scan_pipeline_directory` (it cannot read the user's workspace files; paste file contents to the other tools instead) |
| Rows being dropped by expectations | `heal_dlt_source` (returns a diff that routes failing rows to a quarantine table) |
| Late data or CDC merges | `generate_late_data_merge`, `generate_cdc_merge` |
| Cost or small-file questions | `forecast_dbu_cost`, `audit_compaction_debt` |

## How to report results

1. Call the tool first. Do not analyze the code yourself and then compare.
2. Report each finding with its rule id, severity, line number and the code line it quotes.
3. Keep the tool's severity. Do not raise or lower it. DD001 is LOW unless the table is
   listed as regulated; say that, and ask whether the table holds regulated or audit data
   before suggesting a stricter policy.
4. Offer the tool's fix. For `expect_or_drop`, prefer the quarantine pattern from
   `heal_dlt_source` over `expect_or_fail`, because failing stops the whole pipeline.
5. If the tool returns an error, show the exact error text and stop. Do not fall back to your
   own review unless the user says to, and say clearly that dlt-doctor did not run.

## What dlt-doctor does not cover

- It checks code only. It cannot see table contents, run history or cluster settings.
- Unity Catalog migration checks (`UC-001` to `UC-004`) run from the `dlt-doctor uc-migrate`
  command, not from these MCP tools.
- Plan rules (`PLAN-001` to `PLAN-004`) need an explain plan pasted in.

## Do not

- Edit or run the user's code just to review it.
- Present dlt-doctor findings as certain data loss. They are patterns that risk it.
