# Benchmarks

Everything on this page comes from one reproducible notebook:
[`benchmarks/databricks/bench_databricks.py`](https://github.com/MsMansiDhruv/dlt-doctor/blob/main/benchmarks/databricks/bench_databricks.py).
Raw results are in [`benchmarks/databricks/results/`](https://github.com/MsMansiDhruv/dlt-doctor/tree/main/benchmarks/databricks/results).

## How these were measured

| Item | Value |
| :--- | :--- |
| Platform | Databricks Free Edition, serverless notebook compute (Spark 4.2.0) |
| dlt-doctor | 0.6.1 from PyPI |
| Data | 20M deterministic rows, 365 daily partitions (about 48 MB on disk) |
| Method | 1 warm-up run, then the median of 3 runs. All runs are in the raw file. |
| Run date | 2026-12-10 |

**Limits of this data.** It is a single run on small serverless compute, with a small dataset and timings of
seconds or less. Treat the ratios as indicative, not as production figures. Cluster size, node type and
adaptive-execution settings are not exposed on serverless, so they are not recorded. Where the tool only
recommends a rewrite (UDF, salting), the rewrite was written by hand and is labelled `hand_written`.
Where the tool generates the SQL (late-data MERGE, OPTIMIZE), the tool's own output was run.

## Results

| Scenario | Before | After | Result |
| :--- | :--- | :--- | :--- |
| **Python UDF vs native expressions** (`PYSPARK-001`) | 13.18 s | 0.55 s | **23.9x faster** |
| **Late-data MERGE, bounded vs unbounded** (`dlt-doctor replay`/restate) | 4.88 s | 4.18 s | **1.17x faster.** Both rewrote the same 7 files, and scan time was the same (about 1.1 s). |
| **Small files, 1,500 files vs after `OPTIMIZE`** (`COMPACT-001`) | 0.69 s, 1,500 files | 0.51 s, 2 files | **1.36x faster** on a small table |
| **Skewed join, plain vs 16-way salting** | 0.44 s | 0.56 s | **Salting was slower.** Serverless already handled this skew. |
| **Row accounting, `expect_or_drop` vs dual-route quarantine** | 400,000 rows dropped with no trace | 400,000 rows quarantined, 0 unaccounted | Correctness result, not a speed result |
| **CDC micro-batch with duplicate keys** | Naive MERGE raised `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | Deduplicated MERGE updated 500 rows | Correctness result, not a speed result |

## What this means

- **Strongest result:** replacing Python UDFs with native expressions. The gain is large and does not depend on cluster size.
- **Late-data MERGE:** Delta already rewrites only the files that contain matching rows, so an unbounded MERGE is
  not a full-table reload. The bounded MERGE helped modestly here. The benefit grows with table size and with
  how many files an unbounded predicate would otherwise have to scan, so measure it on your own tables.
- **Compaction and skew:** gains depend heavily on table size and runtime. On this small table, compaction helped a
  little and salting did not help at all. Run the notebook on your own data before relying on either.
- **Quarantine and CDC dedup** are about not losing or crashing on rows, and the run confirms the behaviour.

## Run it yourself

1. Import `benchmarks/databricks/bench_databricks.py` into a Databricks workspace (Free Edition works).
2. Attach serverless compute and run all cells. Defaults: catalog `workspace`, schema `dlt_doctor_bench`, 20M rows, 3 runs.
3. Raw JSON is printed at the end and saved to the `results` table in that schema.

## Local analyzer speed

Static analysis speed (no cluster) is measured by `benchmarks/run_benchmarks.py`; see the README for the latest numbers.
