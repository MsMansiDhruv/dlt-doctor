# Validation on public Databricks repositories (2026-12-10)

`dlt-doctor analyze --format json` was run on two public Databricks example repositories, shallow-cloned at
their default branches on 2026-12-10. This is a sanity check on real code, not a precision/recall study:
findings were spot-checked by hand, not exhaustively labelled.

| Repository | Files scanned | Flagged files | Findings (before fix) |
| :--- | ---: | ---: | :--- |
| `databricks/delta-live-tables-notebooks` | 68 | 27 | DD001 28, SYNTAX-001 9, PYSPARK-005 6, PYSPARK-002 5, UC-001 2, PYSPARK-004 2, PYSPARK-001 2, DD003 1 |
| `databricks/bundle-examples` | 180 | 6 | PYSPARK-001 16, PYSPARK-002 12, PLAN-001 1, PYSPARK-004 1 |

## What the spot-check found

- **`SYNTAX-001`: 8 of 9 hits were false positives.** Databricks `.py` notebook cells containing IPython shell
  escapes such as `!pip install faker` were parsed as plain Python. Fixed in `notebook.py`; the same repository
  now reports 1 `SYNTAX-001`, which is genuine (`del = 400` assigns to a keyword).
- **`PYSPARK-001`: 18 of 18 were real `udf(...)` calls** (16 in four near-identical monitoring-sink files).
- **`PYSPARK-005`:** the one hit I traced (two actions on one DataFrame in a demo notebook) was correct.
- **`DD001`** is a policy rule (`expect_or_drop` drops rows without persisting them). All 28 hits are uses of
  `expect_or_drop`, so it is accurate but noisy on demo code.

## Not covered

Only two repositories; no recall measurement; no labelled precision for `DD001`, `PYSPARK-002` or `PYSPARK-004`.
