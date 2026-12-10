# The Story

Every data engineer working on Databricks knows the exact feeling:

It is 2 AM. Your streaming pipeline crashes with:
```text
DeltaAnalysisException: Cannot perform Merge as multiple source rows matched
```

Or worse: native Delta Live Tables `expect_or_drop` silently dropped regulatory transactions, and nobody noticed until compliance audit season.

You spin up an interactive compute cluster to debug, burning expensive DBUs while waiting 4 minutes for workers to allocate, only to discover that someone chained 8 `.withColumn()` calls and wrote a row-level Python `@udf` that disabled Catalyst Whole-Stage CodeGen and created massive JVM-to-Python socket serialization.

Runtime observability tools such as Monte Carlo or Anomalo watch data after it lands; `dlt-doctor` checks the code before it runs. They solve different problems and work well together.

---

## What dlt-doctor does

`dlt-doctor` shifts quality and optimization left:

- **Pre-Flight Static Auditing**: Parses the Python Catalyst AST in under 50 milliseconds locally or inside GitHub Actions before pull requests merge.
- **Dual-Routing Quarantine**: Routes compliant rows to Silver and quarantined records to a dead-letter Delta table with automated violation metadata.
- **Surgical Restatement**: Restates only the affected partitions for late-arriving data instead of reloading the whole table.
- **Free and Open Source**: Apache 2.0 licensed, single `pip install` footprint, zero telemetry daemons, zero external VPC peering.
