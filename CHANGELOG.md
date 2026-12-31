# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.5] - 2026-12-31

### Added
- MCP tool `audit_unity_catalog_migration` (UC-001 to UC-004) so Genie Code and other MCP clients can run the Unity Catalog checks that were CLI-only.

### Fixed
- `checkpoint` no longer reports "HEALTHY, latest batch 100" for paths it could not read. A missing path now exits with an error, and an empty directory or remote URI is reported as `UNVERIFIED` with an unknown batch id.
- `analyze` and other commands no longer print a Python traceback for a file that is not valid UTF-8; they print a one-line error and exit 2.
- `uc-migrate` rule IDs now match `dlt-doctor rules` (UC-001 mounts and raw storage, UC-002 Hive/two-tier tables, UC-003 local paths, UC-004 `dbutils.fs.mount`). It now also finds `/dbfs/mnt/...` paths, `/Workspace/` and `/tmp/` paths, `dbutils.fs.mount()` calls and explicit `hive_metastore.` references.
- Numeric options (`--retention`, `--rows`, `--files-per-hour`, `--hours`, ...) reject zero or negative values with a clear message.
- MCP tools return `Missing required argument(s): ...` instead of a bare key name.
- MCP `scan_pipeline_directory` over HTTP only reads inside the server's working directory (or the folders in `DLT_DOCTOR_SCAN_ROOTS`), and per-file results use paths relative to the scanned folder, so same-named files are told apart.

## [0.6.4] - 2026-12-31

### Changed
- `regulated_tables` is now empty by default. DD001 was HIGH for any table whose name contained `orders`, `customers`, `txn` or `finance`; it is now LOW until you list your regulated tables in config or add `# dlt-doctor: regulated`.
- DD001 findings show the real `expect_or_drop` line instead of the rule name.
- Text reports (`analyze`, directory scans, the GitHub Action summary) now print the offending line of code.


## [0.6.3] - 2026-12-16

### Fixed
- Project URLs in `pyproject.toml` (Homepage, Repository, Issues, Documentation, Changelog) and `CONTRIBUTING.md` pointed at the wrong GitHub owner; they now point to `MsMansiDhruv/dlt-doctor`.
- `PYSPARK-005` (repeated actions without caching) now uses the Python AST and counts actions per DataFrame variable and function scope. Previously it counted matching text across the whole file, needed 3 or more actions, and was silenced by any `.cache()` anywhere in the file. It now also covers `.first()`, `.head()` and `.toPandas()`, and reports the DataFrame name and line.
- `SYNTAX-001` false positives on Databricks `.py` notebook cells containing IPython shell escapes such as `!pip install` (8 of 9 hits on `databricks/delta-live-tables-notebooks`).
- Notebook parsing: non-Python cells (`%sh`, `%scala`, `%r`, unknown `%%` cell magics, and cells in Scala/SQL/R notebooks) are skipped instead of parsed as Python; indented `%pip` lines inside `if`/`else` blocks no longer break the block; inline `x = ! cmd` shell captures are handled.
- `PYSPARK-005` no longer treats `F.count()` (`pyspark.sql.functions`) as a DataFrame action.
- Source files in UTF-16 or legacy single-byte encodings are read instead of failing with a parse error; a file that still cannot be read is reported at LOW severity, not CRITICAL.

### Changed
- PYSPARK-002 now fires on `withColumn` chains of 10 or more (MEDIUM; 30 or more is HIGH) and on `withColumn` inside a loop. Chains of 4 to 9 are normal and no longer flagged.
- PYSPARK-004 (`repartition`) is now INFO, and no longer claims `coalesce` is always faster.
- UC-001 no longer fires on `/mnt/` or `dbfs:/` text inside SQL `--` comments.
- PYSPARK-001, -002, -004 and -006 findings now include the offending source line.
- On 19 public Databricks repos: HIGH findings 203 to 46, total 426 to 349.
- `DD001` is now `LOW` by default for tables that do not match `regulated_tables` (still `HIGH` for regulated tables). Override with `severity_overrides`.
- `PYSPARK-*` performance rules are no longer reported for test files (`test_*.py`, `*_test.py`, `conftest.py`, or under a `tests/` directory). Set `include_tests = true` in config to restore them.
- Removed unsourced performance figures and competitor price claims from the docs; benchmark numbers now come from the notebook above.

### Fixed (Genie Code compatibility)
- MCP tools that declare an `outputSchema` now also return `structuredContent`, and the declared schemas match the real output (they listed fields that were never returned, and left out the `CRITICAL` severity). Strict clients such as Genie Code rejected calls before this.
- The HTTP endpoint answers `OPTIONS` (echoing requested CORS headers for Databricks workspace origins) and `HEAD /`. Needed to register the server in Genie Code.

### Added
- MCP Streamable HTTP transport: `dlt-doctor mcp --transport http [--host --port --path]`, with a `/health` endpoint and protocol-version negotiation. Needed to host the server as a Databricks App for Genie Code.
- MCP server answers `OPTIONS` and sends CORS headers for Databricks workspace origins.
- Four MCP tools: `analyze_notebook_source`, `heal_dlt_source`, `generate_late_data_merge`, `generate_cdc_merge`.
- `integrations/databricks/`: Databricks App files (`app.yaml`, `requirements.txt`), two Genie Code skills (`dlt-doctor-review` for the MCP server, `dlt-doctor-review-cli` for the installed package) and a setup guide; also published as `docs/genie.md`.
- `benchmarks/databricks/bench_databricks.py`: a Databricks notebook that runs six scenarios on a real workspace and records raw results, environment and per-run timings.

## [0.6.1] - 2026-11-22

### Added
- Multi-target CLI support, pre-commit hooks, Smithery `uvx` config and SARIF versioning.
- MCP tool annotations and `outputSchema`; Dependabot and CodeQL workflows; Glama manifest and MCP container Dockerfile.
- Expanded SQL static rules, CLI aliases and advisory checkpoint auditing.

### Fixed
- Hardened BOM parsing.

## [0.6.0] - 2026-11-17

### Added
- **Model Context Protocol (MCP) Server (`dlt-doctor mcp`)**: Zero-dependency JSON-RPC 2.0 stdio server (`dlt_doctor.mcp_server`) exposing `analyze_pyspark_source`, `analyze_sql_source`, `scan_pipeline_directory`, `forecast_dbu_cost`, `audit_compaction_debt`, and the `dlt-doctor://rules` resource for Claude Desktop, Cursor, VS Code, and Antigravity.

## [0.5.0] - 2026-11-07

### Breaking
- **Expectation Pipeline Synthesis**: `ExpectationDoctor.generate_pipeline_code` and `QuarantineRoutingPlan.generate_pipeline_code` now require an explicit `source_table` parameter and raise `ValueError` if omitted, eliminating fabricated default table names.
- **Quarantine Replay Revalidation Guard**: `generate_replay_sql` now requires either a parsed `valid_filter_sql` condition or an explicit `allow_unvalidated=True` confirmation to prevent re-injecting unvalidated data.
- **Quarantine Replay Resurrection Guard**: `generate_replay_sql` now requires either an `erasure_table` tombstone anti-join or an explicit `allow_resurrection=True` confirmation to guard against resurrecting records deleted for retention or compliance (GDPR/CCPA).

### Added
- **Diagnostic Rule Registry**: Modular rule registry (`dlt_doctor.rules`) with `@register`, `list_rules()`, `get_rule()`, and CLI commands `dlt-doctor rules` and `dlt-doctor explain <RULE_ID>`.
- **Quality & Expectation Rules**:
  - `DD001`: Detects destructive `expect_or_drop` and `expect_all_or_drop` policies on regulated tables and SQL `ON VIOLATION DROP ROW`.
  - `DD002`: Flags quarantine filters that fail three-valued SQL NULL-safety complements.
  - `DD003`: Identifies dynamic expectation dictionaries that cannot be statically resolved.
  - `DD004`: Detects non-deterministic functions (e.g. `current_timestamp`, `rand`, `uuid`) in expectation expressions.
- **Dedicated Auto-Heal CLI (`dlt-doctor heal`)**:
  - Synthesizes zero-loss, single-pass dual-routing pipeline code for Databricks Lakeflow (`pyspark.pipelines`) and legacy Delta Live Tables (`dlt`).
  - Added `--check` mode for CI pipelines (exit codes: `0` = Compliant, `1` = Needs healing, `2` = Usage error, `3` = Cannot heal).
  - Directory scanning with atomic writes: if any file in a directory fails to heal, zero files are modified on disk and exit code 3 is returned.
  - Honors `# dlt-doctor: ignore[DD001]` inline suppressions, config `ignore`, `per_file_ignores`, and regulated tables filtering.
  - Automatically skips ignored development directories (`.venv`, `node_modules`, `build`, `dist`).
- **Resilient Quarantine Replay Engine (`dlt-doctor replay`)**:
  - Emits idempotent Delta `MERGE` SQL to reprocess quarantined records.
  - Dedupes candidate records by primary key (`QUALIFY row_number() OVER (PARTITION BY ... ORDER BY _quarantined_at DESC) = 1`).
  - Evaluates rule and partition filters after deduplication to ensure older stale failures are not mistakenly replayed.
  - Literal partition pruning predicates placed directly inside `MERGE ON` clauses for targeted partition scans.
  - Required tombstone anti-join guard: either `erasure_table` or explicit `allow_resurrection=True` is required to protect against replaying compliance-deleted records, with optional `erasure_partition_col`.
  - Optional `mark_replayed` injecting `current_timestamp() AS _replayed_at`.
- **Streaming CDC Enhancements (`dlt-doctor cdc`)**:
  - Support for composite match keys and explicit `sequence_col` ordering.
  - Microbatch deduplication filtering `update_preimage` from Change Data Feed sources.
  - SCD Type 2 merge templates with partition columns included in insert statements.
  - Tested handling for out-of-order deletes and equal-timestamp redeliveries.
- **Unified GitHub Action**:
  - Composite GitHub Action (`action.yml`) running single-pass JSON analysis via `dlt_doctor.action`.
  - Derives console output, GitHub Step Summary Markdown tables, and standard SARIF 2.1.0 diagnostics without multi-scan overhead.
  - Configurable `fail-on` (defaulting to `CRITICAL`), `check-heal` gate, and custom `--config` path.
- **Project Configuration**:
  - Discovers `pyproject.toml` (`[tool.dlt-doctor]`) or `dlt-doctor.toml` across parent directories.
  - Supports `select`, `ignore`, `fail_on`, `regulated_tables`, `per_file_ignores`, and `severity_overrides`.
- **Multi-Format Reporting**: Export audit results in `text`, `markdown`, `json`, `sarif`, or Databricks-styled `html`.

### Changed
- **Event Log Metric Retention**: Retain-only `@expect_all` and `@expect` warn decorators are attached to both the clean table and the quarantine table rather than the shared intermediate staging view, preventing metric loss and double-counting in Databricks event logs.
- **Explicit Contract Validation**: Replaced hardcoded default table names with strict validation across `expectations.py`, `cdc.py`, and `reconciler.py`.
- **Modular CLI Architecture**: Replaced monolithic CLI dispatch with individual command handlers under `dlt_doctor.cli`.
- **Lazy Extension Loading**: Interactive cell magic (`load_ipython_extension`) is lazily registered to eliminate unnecessary runtime dependencies.

### Fixed
- Fixed NULL-safety complement in quarantine routing by wrapping SQL expectation expressions in `coalesce((<condition>), false)`.
- Fixed decorator ordering in Lakeflow declarative pipelines: dataset decorator (`@dp.table` / `@dp.temporary_view`) now strictly precedes expectation decorators.
- Fixed duplicate diagnostic findings on decorated Python UDFs.
- Fixed cascading diagnostics on deep `.withColumn()` chains, reporting once per chain root.
- Escaped backslashes and quotes in synthesized expectation rules and SQL strings.

### Security
- Added strict identifier validation via regex and AST parsing across all SQL and DDL generators to prevent SQL injection.
- Sanitized HTML report generation by escaping all user-controlled pipeline names, rule descriptions, and file paths.

---

## [0.4.2] - 2026-11-03

### Added
- Initial support for Unity Catalog migration scanner (`uc-migrate`) and Delta Lake table telemetry inspection (`inspect-table`).
- Calculators for shuffle spill risk, compaction debt, and DBU cost forecasting.
- Local Spark AST optimization checks (`PlanDoctor`).
