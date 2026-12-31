<div align="center">

<p align="center">
  <strong>Production Optimization Engine and Quality Accelerator for Databricks Lakeflow Spark Declarative Pipelines, DLT, and PySpark</strong>
</p>

[![PyPI](https://img.shields.io/badge/PyPI-dlt--doctor-3776AB?style=for-the-badge&logo=pypi&logoColor=white)](https://pypi.org/project/dlt-doctor/)
[![Docs](https://img.shields.io/badge/Docs-Live%20Site-0E1726?style=for-the-badge&logo=materialformkdocs&logoColor=2EE6A7)](https://msmansidhruv.github.io/dlt-doctor/)
[![Runtime](https://img.shields.io/badge/Runtime-Databricks%20%7C%20Spark%203.5+-FF9B4A?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Storage](https://img.shields.io/badge/Storage-Delta%20Lake%20%26%20CDF-2EE6A7?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io/)
[![Governance](https://img.shields.io/badge/Governance-Unity%20Catalog-0E1726?style=for-the-badge&logo=databricks&logoColor=2EE6A7)](https://www.databricks.com/product/unity-catalog)
[![MCP](https://img.shields.io/badge/MCP-Model%20Context%20Protocol-D97757?style=for-the-badge&logo=anthropic&logoColor=white)](https://msmansidhruv.github.io/dlt-doctor/mcp/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue?style=for-the-badge)](https://github.com/MsMansiDhruv/dlt-doctor/blob/main/LICENSE)
[![CI](https://github.com/MsMansiDhruv/dlt-doctor/actions/workflows/ci.yml/badge.svg)](https://github.com/MsMansiDhruv/dlt-doctor/actions/workflows/ci.yml)
[![MsMansiDhruv/dlt-doctor MCP server](https://glama.ai/mcp/servers/MsMansiDhruv/dlt-doctor/badges/score.svg)](https://glama.ai/mcp/servers/MsMansiDhruv/dlt-doctor)
[![MCP Servers](https://img.shields.io/badge/mcpservers.org-dlt--doctor-0E1726?style=flat-square)](https://mcpservers.org/servers/msmansidhruv/dlt-doctor)

<p align="center">
  <a href="https://msmansidhruv.github.io/dlt-doctor/">Documentation</a> •
  <a href="#why">Why</a> •
  <a href="#showcase-video">Video</a> •
  <a href="#benchmarks">Benchmarks</a> •
  <a href="#diagnostic-rules">Diagnostic Rules</a> •
  <a href="#quickstart">Quickstart</a> •
  <a href="#model-context-protocol-mcp">MCP Server</a> •
  <a href="#production-walkthrough">Walkthrough</a>
</p>

</div>

> [!NOTE]
> **Beta Release (v0.6.5)**: `dlt-doctor` is in active beta. Interfaces and CLI contracts may evolve prior to v1.0.0. Feedback and contributions are welcome via [GitHub Issues](https://github.com/MsMansiDhruv/dlt-doctor/issues) and [Discussions](https://github.com/MsMansiDhruv/dlt-doctor/discussions).

---

## Why

Two things go wrong quietly in Databricks pipelines: `expect_or_drop` throws away rows with no record of what was dropped, and slow patterns (row-by-row Python UDFs, repeated actions on an uncached DataFrame) get merged because nothing flags them.

`dlt-doctor` checks the code before it runs, with no cluster:
- **Static checks** on PySpark, DLT and SQL source, locally or in CI.
- **A rewrite for `expect_or_drop`** that routes bad rows to a quarantine table (`dlt-doctor heal`).
- **Generated MERGE SQL** for late-arriving data and duplicate-key CDC.

Measured results, and what could not be reproduced, are in [docs/benchmarks.md](docs/benchmarks.md).

---

## Showcase Video

<div align="center">

<a href="https://github.com/MsMansiDhruv/dlt-doctor/blob/main/assets/dlt-doctor-showcase.mp4">
  <img src="https://raw.githubusercontent.com/MsMansiDhruv/dlt-doctor/main/assets/dlt-doctor-showcase.gif" alt="dlt-doctor product showcase animated preview" width="100%" />
</a>

<p align="center">
  <sub>15-Second Showcase: Eliminate silent drops, accelerate PySpark execution, and shift quality left. Click to view full 1080p video.</sub>
</p>

</div>

---

## Benchmarks

Measured on a real Databricks workspace (Free Edition, serverless, 20M rows). Full method, raw numbers and the scenarios that did **not** show a gain are in [docs/benchmarks.md](docs/benchmarks.md).

| Scenario | Result |
| :--- | :--- |
| Python UDF replaced by native expression | 13.2 s to 0.55 s (about 24x) |
| Late-data MERGE bounded to affected window | 1.17x faster here; the same files were rewritten either way |
| Compacting 1,500 small files | 0.69 s to 0.51 s (1.36x) |
| Skew salting | slower on this data (0.44 s vs 0.56 s) |
| `expect_or_drop` vs quarantine | 400,000 rows lost under drop; 0 unaccounted under quarantine |
| CDC with duplicate keys | naive MERGE fails; deduplicated MERGE succeeds |

These are one small workload on one environment, not a general guarantee.

---

## Diagnostic Rules

All diagnostic rules are managed in `dlt_doctor.rules` and queryable via `dlt-doctor rules` and `dlt-doctor explain <RULE_ID>`.

> [!NOTE]
> Rules evaluated by `dlt-doctor analyze`: `DD001`, `DD002`, `DD003`, `DD004`, `PYSPARK-001`, `PYSPARK-002`, `PYSPARK-004`, `PYSPARK-005`, `PYSPARK-006`, and `SYNTAX-001`.
> `PLAN-001` through `PLAN-004` are evaluated by `PlanDoctor.analyze_explain_plan()` on query explain outputs (not run by CLI `analyze`).
> `UC-001` through `UC-004` are evaluated by `dlt-doctor uc-migrate` (not run by CLI `analyze`).

| Rule ID | Evaluated By | Severity | Name | Description |
| :--- | :--- | :--- | :--- | :--- |
| `DD001` | `analyze` | `LOW` (`HIGH` on regulated tables) | Silent data loss from expect_or_drop policy | `expect_or_drop` silently drops non-compliant records from target tables. Dropped rows' contents are not persisted anywhere in the pipeline (only aggregate counts are logged). Use dual-stream quarantine routing to preserve invalid records. |
| `DD002` | `analyze` | `HIGH` | Quarantine filter is not NULL-safe complement | Quarantine filter does not handle SQL three-valued logic (NULL) for referenced columns. When a condition evaluates to NULL, both target and quarantine filters discard the row. |
| `DD003` | `analyze` | `INFO` | Dynamic expectation dictionary cannot be statically verified | Expectations are defined dynamically via runtime variables or external sources. Static analysis cannot resolve the expectation conditions. |
| `DD004` | `analyze` | `HIGH` | Non-deterministic function in expectation condition | Expectation condition uses non-deterministic functions (such as current_timestamp, rand, uuid). Non-deterministic expectations produce inconsistent validation results across streaming micro-batches. |
| `PYSPARK-001` | `analyze` | `CRITICAL` | Python UDF serialization overhead | Row-by-row JVM-to-Python socket serialization disables Catalyst vectorization. |
| `PYSPARK-002` | `analyze` | `MEDIUM` | Deep withColumn cascade | 10 or more chained `.withColumn()` calls (HIGH at 30), or `withColumn` inside a loop, add one plan node each and slow planning. |
| `PYSPARK-004` | `analyze` | `INFO` | Repartition triggers full shuffle | Explicit `.repartition()` triggers a full shuffle. Often intended; check it is not just reducing partitions. |
| `PYSPARK-005` | `analyze` | `HIGH` | Multiple action calls without DataFrame caching | Multiple actions on unpersisted DataFrame recompute upstream lineage from source. |
| `PYSPARK-006` | `analyze` | `CRITICAL` | Explicit Cartesian crossJoin | `crossJoin` produces M * N record multiplication, risking executor OOM and spill. |
| `SYNTAX-001` | `analyze` | `CRITICAL` | Source syntax error | Source file fails language parser validation. |
| `PLAN-001` | `explain_plan` | `CRITICAL` | Catalyst CartesianProduct operator in execution plan | Physical plan contains CartesianProduct operator without join condition. |
| `PLAN-002` | `explain_plan` | `MEDIUM` | SortMergeJoin utilized without Broadcast hints | SortMergeJoin executed where BroadcastExchange was feasible on smaller tables. |
| `PLAN-003` | `explain_plan` | `HIGH` | BatchEvalPython operator detected in physical plan | Catalyst is shipping rows across socket to Python worker daemon. |
| `PLAN-004` | `explain_plan` | `HIGH` | Empty PartitionFilters on partitioned table scan | Query scans partitioned table without partition pruning predicates. |
| `UC-001` | `uc-migrate` | `HIGH` | Legacy DBFS root mount path detected | Code references deprecated `/mnt/` or `dbfs:/` paths not secured by Unity Catalog. |
| `UC-002` | `uc-migrate` | `MEDIUM` | Legacy two-tier Hive Metastore table reference | Table references lack 3-level catalog namespace (`catalog.schema.table`). |
| `UC-003` | `uc-migrate` | `HIGH` | Hardcoded workspace local file path | Direct local filesystem references (`/tmp`, `/local`) will fail across distributed workers. |
| `UC-004` | `uc-migrate` | `HIGH` | Legacy DBFS mount API call detected | `dbutils.fs.mount()` is deprecated in Unity Catalog workspaces. |

---

## Terminal Scorecard Preview

<div align="center">

<img src="https://raw.githubusercontent.com/MsMansiDhruv/dlt-doctor/main/assets/dlt-doctor-terminal.svg" alt="dlt-doctor terminal CLI audit screenshot" width="100%" />

</div>

---

## Quickstart

### Interactive Walkthrough Notebook

Import [`notebooks/01_dlt_doctor_walkthrough.ipynb`](https://github.com/MsMansiDhruv/dlt-doctor/blob/main/notebooks/01_dlt_doctor_walkthrough.ipynb) directly into your Databricks workspace to run the interactive cell magic and AST optimizers live on your cluster.

### 1. Installation

```bash
pip install dlt-doctor
```

### 2. Pre-Commit & GitHub Actions CI Gate

Catch PySpark anti-patterns in pull requests before they merge:

```yaml
# .github/workflows/pyspark-audit.yml
name: PySpark Quality Gate
on: [pull_request]

jobs:
  audit:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Run dlt-doctor Quality Audit
        uses: MsMansiDhruv/dlt-doctor@v0.6.5
        with:
          path: "src/pipelines"
          format: "text"
```

### 3. Essential CLI Commands

```bash
# Statically audit a pipeline script, SQL file, notebook (.ipynb), or directory
dlt-doctor analyze src/pipelines/orders_silver.py
dlt-doctor analyze notebooks/01_ingest.ipynb
dlt-doctor analyze src/pipelines/orders.sql
dlt-doctor analyze src/pipelines --format markdown

# Launch Model Context Protocol (MCP) stdio server for Claude, Cursor, and agentic workflows
dlt-doctor mcp

# Auto-heal expect_or_drop anti-patterns into single-pass quarantine streams (preview diff)
dlt-doctor heal src/pipelines/orders_silver.py

# Apply healed quarantine routing directly to file or directory
dlt-doctor heal src/pipelines/orders_silver.py --write
dlt-doctor heal src/pipelines/ --write

# CI Compliance Gate: Check files or entire directory for unhealed drop rules
# Exit codes: 0 = Compliant, 1 = Needs healing, 2 = Usage/path error, 3 = Cannot heal
dlt-doctor heal src/pipelines/ --check

# List and explain diagnostic rules
dlt-doctor rules
dlt-doctor explain DD001

# Calculate late-arriving partition blast radius and emit pruned MERGE SQL
dlt-doctor restate --table main.gold.orders --late-date 2026-10-25 --window 7 --source main.silver.orders_recalculated

# Generate streaming CDC deduplication and SCD merge templates
dlt-doctor cdc --table main.silver.customers --keys customer_id --event-time updated_at

# Generate idempotent replay SQL to reprocess quarantined records
dlt-doctor replay --quarantine-table main.silver.orders_quarantine --target-table main.silver.orders --keys order_id --valid-filter "amount > 0" --erasure-table main.silver.orders_tombstones

# Audit legacy DBFS mounts and two-tier Hive Metastore references for Unity Catalog
dlt-doctor uc-migrate src/pipelines/orders.py --catalog prod_lakehouse --schema bronze

# Forecast Databricks DBU burn and cluster sizing (Serverless vs Classic DLT)
dlt-doctor cost --files-per-hour 25000 --avg-file-mb 12 --joins 2

# Inspect live Delta Lake table telemetry in Databricks (compaction debt, commit velocity, vacuum safety)
dlt-doctor inspect-table main.gold.orders --warehouse-id <warehouse_id>
```

### 4. Interactive Databricks Notebook Cell Magic

Audit PySpark code interactively inside Databricks or Jupyter notebook cells before cluster execution:

```python
# Load the extension in notebook setup cell
%load_ext dlt_doctor

%%dlt_doctor
# Audits cell Catalyst AST and flags anti-patterns before cluster execution
from pyspark.sql import functions as F
from pyspark.sql.functions import udf

@udf
def parse_status(x):
    return x.lower() if x else "unknown"

df_orders = (
    spark.readStream.table("bronze_orders")
    .withColumn("c1", F.col("id"))
    .withColumn("c2", F.col("ts"))
    .withColumn("c3", F.col("amt"))
    .withColumn("c4", F.col("code"))
    .withColumn("status_clean", parse_status(F.col("status")))
)
```

### 5. Model Context Protocol (MCP) Server

Run `dlt-doctor` as a native, zero-dependency stdio MCP server for **Claude Desktop**, **Cursor**, and agentic AI tools:

```bash
# 1-Click Install via Smithery
npx -y @smithery/cli install dlt-doctor --client claude
```

Or configure manually in `claude_desktop_config.json` or `.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "dlt-doctor": {
      "command": "dlt-doctor",
      "args": ["mcp"]
    }
  }
}
```

Provides 10 tools (`analyze_pyspark_source`, `analyze_sql_source`, `analyze_notebook_source`, `scan_pipeline_directory`, `forecast_dbu_cost`, `audit_compaction_debt`, `heal_dlt_source`, `generate_late_data_merge`, `generate_cdc_merge`, `audit_unity_catalog_migration`) and the `dlt-doctor://rules` catalog resource. See the [MCP Documentation](https://msmansidhruv.github.io/dlt-doctor/mcp/) for full protocol schemas.

#### Use it from Databricks Genie Code

Host the same server as a Databricks App and Genie Code can call the tools while it writes or reviews pipeline code:

```bash
dlt-doctor mcp --transport http --host 0.0.0.0
```

This serves Streamable HTTP at `/mcp` and a health check at `/health`.

Deploy it from this repository (`integrations/databricks/`), then add it in Genie Code under **Customizations > Connectors > Add MCP server > Custom MCP Server**. Step-by-step guide: [docs/genie.md](docs/genie.md). Checked on a Databricks Free Edition workspace: Genie Code called `analyze_pyspark_source` and returned the Python UDF finding.

---

## Production Walkthrough

### Act 1: Pre-Flight Code & Ingestion Health

Catch query-plan bloat, Auto Loader backpressure, and legacy storage paths before code touches an active cluster:

```python
from dlt_doctor import PlanDoctor, AdvisorDoctor, AutoLoaderDoctor

# 1. Statically audit PySpark code for withColumn loops and row-level UDFs
doctor = PlanDoctor()
findings = doctor.analyze_source_code("""
from pyspark.sql import functions as F
from pyspark.sql.functions import udf

@udf
def clean_it(x):
    return x.strip() if x else None

df_clean = df
for name in ["c1", "c2", "c3", "c4"]:
    df_clean = df_clean.withColumn(name, F.col(name.upper()))
df_clean = df_clean.withColumn("clean_val", clean_it(F.col("raw"))).repartition(4)
""")

report = AdvisorDoctor().compile_report("orders_etl", findings)
# Render scorecard directly inside a Databricks notebook cell or export HTML
scorecard_html = AdvisorDoctor().to_databricks_html(report)
# displayHTML(scorecard_html)

# 2. Audit Auto Loader ingestion stream progress for backpressure
al_doctor = AutoLoaderDoctor()
al_health = al_doctor.diagnose_stream_progress(
    {
        "numInputRows": 50000,
        "inputRowsPerSecond": 1200.0,
        "processedRowsPerSecond": 450.0,  # Falling behind ingestion rate
    }
)
if al_health.is_backpressured:
    print(f"Stream backpressured: Backlog ~{al_health.estimated_backlog_rows:,} rows.")
```

### Act 2: Streaming Execution & Zero-Loss Quality

Replace destructive `expect_or_drop` and prevent streaming CDC multiple-match merge failures:

```python
from dlt_doctor import ExpectationDoctor, ExpectationRule, CdcDoctor

# 1. Single-Pass NULL-Safe Quarantine (Valid -> Clean, Invalid -> Quarantine Table)
exp_doctor = ExpectationDoctor()
rules = [
    ExpectationRule("valid_id", "order_id IS NOT NULL"),
    ExpectationRule("positive_amount", "amount > 0"),
]
plan = exp_doctor.build_quarantine_routing("silver_orders", rules)

# Synthesizes complete single-pass pipeline code with failed rules tracking
pipeline_code = exp_doctor.generate_pipeline_code(plan, source_table="bronze_orders", flavor="dp")
print(pipeline_code)


# 2. Streaming CDC Micro-Batch Window Deduplication
cdc = CdcDoctor().generate_cdc_templates(
    target_table="main.silver.customers",
    primary_keys=["customer_id"],
    event_time_col="updated_at",
)
# Inside foreachBatch handler: dedupes micro-batch to eliminate Delta multiple-match exception
print(cdc.microbatch_dedup_code)
print(cdc.scd1_merge_sql)
```

### Act 3: Lakehouse Storage & Surgical Healing

Restate historical rolling metrics with surgical partition pruning and optimize Delta table storage:

```python
from dlt_doctor import RestatementDoctor, ClusterDoctor, ColumnProfile, VacuumDoctor

# 1. Surgical Late Data Restatement (Bounded Blast Radius)
reconciler = RestatementDoctor()
scope = reconciler.calculate_blast_radius(
    target_table="main.gold.fact_orders",
    late_date_iso="2026-10-25",
    window_size_days=7,
    source_table="main.silver.orders_recalculated",
    partition_col="order_date",
    match_key="order_id",
)
# Restates only the 7 affected partition days, skipping 358 unaffected days
spark.sql(scope.delta_merge_sql)

# 2. Select Optimal Liquid Clustering (CLUSTER BY) Keys
cluster_rec = ClusterDoctor().advise_clustering(
    table_name="main.gold.fact_orders",
    columns=[
        ColumnProfile("customer_id", "string", distinct_count=25000, filter_frequency_score=0.9),
        ColumnProfile("order_date", "date", distinct_count=1800, filter_frequency_score=0.95),
        ColumnProfile("order_uuid", "string", distinct_count=9900000),  # Rejected: near-unique
    ],
    total_rows=10000000,
)
spark.sql(cluster_rec.alter_cluster_ddl)

# 3. Safe Delta VACUUM Retention Guard
vac_report = VacuumDoctor().evaluate_vacuum_safety(
    table_name="main.silver.orders",
    requested_retention_hours=24,
    active_streaming_readers=2,
    cdf_enabled=True,
)
if vac_report.safety_level.value != "DANGEROUS":
    spark.sql(vac_report.recommended_vacuum_sql)
```

---

## Model Context Protocol (MCP) Server

Setup for Claude Desktop, Cursor, VS Code and Genie Code is in [Quickstart, section 5](#5-model-context-protocol-mcp-server).

**Tools**
* `analyze_pyspark_source`, `analyze_sql_source`, `analyze_notebook_source`: findings for Python, SQL and Databricks notebook source.
* `scan_pipeline_directory`: scan a directory on the machine running the server and return structured findings.
* `heal_dlt_source`: rewrite `expect_or_drop` tables to route failing rows to quarantine, returned as a diff.
* `generate_late_data_merge`, `generate_cdc_merge`: bounded late-data MERGE and deduplicating CDC MERGE SQL.
* `forecast_dbu_cost`, `audit_compaction_debt`: cost forecast and small-file report from numbers you supply.
* `dlt-doctor://rules` *(resource)*: the catalog of all registered rules.

---

## Verification & Test Suite

The test suite validates all diagnostic engines and integration components across Python 3.10, 3.11, and 3.12:

```bash
# Fast unit test suite (zero external cluster dependencies)
pytest -m "not integration"
# 197 passed in 0.52s

# Integration test suite (executed on local PySpark + Delta Lake)
REQUIRE_SPARK=1 pytest -m integration -rs -v
# 12 passed (executed Delta MERGE, SCD1/SCD2 CDC microbatches, and expectation pipelines)
```

All source code is audited with `ruff check src tests`, type-checked with `mypy src`, and verified against security vulnerabilities with `bandit -r src`.

For environment setup (including Windows `JAVA_HOME` and Hadoop binaries) and contributor guidelines, see [CONTRIBUTING.md](https://github.com/MsMansiDhruv/dlt-doctor/blob/main/CONTRIBUTING.md).

---

## Limitations & Operational Boundaries

- **Static AST Analysis**: Static analysis inspects source AST without cluster execution. Dynamic constructs (e.g. `eval()`, runtime-generated expectation dicts, or dynamic SQL queries) cannot be resolved statically (emits `DD003` INFO).
- **SQL Pipeline Auto-Heal**: `dlt-doctor heal` synthesizes Python AST definitions. SQL pipelines using `ON VIOLATION DROP ROW` must be manually migrated to dual-table quarantine structures.
- **Derived Non-Deterministic Rules**: Expectation conditions referencing runtime boundary calls (such as `current_date()`) emit a warning (`UserWarning`) because records evaluated near midnight boundaries may evaluate differently upon replay.
- **Configuration**: Audits and CI gates can be customized using `pyproject.toml` or `dlt-doctor.toml`. For complete options, see the [Configuration Guide](https://msmansidhruv.github.io/dlt-doctor/configuration/) and [Limitations Guide](https://msmansidhruv.github.io/dlt-doctor/limitations/).

---

## Disclaimers

`dlt-doctor` is an independent open-source project and is not affiliated with, sponsored by, or endorsed by Databricks, Inc. Apache Spark, Delta Lake, and Databricks are trademarks of their respective owners. Use of `dlt-doctor` does not guarantee regulatory compliance (such as GDPR, CCPA, or HIPAA); data engineering teams remain responsible for their own retention, masking, and governance policies.

---

## License

Distributed under the Apache 2.0 License. See [LICENSE](https://github.com/MsMansiDhruv/dlt-doctor/blob/main/LICENSE) for details.

<div align="center">
  <sub>Built by <a href="https://github.com/MsMansiDhruv">Mansi Dhruv</a> • Production Databricks &amp; Delta Lake Engineering</sub>
</div>
