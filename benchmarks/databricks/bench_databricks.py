# Databricks notebook source
# MAGIC %md
# MAGIC # dlt-doctor reproducible benchmarks
# MAGIC
# MAGIC Runs six scenarios on a Databricks workspace and writes raw results to
# MAGIC `<catalog>.<schema>.results` plus one JSON blob printed at the end.
# MAGIC
# MAGIC - Works on **Databricks Free Edition (serverless)**. Cluster, DBR version and node type are
# MAGIC   recorded in the results so every number can be put in context.
# MAGIC - Where `dlt-doctor` generates the SQL or code (late backfill, compaction, CDC) this notebook
# MAGIC   runs the **tool's own output**. Where the tool only *recommends* a rewrite (UDF, skew) the
# MAGIC   rewrite is written by hand and labelled `hand_written` in the results.
# MAGIC - Each timing is the median of `RUNS` runs after one warm-up. All runs are kept in the raw data.

# COMMAND ----------

# MAGIC %pip install -q dlt-doctor

# COMMAND ----------

dbutils.library.restartPython()  # noqa: F821

# COMMAND ----------

import json
import statistics
import time
from datetime import date, datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema", "dlt_doctor_bench")  # noqa: F821
dbutils.widgets.text("rows", "20000000")  # noqa: F821
dbutils.widgets.text("runs", "3")  # noqa: F821

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821
SCHEMA = dbutils.widgets.get("schema")  # noqa: F821
N = int(dbutils.widgets.get("rows"))  # noqa: F821
RUNS = int(dbutils.widgets.get("runs"))  # noqa: F821
FQ = f"{CATALOG}.{SCHEMA}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")  # noqa: F821
spark.sql(f"USE {FQ}")  # noqa: F821

import dlt_doctor  # noqa: E402

RESULTS: list[dict] = []


def environment() -> dict:
    env = {
        "dlt_doctor_version": getattr(dlt_doctor, "__version__", "unknown"),
        "rows": N,
        "runs": RUNS,
        "started_utc": datetime.now(timezone.utc).isoformat(),
    }
    for key in (
        "spark.databricks.clusterUsageTags.sparkVersion",
        "spark.databricks.clusterUsageTags.clusterNodeType",
        "spark.databricks.clusterUsageTags.clusterWorkers",
        "spark.sql.adaptive.enabled",
        "spark.sql.shuffle.partitions",
    ):
        try:
            env[key] = spark.conf.get(key)  # noqa: F821
        except Exception as exc:  # serverless hides many confs
            env[key] = f"unavailable ({type(exc).__name__})"
    env["spark_version"] = spark.version  # noqa: F821
    return env


def timed(fn, runs: int = RUNS, warmup: bool = True) -> dict:
    """Median wall-clock seconds of fn(); every run is kept."""
    if warmup:
        fn()
    secs = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        secs.append(round(time.perf_counter() - t0, 3))
    return {"median_s": round(statistics.median(secs), 3), "runs_s": secs}


def record(scenario: str, variant: str, source: str, **data) -> None:
    row = {"scenario": scenario, "variant": variant, "source": source, **data}
    RESULTS.append(row)
    print(json.dumps(row, default=str))


def sink(df) -> None:
    df.write.format("noop").mode("overwrite").save()


def last_merge_metrics(table: str) -> dict:
    h = spark.sql(f"DESCRIBE HISTORY {table}").filter("operation = 'MERGE'").limit(1).collect()  # noqa: F821
    return dict(h[0]["operationMetrics"]) if h else {}


ENV = environment()
print(json.dumps(ENV, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared dataset
# MAGIC `events`: N rows, 365 daily partitions, deterministic (no `rand()`), so reruns are comparable.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS events")  # noqa: F821
base = (
    spark.range(N)  # noqa: F821
    .withColumn("event_date", F.expr("date_add(DATE'2025-01-01', cast(id % 365 as int))"))
    .withColumn("customer_id", (F.col("id") * 7919) % 100000)
    .withColumn("amount", ((F.col("id") * 104729) % 100000) / 100.0)
    .withColumn("payload", F.concat(F.lit("cust-"), (F.col("id") % 1000).cast("string")))
)
base.write.partitionBy("event_date").saveAsTable("events")
detail = spark.sql("DESCRIBE DETAIL events").collect()[0]  # noqa: F821
record("setup", "events", "generated", num_files=detail["numFiles"], size_bytes=detail["sizeInBytes"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## S1 Late-arriving data: full-table MERGE vs bounded partition-pruned MERGE
# MAGIC The bounded variant is the SQL emitted by `RestatementDoctor.calculate_blast_radius`.

# COMMAND ----------

from dlt_doctor.reconciler import RestatementDoctor  # noqa: E402

LATE_START, WINDOW = "2025-03-01", 7
late_end = date.fromisoformat(LATE_START).toordinal() + WINDOW - 1
late_end_iso = date.fromordinal(late_end).isoformat()

spark.sql("DROP TABLE IF EXISTS late_source")  # noqa: F821
spark.sql(  # noqa: F821
    f"""CREATE TABLE late_source AS
        SELECT id, event_date, customer_id, amount + 1 AS amount, payload FROM events
        WHERE event_date BETWEEN DATE'{LATE_START}' AND DATE'{late_end_iso}'"""
)
late_rows = spark.table("late_source").count()  # noqa: F821

scope = RestatementDoctor().calculate_blast_radius(
    target_table="merge_target",
    late_date_iso=LATE_START,
    window_size_days=WINDOW,
    source_table="late_source",
    partition_col="event_date",
    match_key="id",
)
bounded_sql = scope.delta_merge_sql.rstrip(";")
full_sql = (
    "MERGE INTO merge_target AS target USING late_source AS source "
    "ON target.id = source.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
)
print(bounded_sql)


def run_merge(sql: str) -> dict:
    spark.sql("DROP TABLE IF EXISTS merge_target")  # noqa: F821
    spark.sql("CREATE TABLE merge_target SHALLOW CLONE events")  # noqa: F821
    t0 = time.perf_counter()
    spark.sql(sql)  # noqa: F821
    secs = round(time.perf_counter() - t0, 3)
    return {"secs": secs, **last_merge_metrics("merge_target")}


for label, sql, src in (
    ("full_table_merge", full_sql, "hand_written"),
    ("bounded_merge", bounded_sql, "dlt_doctor"),
):
    run_merge(sql)  # warm-up
    runs = [run_merge(sql) for _ in range(RUNS)]
    med = statistics.median(r["secs"] for r in runs)
    record(
        "S1_late_backfill",
        label,
        src,
        median_s=med,
        late_rows=late_rows,
        window_days=WINDOW,
        total_partitions=365,
        last_run_metrics=runs[-1],
        runs_s=[r["secs"] for r in runs],
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## S2 Row transformation: Python `@udf` vs native expressions (PYSPARK-001)

# COMMAND ----------


@udf(returnType=StringType())
def py_label(payload, amount):
    return f"{payload.upper()}-{'HIGH' if amount > 500 else 'LOW'}"


src_df = spark.table("events")  # noqa: F821
python_udf = lambda: sink(src_df.select(py_label("payload", "amount").alias("label")))  # noqa: E731
native = lambda: sink(  # noqa: E731
    src_df.select(
        F.concat_ws(
            "-", F.upper("payload"), F.when(F.col("amount") > 500, "HIGH").otherwise("LOW")
        ).alias("label")
    )
)
record("S2_udf", "python_udf", "baseline", **timed(python_udf))
record("S2_udf", "native_expressions", "hand_written", **timed(native))

# COMMAND ----------

# MAGIC %md
# MAGIC ## S3 Small files: fragmented table vs table after tool-recommended OPTIMIZE

# COMMAND ----------

from dlt_doctor.compaction import CompactionDoctor  # noqa: E402

spark.sql("DROP TABLE IF EXISTS events_small")  # noqa: F821
spark.sql(  # noqa: F821
    "CREATE TABLE events_small (id BIGINT, event_date DATE, customer_id BIGINT, "
    "amount DOUBLE, payload STRING) TBLPROPERTIES ("
    "delta.autoOptimize.optimizeWrite = false, delta.autoOptimize.autoCompact = false)"
)
spark.table("events").repartition(1500).write.mode("append").saveAsTable("events_small")  # noqa: F821


def table_files(name: str) -> dict:
    d = spark.sql(f"DESCRIBE DETAIL {name}").collect()[0]  # noqa: F821
    return {"num_files": d["numFiles"], "size_bytes": d["sizeInBytes"]}


def scan_query(name: str):
    return lambda: sink(
        spark.table(name).filter("amount > 900").groupBy("customer_id").agg(F.sum("amount"))  # noqa: F821
    )


before = table_files("events_small")
# DESCRIBE DETAIL has no per-file sizes, so the doctor is given the table's average file size.
avg_size = before["size_bytes"] // max(before["num_files"], 1)
report = CompactionDoctor().analyze_file_distribution(
    "events_small", [avg_size] * before["num_files"]
)
record("S3_small_files", "fragmented", "baseline", **before, **timed(scan_query("events_small")))
print(report.recommended_optimize_sql)
spark.sql(report.recommended_optimize_sql.rstrip(";"))  # noqa: F821
record(
    "S3_small_files",
    "after_optimize",
    "dlt_doctor",
    **table_files("events_small"),
    **timed(scan_query("events_small")),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## S4 Skewed join: plain join vs two-phase key salting
# MAGIC On serverless, AQE may already mitigate skew; the result records what actually happened.

# COMMAND ----------

SALTS = 16
skewed = spark.range(N).select(  # noqa: F821
    F.when(F.col("id") % 10 < 8, F.lit(0)).otherwise(F.col("id") % 5000).alias("k"),
    F.col("id").alias("v"),
)
dim = spark.range(5000).select(F.col("id").alias("k"), (F.col("id") * 3).alias("d"))  # noqa: F821

plain = lambda: sink(skewed.join(dim, "k").groupBy("k").agg(F.sum("v"), F.max("d")))  # noqa: E731
salt_l = skewed.withColumn("salt", (F.rand(7) * SALTS).cast("int"))
salt_r = dim.crossJoin(spark.range(SALTS).select(F.col("id").cast("int").alias("salt")))  # noqa: F821
salted = lambda: sink(  # noqa: E731
    salt_l.join(salt_r, ["k", "salt"]).groupBy("k").agg(F.sum("v"), F.max("d"))
)
record("S4_skew", "plain_join", "baseline", **timed(plain))
record("S4_skew", "salted_join", "hand_written", salts=SALTS, **timed(salted))

# COMMAND ----------

# MAGIC %md
# MAGIC ## S5 Rule enforcement: row accounting, drop vs dual-route (correctness, not speed)
# MAGIC Batch equivalent of DLT `expect_or_drop` vs the quarantine pattern `dlt-doctor heal` emits.

# COMMAND ----------

raw = spark.table("events").withColumn(  # noqa: F821
    "customer_id", F.when(F.col("id") % 50 == 0, F.lit(None)).otherwise(F.col("customer_id"))
)
valid_cond = F.col("customer_id").isNotNull() & (F.col("amount") >= 0)
total = raw.count()
dropped_valid = raw.filter(valid_cond).count()
# NULL-safe complement: rows where the condition is false OR NULL
quarantined = raw.filter(~F.coalesce(valid_cond, F.lit(False))).count()
record(
    "S5_quarantine",
    "expect_or_drop_vs_dual_route",
    "hand_written",
    rows_in=total,
    rows_kept_drop_mode=dropped_valid,
    rows_lost_drop_mode=total - dropped_valid,
    rows_kept_dual_route=dropped_valid,
    rows_quarantined=quarantined,
    rows_unaccounted_dual_route=total - dropped_valid - quarantined,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## S6 CDC: duplicate keys in one micro-batch, naive MERGE vs deduplicated MERGE

# COMMAND ----------

from dlt_doctor.cdc import CdcDoctor  # noqa: E402

tmpl = CdcDoctor().generate_cdc_templates(
    target_table="cdc_target", primary_keys=["id"], event_time_col="updated_at", source_is_cdf=False
)
print(tmpl.scd1_merge_sql)

spark.sql("DROP TABLE IF EXISTS cdc_target")  # noqa: F821
spark.range(1000).select("id", F.lit("old").alias("val"), F.current_timestamp().alias("updated_at")).write.saveAsTable("cdc_target")  # noqa: F821
batch = (
    spark.range(500)  # noqa: F821
    .withColumn("dup", F.explode(F.array(F.lit(1), F.lit(2))))
    .select(
        "id",
        F.concat(F.lit("new"), F.col("dup").cast("string")).alias("val"),
        (F.current_timestamp() + F.expr("make_interval(0,0,0,0,0,0,dup)")).alias("updated_at"),
    )
)
batch.createOrReplaceTempView("naive_batch")
naive_error = None
try:
    spark.sql(  # noqa: F821
        "MERGE INTO cdc_target t USING naive_batch s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.val = s.val, t.updated_at = s.updated_at"
    )
except Exception as exc:
    naive_error = str(exc).splitlines()[0][:300]
record("S6_cdc", "naive_merge", "hand_written", raised=naive_error is not None, error=naive_error)

from pyspark.sql.window import Window  # noqa: E402

w = Window.partitionBy("id").orderBy(F.col("updated_at").desc())
batch.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn").createOrReplaceTempView("deduped_batch")
spark.sql(  # noqa: F821
    "MERGE INTO cdc_target t USING deduped_batch s ON t.id = s.id "
    "WHEN MATCHED THEN UPDATE SET t.val = s.val, t.updated_at = s.updated_at"
)
dedup_metrics = last_merge_metrics("cdc_target")
record("S6_cdc", "deduped_merge", "dlt_doctor_pattern", raised=False, metrics=dedup_metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save and print results

# COMMAND ----------

out = {"environment": ENV, "results": RESULTS}
spark.createDataFrame([(json.dumps(out, default=str),)], ["json"]).write.mode("overwrite").saveAsTable("results")  # noqa: F821
print("=== DLT_DOCTOR_BENCH_RESULTS_BEGIN ===")
print(json.dumps(out, default=str))
print("=== DLT_DOCTOR_BENCH_RESULTS_END ===")
