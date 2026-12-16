"""Tests for PlanDoctor and Catalyst AST diagnostics."""

from dlt_doctor.catalyst import DiagnosticSeverity, PlanDoctor


def test_detect_python_udf() -> None:
    code = """
import pyspark.sql.functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def clean_str(val):
    return val.strip().lower()

df = spark.table("raw_data").withColumn("clean_val", clean_str(F.col("raw_val")))
"""
    doctor = PlanDoctor()
    findings = doctor.analyze_source_code(code)

    assert any(f.rule_id == "PYSPARK-001" for f in findings)
    udf_finding = next(f for f in findings if f.rule_id == "PYSPARK-001")
    assert udf_finding.severity == DiagnosticSeverity.CRITICAL
    assert "serialization" in udf_finding.impact_summary.lower()


def _chain(n: int) -> str:
    calls = "".join(f'    .withColumn("c{i}", F.col("a{i}"))\n' for i in range(n))
    return f"df_clean = (\n    df\n{calls})\n"


def test_detect_with_column_cascade() -> None:
    findings = PlanDoctor().analyze_source_code(_chain(12))

    cascade = [f for f in findings if f.rule_id == "PYSPARK-002"]
    assert len(cascade) == 1
    assert cascade[0].severity == DiagnosticSeverity.MEDIUM
    assert "df.withColumns" in cascade[0].recommendation
    assert cascade[0].code_snippet  # shows the line it points at


def test_very_long_with_column_chain_is_high() -> None:
    findings = PlanDoctor().analyze_source_code(_chain(35))
    cascade = next(f for f in findings if f.rule_id == "PYSPARK-002")
    assert cascade.severity == DiagnosticSeverity.HIGH


def test_short_with_column_chain_is_not_flagged() -> None:
    """A handful of withColumn calls is normal and cheap."""
    assert not [
        f for f in PlanDoctor().analyze_source_code(_chain(5)) if f.rule_id == "PYSPARK-002"
    ]


def test_with_column_in_loop_is_flagged_once() -> None:
    code = """
for c in cols:
    df = df.withColumn(c, F.col(c))
"""
    findings = [f for f in PlanDoctor().analyze_source_code(code) if f.rule_id == "PYSPARK-002"]
    assert len(findings) == 1
    assert "loop" in findings[0].title
    assert findings[0].code_snippet.startswith("for c in cols")


def test_detect_repartition_before_write() -> None:
    code = """
df.repartition(4).write.format("delta").saveAsTable("main.gold.summary")
"""
    doctor = PlanDoctor()
    findings = doctor.analyze_source_code(code)

    assert any(f.rule_id == "PYSPARK-004" for f in findings)
    repart_finding = next(f for f in findings if f.rule_id == "PYSPARK-004")
    assert "coalesce" in repart_finding.recommendation
    assert repart_finding.severity == DiagnosticSeverity.INFO


def test_repartition_one_advice_does_not_claim_coalesce_is_free() -> None:
    finding = next(
        f
        for f in PlanDoctor().analyze_source_code("df.repartition(1).write.save('x')")
        if f.rule_id == "PYSPARK-004"
    )
    assert finding.severity == DiagnosticSeverity.INFO
    assert "one task" in finding.recommendation


def test_detect_cross_join() -> None:
    code = """
joined_df = df_a.crossJoin(df_b)
"""
    doctor = PlanDoctor()
    findings = doctor.analyze_source_code(code)

    assert any(f.rule_id == "PYSPARK-006" for f in findings)


def test_analyze_plan_string_cartesian_and_udf() -> None:
    plan_mock = """
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- CartesianProduct
   :- Scan parquet default.orders
   +- BatchEvalPython [clean_str(name#12)]
      +- Scan parquet default.customers
"""
    doctor = PlanDoctor()
    findings = doctor.analyze_plan_string(plan_mock)

    assert any(f.rule_id == "PLAN-001" for f in findings)
    assert any(f.rule_id == "PLAN-003" for f in findings)


def test_readme_act1_code_produces_findings() -> None:
    """The Act 1 walkthrough code snippet from README.md must produce genuine findings."""
    code = """
from pyspark.sql import functions as F
from pyspark.sql.functions import udf

@udf
def clean_it(x):
    return x.strip() if x else None

df_clean = df
for name in ["c1", "c2", "c3", "c4"]:
    df_clean = df_clean.withColumn(name, F.col(name.upper()))
df_clean = df_clean.withColumn("clean_val", clean_it(F.col("raw"))).repartition(4)
"""
    doctor = PlanDoctor()
    findings = doctor.analyze_source_code(code)
    rule_ids = {f.rule_id for f in findings}
    assert "PYSPARK-001" in rule_ids, "Expected Python UDF finding"
    assert "PYSPARK-002" in rule_ids, "Expected deep withColumn cascade finding"
    assert "PYSPARK-004" in rule_ids, "Expected explicit repartition shuffle finding"


def test_uc001_ignores_sql_comments() -> None:
    from dlt_doctor.expectations_rules import audit_sql_source

    sql = (
        "-- old path was /mnt/raw, now migrated\n"
        "SELECT * FROM t;\n"
        "SELECT * FROM delta.`/mnt/raw/orders`;\n"
    )
    hits = [f for f in audit_sql_source(sql) if f.rule_id == "UC-001"]
    assert [f.line_number for f in hits] == [3]
