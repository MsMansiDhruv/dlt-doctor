"""Tests for recursive directory scanning and notebook AST auditing."""

from __future__ import annotations

import json
from pathlib import Path

from dlt_doctor.magic import audit_code_cell
from dlt_doctor.scanner import DirectoryScanner


def test_directory_scanner_discover_files(tmp_path: Path) -> None:
    # Setup directories
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "clean_pipeline.py").write_text("x = 1\n", encoding="utf-8")
    (src_dir / "notebook.ipynb").write_text(
        json.dumps({"cells": [{"cell_type": "code", "source": ["y = 2\n"]}]}),
        encoding="utf-8",
    )

    # Ignored directory
    venv_dir = tmp_path / ".venv" / "sub"
    venv_dir.mkdir(parents=True)
    (venv_dir / "ignored.py").write_text("z = 3\n", encoding="utf-8")

    scanner = DirectoryScanner()
    files = scanner.discover_files(tmp_path, recursive=True)
    file_names = [f.name for f in files]

    assert "clean_pipeline.py" in file_names
    assert "notebook.ipynb" in file_names
    assert "ignored.py" not in file_names


def test_directory_scanner_audit_report(tmp_path: Path) -> None:
    # 1 clean file
    clean_file = tmp_path / "clean.py"
    clean_file.write_text("df_clean = df.select('a', 'b')\n", encoding="utf-8")

    # 1 flagged file with chained withColumn
    flagged_file = tmp_path / "flagged.py"
    flagged_file.write_text(
        """
df_bad = (
    df
      .withColumn("c0", F.col("a") + 0)
      .withColumn("c1", F.col("a") + 1)
      .withColumn("c2", F.col("a") + 2)
      .withColumn("c3", F.col("a") + 3)
      .withColumn("c4", F.col("a") + 4)
      .withColumn("c5", F.col("a") + 5)
      .withColumn("c6", F.col("a") + 6)
      .withColumn("c7", F.col("a") + 7)
      .withColumn("c8", F.col("a") + 8)
      .withColumn("c9", F.col("a") + 9)
      .withColumn("c10", F.col("a") + 10)
      .withColumn("c11", F.col("a") + 11)
)
""",
        encoding="utf-8",
    )

    scanner = DirectoryScanner()
    report = scanner.scan_directory(tmp_path, recursive=True)

    assert report.total_files_scanned == 2
    assert report.clean_files_count == 1
    assert report.flagged_files_count == 1
    assert report.overall_health_score < 100
    assert len(report.all_findings) >= 1

    text_summary = report.to_text()
    assert "DLT-Doctor Repository Audit" in text_summary
    assert "clean.py" not in text_summary or "clean.py" in str(report.file_reports)
    assert "flagged.py" in text_summary

    md_summary = report.to_markdown()
    assert "## DLT-Doctor Multi-Pipeline Audit" in md_summary
    assert "| `flagged.py` |" in md_summary


def test_audit_code_cell() -> None:
    code = """
df_res = (
    df
      .withColumn("c0", F.col("a") + 0)
      .withColumn("c1", F.col("a") + 1)
      .withColumn("c2", F.col("a") + 2)
      .withColumn("c3", F.col("a") + 3)
      .withColumn("c4", F.col("a") + 4)
      .withColumn("c5", F.col("a") + 5)
      .withColumn("c6", F.col("a") + 6)
      .withColumn("c7", F.col("a") + 7)
      .withColumn("c8", F.col("a") + 8)
      .withColumn("c9", F.col("a") + 9)
      .withColumn("c10", F.col("a") + 10)
      .withColumn("c11", F.col("a") + 11)
)
"""
    html = audit_code_cell(code, cell_title="Orders Staging Cell")
    assert "Orders Staging Cell" in html
    assert "HEALTH SCORE" in html


# --- PYSPARK-005: repeated actions are counted per DataFrame variable -------------------


def _p005(source: str) -> list:
    from dlt_doctor.catalyst import PlanDoctor

    return [f for f in PlanDoctor().analyze_source_code(source) if f.rule_id == "PYSPARK-005"]


def test_pyspark005_flags_two_actions_on_same_dataframe() -> None:
    src = "df = spark.read.table('t')\nprint(df.count())\nprint(df.count())\n"
    findings = _p005(src)
    assert len(findings) == 1
    assert findings[0].line_number == 3
    assert "'df'" in findings[0].impact_summary


def test_pyspark005_ignores_single_action_per_dataframe() -> None:
    src = "a = spark.read.table('a')\nb = spark.read.table('b')\na.count()\nb.count()\n"
    assert _p005(src) == []


def test_pyspark005_cache_on_one_dataframe_does_not_hide_another() -> None:
    src = (
        "a = spark.read.table('a').cache()\n"
        "b = spark.read.table('b')\n"
        "a.count(); a.count()\n"
        "b.count(); b.count()\n"
    )
    findings = _p005(src)
    assert len(findings) == 1
    assert "'b'" in findings[0].impact_summary


def test_pyspark005_persist_call_suppresses() -> None:
    src = "df = spark.read.table('t')\ndf.persist()\ndf.count()\ndf.count()\n"
    assert _p005(src) == []


def test_pyspark005_scopes_are_independent() -> None:
    src = (
        "def f():\n    df = spark.read.table('t')\n    df.count()\n"
        "def g():\n    df = spark.read.table('t')\n    df.count()\n"
    )
    assert _p005(src) == []


# --- tuning learned from running on public repositories ---------------------------------


def test_pyspark005_ignores_functions_module_alias() -> None:
    src = "from pyspark.sql import functions as F\na = F.count('x')\nb = F.count('y')\n"
    assert _p005(src) == []


def test_scanner_skips_performance_rules_in_test_files(tmp_path: Path) -> None:
    from dlt_doctor.scanner import DirectoryScanner

    body = "df = spark.table('t')\ndf.count()\ndf.count()\n"
    (tmp_path / "test_thing.py").write_text(body)
    (tmp_path / "pipeline.py").write_text(body)
    report = DirectoryScanner().scan_directory(tmp_path)
    by_name = {r.pipeline_name: r for r in report.file_reports}
    assert by_name["test_thing.py"].findings == []
    assert any(f.rule_id == "PYSPARK-005" for f in by_name["pipeline.py"].findings)


def test_scanner_reads_utf16_and_latin1_without_parse_failure(tmp_path: Path) -> None:
    from dlt_doctor.scanner import DirectoryScanner

    (tmp_path / "a.py").write_bytes("x = 1\n".encode("utf-16"))
    (tmp_path / "b.py").write_bytes(b"# caf\xe9\nx = 1\n")
    report = DirectoryScanner().scan_directory(tmp_path)
    assert all(not r.findings for r in report.file_reports)
