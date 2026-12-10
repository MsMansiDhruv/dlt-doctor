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
    df.withColumn("c1", F.col("a"))
      .withColumn("c2", F.col("b"))
      .withColumn("c3", F.col("c"))
      .withColumn("c4", F.col("d"))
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
    df.withColumn("c1", F.col("a"))
      .withColumn("c2", F.col("b"))
      .withColumn("c3", F.col("c"))
      .withColumn("c4", F.col("d"))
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
