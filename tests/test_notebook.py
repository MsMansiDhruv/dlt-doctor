"""Tests for Jupyter and Databricks notebook parsing."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dlt_doctor.notebook import extract_notebook_code, is_notebook_file


def test_is_notebook_file() -> None:
    assert is_notebook_file("pipeline.ipynb") is True
    assert is_notebook_file(Path("sub/dir/notebook.IPYNB")) is True
    assert is_notebook_file("pipeline.py") is False
    assert is_notebook_file("query.sql") is False


def test_extract_notebook_code(tmp_path: Path) -> None:
    nb_content = {
        "cells": [
            {
                "cell_type": "markdown",
                "source": ["# Silver Orders Ingestion\n", "Documentation cell\n"],
            },
            {
                "cell_type": "code",
                "source": [
                    "%pip install dlt-doctor\n",
                    "import dlt\n",
                    "from pyspark.sql import functions as F\n",
                ],
            },
            {
                "cell_type": "code",
                "source": (
                    "@dlt.table\n"
                    "def silver_orders():\n"
                    "    return spark.readStream.table('bronze_orders')\n"
                ),
            },
        ],
        "metadata": {},
        "nbformat": 4,
        "nbformat_minor": 2,
    }

    nb_file = tmp_path / "test_pipeline.ipynb"
    nb_file.write_text(json.dumps(nb_content), encoding="utf-8")

    code = extract_notebook_code(nb_file)
    assert "# [magic skipped] %pip install dlt-doctor" in code
    assert "import dlt" in code
    assert "def silver_orders():" in code


def test_extract_notebook_missing_file() -> None:
    with pytest.raises(FileNotFoundError):
        extract_notebook_code("non_existent_notebook.ipynb")


def test_extract_notebook_invalid_json(tmp_path: Path) -> None:
    corrupted_file = tmp_path / "corrupted.ipynb"
    corrupted_file.write_text("NOT A VALID JSON", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid JSON"):
        extract_notebook_code(corrupted_file)


def test_databricks_source_notebook_shell_escapes_are_not_syntax_errors(tmp_path: Path) -> None:
    """`!pip install` in a Databricks .py notebook cell must not raise SYNTAX-001."""
    from dlt_doctor.catalyst import PlanDoctor
    from dlt_doctor.notebook import parse_notebook_cells

    nb = tmp_path / "nb.py"
    nb.write_text(
        "# Databricks notebook source\n"
        "!pip install faker\n"
        "!/databricks/python3/bin/python -m pip install --upgrade pip\n"
        "\n"
        "# COMMAND ----------\n"
        "\n"
        "x = 1\n"
    )
    cells = parse_notebook_cells(nb)
    python_cells = [c for c in cells if c.cell_type == "python"]
    assert python_cells
    for cell in python_cells:
        findings = PlanDoctor().analyze_source_code(cell.source_code)
        assert not [f for f in findings if f.rule_id == "SYNTAX-001"]


def _syntax_findings(path: Path) -> list:
    from dlt_doctor.catalyst import PlanDoctor
    from dlt_doctor.notebook import parse_notebook_cells

    out = []
    for cell in parse_notebook_cells(path):
        if cell.cell_type == "python":
            out += [
                f
                for f in PlanDoctor().analyze_source_code(cell.source_code)
                if f.rule_id == "SYNTAX-001"
            ]
    return out


def _ipynb(tmp_path: Path, cells: list[str], language: str = "python") -> Path:
    nb = {
        "cells": [{"cell_type": "code", "source": c.splitlines(keepends=True)} for c in cells],
        "metadata": {"language_info": {"name": language}},
    }
    p = tmp_path / "nb.ipynb"
    p.write_text(json.dumps(nb))
    return p


def test_ipynb_non_python_cell_magics_are_skipped(tmp_path: Path) -> None:
    p = _ipynb(
        tmp_path,
        [
            "%sh\nls -lh $DIR | head -5\n",
            "%scala\nval x = Seq(1, 2)\n",
            '%%mosaic_kepler\nneighbourhoods "geom" "geometry"\n',
            "x = 1\n",
        ],
    )
    assert _syntax_findings(p) == []


def test_ipynb_scala_kernel_cells_are_skipped(tmp_path: Path) -> None:
    p = _ipynb(tmp_path, ['val df = spark.read.table("t")\ndf.show()\n'], language="scala")
    assert _syntax_findings(p) == []


def test_magic_inside_if_block_keeps_block_valid(tmp_path: Path) -> None:
    nb = tmp_path / "nb.py"
    nb.write_text(
        "# Databricks notebook source\n"
        'if dbutils.widgets.get("ref") != "":\n'
        "    %pip install foo\n"
        "else:\n"
        "    %pip install bar\n"
    )
    assert _syntax_findings(nb) == []


def test_inline_shell_capture_is_not_a_syntax_error(tmp_path: Path) -> None:
    p = _ipynb(tmp_path, ["size = ! du -m data | cut -f1\nprint(size)\n"])
    assert _syntax_findings(p) == []


def test_real_syntax_error_in_python_cell_is_still_reported(tmp_path: Path) -> None:
    p = _ipynb(tmp_path, ["del = 400\n"])
    assert len(_syntax_findings(p)) == 1
