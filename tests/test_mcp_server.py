"""Unit tests for dlt-doctor Model Context Protocol (MCP) stdio server."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

from dlt_doctor.cli.main import build_parser
from dlt_doctor.mcp_server import SUPPORTED_PROTOCOL_VERSION, handle_message, serve_stdio


def test_initialize_and_ping() -> None:
    resp = handle_message({"jsonrpc": "2.0", "id": 1, "method": "initialize"})
    assert resp is not None
    assert resp["result"]["protocolVersion"] == SUPPORTED_PROTOCOL_VERSION
    assert resp["result"]["serverInfo"]["name"] == "dlt-doctor"
    assert "tools" in resp["result"]["capabilities"]
    assert "resources" in resp["result"]["capabilities"]

    ping_resp = handle_message({"jsonrpc": "2.0", "id": 2, "method": "ping"})
    assert ping_resp == {"jsonrpc": "2.0", "id": 2, "result": {}}


def test_notification_returns_none() -> None:
    resp = handle_message({"jsonrpc": "2.0", "method": "notifications/initialized"})
    assert resp is None


def test_tools_list_exposes_expected_tools() -> None:
    resp = handle_message({"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
    assert resp is not None
    tools = resp["result"]["tools"]
    names = {t["name"] for t in tools}
    assert names == {
        "analyze_pyspark_source",
        "analyze_sql_source",
        "scan_pipeline_directory",
        "forecast_dbu_cost",
        "audit_compaction_debt",
        "analyze_notebook_source",
        "heal_dlt_source",
        "generate_late_data_merge",
        "generate_cdc_merge",
        "audit_unity_catalog_migration",
    }


def test_tool_analyze_pyspark_source() -> None:
    bad_code = (
        "import dlt\n"
        "@dlt.table\n"
        "@dlt.expect_or_drop('valid_id', 'id IS NOT NULL')\n"
        "def bronze():\n"
        "    return spark.read.parquet('/mnt/raw').collect()\n"
    )
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "analyze_pyspark_source",
                "arguments": {"source_code": bad_code, "file_name": "bronze.py"},
            },
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False
    payload = json.loads(resp["result"]["content"][0]["text"])
    assert payload["file_name"] == "bronze.py"
    assert payload["finding_count"] >= 1


def test_tool_analyze_sql_source() -> None:
    sql_code = (
        "CREATE OR REFRESH STREAMING TABLE orders_clean (\n"
        "  CONSTRAINT valid_amount EXPECT (amount > 0) ON VIOLATION DROP ROW\n"
        ") AS SELECT * FROM STREAM(LIVE.orders_raw);"
    )
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "analyze_sql_source",
                "arguments": {"sql_code": sql_code},
            },
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False
    payload = json.loads(resp["result"]["content"][0]["text"])
    assert "findings" in payload


def test_tool_scan_pipeline_directory(tmp_path: Path) -> None:
    (tmp_path / "etl.py").write_text(
        "df = spark.read.table('orders')\nrows = df.collect()\n",
        encoding="utf-8",
    )
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "scan_pipeline_directory",
                "arguments": {"directory_path": str(tmp_path)},
            },
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False
    payload = json.loads(resp["result"]["content"][0]["text"])
    assert payload["total_files_scanned"] >= 1


def test_tool_forecast_dbu_cost() -> None:
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "forecast_dbu_cost",
                "arguments": {
                    "files_per_hour": 500,
                    "avg_file_mb": 20.0,
                    "is_continuous_streaming": True,
                },
            },
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False
    payload = json.loads(resp["result"]["content"][0]["text"])
    assert payload["daily_ingestion_gb"] > 0
    assert payload["recommended_tier"]


def test_tool_audit_compaction_debt() -> None:
    small_files = [1_000_000] * 50  # 50 x 1MB files
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "audit_compaction_debt",
                "arguments": {
                    "table_name": "main.gold.orders",
                    "file_sizes_bytes": small_files,
                },
            },
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False
    payload = json.loads(resp["result"]["content"][0]["text"])
    assert payload["has_compaction_debt"] is True
    assert "OPTIMIZE main.gold.orders" in payload["recommended_optimize_sql"]


def test_resources_list_and_read() -> None:
    list_resp = handle_message({"jsonrpc": "2.0", "id": 9, "method": "resources/list"})
    assert list_resp is not None
    assert list_resp["result"]["resources"][0]["uri"] == "dlt-doctor://rules"

    read_resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 10,
            "method": "resources/read",
            "params": {"uri": "dlt-doctor://rules"},
        }
    )
    assert read_resp is not None
    rules = json.loads(read_resp["result"]["contents"][0]["text"])
    assert len(rules) >= 5


def test_error_handling_and_serve_stdio() -> None:
    unknown_tool = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {"name": "nonexistent", "arguments": {}},
        }
    )
    assert unknown_tool is not None
    assert unknown_tool["error"]["code"] == -32602

    missing_arg = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {"name": "analyze_pyspark_source", "arguments": {}},
        }
    )
    assert missing_arg is not None
    assert missing_arg["result"]["isError"] is True

    stdin = io.StringIO(
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"})
        + "\n{bad json\n"
        + json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"})
        + "\n"
    )
    stdout = io.StringIO()
    rc = serve_stdio(stdin=stdin, stdout=stdout)
    assert rc == 0
    lines = stdout.getvalue().strip().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["result"] == {}
    assert json.loads(lines[1])["error"]["code"] == -32700


def test_cli_mcp_subcommand_registered() -> None:
    args = build_parser().parse_args(["mcp"])
    assert args.command == "mcp"


def _call(name: str, args: dict) -> dict:
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {"name": name, "arguments": args},
        }
    )
    assert resp is not None
    assert resp["result"]["isError"] is False, resp
    return json.loads(resp["result"]["content"][0]["text"])


def test_initialize_negotiates_newer_protocol_version() -> None:
    resp = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"},
        }
    )
    assert resp is not None
    assert resp["result"]["protocolVersion"] == "2025-06-18"
    unknown = handle_message(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "1999-01-01"},
        }
    )
    assert unknown is not None
    assert unknown["result"]["protocolVersion"] == SUPPORTED_PROTOCOL_VERSION


def test_tool_analyze_notebook_source_reports_cell_locations() -> None:
    nb = (
        "# Databricks notebook source\n"
        "!pip install faker\n"
        "\n"
        "# COMMAND ----------\n"
        "\n"
        "from pyspark.sql import functions as F\n"
        "df = spark.table('t')\n"
        "df.count()\n"
        "df.count()\n"
        "\n"
        "# COMMAND ----------\n"
        "\n"
        "# MAGIC %sh\n"
        "# MAGIC ls -l\n"
    )
    out = _call("analyze_notebook_source", {"notebook_source": nb})
    rules = {f["rule_id"] for f in out["findings"]}
    assert "PYSPARK-005" in rules
    assert "SYNTAX-001" not in rules
    assert any(f["location"].startswith("Cell ") for f in out["findings"])


def test_tool_heal_dlt_source_returns_diff() -> None:
    src = (
        "import dlt\n\n"
        "@dlt.table\n"
        "@dlt.expect_or_drop('valid', 'id IS NOT NULL')\n"
        "def silver():\n"
        "    return dlt.read_stream('bronze')\n"
    )
    out = _call("heal_dlt_source", {"source_code": src})
    assert out["can_heal"] is True
    assert out["tables_healed"]
    assert "quarantine" in out["healed_code"]


def test_tool_generate_late_data_merge_is_bounded() -> None:
    out = _call(
        "generate_late_data_merge",
        {
            "target_table": "main.sales.orders",
            "source_table": "main.sales.orders_fix",
            "late_date_iso": "2025-03-01",
            "window_size_days": 7,
            "partition_col": "event_date",
            "match_key": ["id"],
        },
    )
    assert out["window_end"] == "2025-03-07"
    assert "BETWEEN '2025-03-01' AND '2025-03-07'" in out["merge_sql"]


def test_tool_generate_cdc_merge_dedups() -> None:
    out = _call(
        "generate_cdc_merge",
        {"target_table": "main.sales.customers", "primary_keys": ["id"], "source_is_cdf": False},
    )
    assert "row_number" in out["microbatch_dedup_code"].lower()
    assert "MERGE INTO" in out["scd1_merge_sql"]


def test_http_transport_round_trip() -> None:
    import threading
    import urllib.error
    import urllib.request

    from dlt_doctor.mcp_server import make_http_server

    server = make_http_server("127.0.0.1", 0, "/mcp")
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    try:

        def post(body: bytes, path: str = "/mcp") -> tuple[int, bytes]:
            req = urllib.request.Request(base + path, data=body, method="POST")
            try:
                with urllib.request.urlopen(req) as r:
                    return r.status, r.read()
            except urllib.error.HTTPError as e:
                return e.code, e.read()

        status, data = post(
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode()
        )
        assert status == 200
        assert len(json.loads(data)["result"]["tools"]) == 10

        status, data = post(
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}).encode()
        )
        assert (status, data) == (202, b"")

        assert post(b"{not json")[0] == 400
        assert post(b"{}", "/elsewhere")[0] == 404

        with urllib.request.urlopen(base + "/health") as r:
            assert json.loads(r.read())["status"] == "ok"
        try:
            urllib.request.urlopen(base + "/mcp")
            raise AssertionError("GET /mcp should be 405")
        except urllib.error.HTTPError as e:
            assert e.code == 405

        # Databricks probes with OPTIONS before registering a server.
        opts = urllib.request.Request(base + "/mcp", method="OPTIONS")
        with urllib.request.urlopen(opts) as r:
            assert r.status == 204
            assert "POST" in r.headers["Allow"]
            assert r.headers["Access-Control-Allow-Origin"] is None

        ok = urllib.request.Request(
            base + "/mcp",
            method="OPTIONS",
            headers={"Origin": "https://dbc-1.cloud.databricks.com"},
        )
        with urllib.request.urlopen(ok) as r:
            assert r.headers["Access-Control-Allow-Origin"] == "https://dbc-1.cloud.databricks.com"
        pre = urllib.request.Request(
            base + "/mcp",
            method="OPTIONS",
            headers={
                "Origin": "https://dbc-1.cloud.databricks.com",
                "Access-Control-Request-Headers": "content-type, x-custom-thing",
            },
        )
        with urllib.request.urlopen(pre) as r:
            assert r.headers["Access-Control-Allow-Headers"] == "content-type, x-custom-thing"
        head = urllib.request.Request(base + "/", method="HEAD")
        with urllib.request.urlopen(head) as r:
            assert r.status == 200
        evil = urllib.request.Request(
            base + "/mcp", method="OPTIONS", headers={"Origin": "https://evil.example.com"}
        )
        with urllib.request.urlopen(evil) as r:
            assert r.headers["Access-Control-Allow-Origin"] is None
    finally:
        server.shutdown()
        server.server_close()


def _check_schema(value: object, schema: dict, path: str = "$") -> list[str]:
    """Tiny JSON Schema checker (type, enum, required, properties, items)."""
    errors: list[str] = []
    types: dict[str, Any] = {
        "object": dict,
        "array": list,
        "string": str,
        "boolean": bool,
        "number": (int, float),
        "integer": int,
        "null": type(None),
    }
    expected = schema.get("type")
    allowed = [expected] if isinstance(expected, str) else list(expected or [])
    if allowed and not any(
        isinstance(value, types[a]) and not (isinstance(value, bool) and a in ("integer", "number"))
        for a in allowed
    ):
        return [f"{path}: expected {expected}, got {type(value).__name__}"]
    if "enum" in schema and value not in schema["enum"]:
        errors.append(f"{path}: {value!r} not in {schema['enum']}")
    if isinstance(value, dict) and "object" in allowed:
        for key in schema.get("required", []):
            if key not in value:
                errors.append(f"{path}: missing required '{key}'")
        for key, sub in schema.get("properties", {}).items():
            if key in value:
                errors.extend(_check_schema(value[key], sub, f"{path}.{key}"))
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            errors.extend(_check_schema(item, schema["items"], f"{path}[{i}]"))
    return errors


def test_structured_content_matches_declared_output_schema(tmp_path: Path) -> None:
    """Tools with an outputSchema must return structuredContent that validates against it."""
    (tmp_path / "etl.py").write_text(
        "df = spark.read.table('orders')\nrows = df.collect()\n", encoding="utf-8"
    )
    udf_code = "from pyspark.sql.functions import udf\n@udf('string')\ndef f(x):\n    return x\n"
    cases = {
        "analyze_pyspark_source": {"source_code": udf_code},
        "analyze_sql_source": {
            "sql_code": "CREATE OR REFRESH STREAMING TABLE t ("
            "CONSTRAINT c EXPECT (a > 0) ON VIOLATION DROP ROW) AS SELECT * FROM STREAM(LIVE.s);"
        },
        "scan_pipeline_directory": {"directory_path": str(tmp_path)},
        "forecast_dbu_cost": {"files_per_hour": 500, "avg_file_mb": 20.0},
        "audit_compaction_debt": {
            "table_name": "main.gold.orders",
            "file_sizes_bytes": [1_000_000] * 50,
        },
    }
    tools = {
        t["name"]: t
        for t in handle_message({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"][
            "tools"
        ]
    }
    declared = {n for n, t in tools.items() if "outputSchema" in t}
    assert declared == set(cases)
    for name, args in cases.items():
        resp = handle_message(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": name, "arguments": args},
            }
        )
        result = resp["result"]
        assert result["isError"] is False, name
        assert "structuredContent" in result, name
        assert _check_schema(result["structuredContent"], tools[name]["outputSchema"]) == [], name
        assert json.loads(result["content"][0]["text"]) == result["structuredContent"], name


def _raw_call(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    msg = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }
    resp = handle_message(msg)
    assert resp is not None
    return resp["result"]  # type: ignore[no-any-return]


def test_missing_required_argument_has_clear_message() -> None:
    result = _raw_call("analyze_pyspark_source", {})
    assert result["isError"] is True
    assert "Missing required argument" in result["content"][0]["text"]
    assert "source_code" in result["content"][0]["text"]


def test_scan_directory_respects_allowed_roots(tmp_path: Path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    allowed = tmp_path / "ok"
    allowed.mkdir()
    (allowed / "a.py").write_text("x = 1\n")
    other = tmp_path / "other"
    other.mkdir()
    monkeypatch.setenv("DLT_DOCTOR_SCAN_ROOTS", str(allowed))

    ok = _raw_call("scan_pipeline_directory", {"directory_path": str(allowed)})
    assert ok["isError"] is False
    blocked = _raw_call("scan_pipeline_directory", {"directory_path": str(other)})
    assert blocked["isError"] is True
    assert "outside" in blocked["content"][0]["text"]
    traversal = _raw_call(
        "scan_pipeline_directory", {"directory_path": str(allowed / ".." / "other")}
    )
    assert traversal["isError"] is True


def test_scan_directory_reports_relative_paths(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    (tmp_path / "a" / "p.py").write_text("x = 1\n")
    (tmp_path / "b" / "p.py").write_text("x = 1\n")
    result = _raw_call("scan_pipeline_directory", {"directory_path": str(tmp_path)})
    names = (
        {r["pipeline_name"] for r in result["structuredContent"]["file_reports"]}
        if "structuredContent" in result
        else {r["pipeline_name"] for r in json.loads(result["content"][0]["text"])["file_reports"]}
    )
    assert names == {"a/p.py", "b/p.py"}


def test_tool_audit_unity_catalog_migration() -> None:
    result = _raw_call(
        "audit_unity_catalog_migration",
        {
            "source_code": 'df = spark.read.parquet("/mnt/raw/x")\nt = spark.sql("select 1 from hive_metastore.a.b")\n',
            "target_catalog": "prod",
        },
    )
    assert result["isError"] is False
    payload = json.loads(result["content"][0]["text"])
    ids = {f["rule_id"] for f in payload["findings"]}
    assert ids == {"UC-001", "UC-002"}
    assert payload["table_mapping"]["hive_metastore.a.b"] == "prod.a.b"
    assert payload["finding_count"] == 2
