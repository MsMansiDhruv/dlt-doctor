"""Handler for 'dlt-doctor mcp' subcommand."""

from __future__ import annotations

import argparse
import os

from dlt_doctor.mcp_server import serve_http, serve_stdio


def register_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "mcp",
        help="Start a Model Context Protocol (MCP) server exposing dlt-doctor tools",
    )
    parser.add_argument(
        "--transport",
        choices=["stdio", "http"],
        default="stdio",
        help="stdio (default) for local clients; http for Databricks Apps and Genie Code",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="HTTP bind address (default 127.0.0.1; use 0.0.0.0 inside Databricks Apps)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="HTTP port (default: $DATABRICKS_APP_PORT, else 8000)",
    )
    parser.add_argument("--path", default="/mcp", help="HTTP endpoint path (default /mcp)")


def handle(args: argparse.Namespace) -> int:
    if getattr(args, "transport", "stdio") == "http":
        port = (
            args.port
            if args.port is not None
            else int(os.environ.get("DATABRICKS_APP_PORT", "8000"))
        )
        return serve_http(args.host, port, args.path)
    return serve_stdio()
