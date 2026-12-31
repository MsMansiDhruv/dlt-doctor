"""Argparse value validators shared by CLI subcommands."""

from __future__ import annotations

import argparse


def positive_int(value: str) -> int:
    n = int(value)
    if n <= 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0 (got {value})")
    return n


def non_negative_int(value: str) -> int:
    n = int(value)
    if n < 0:
        raise argparse.ArgumentTypeError(f"must be 0 or more (got {value})")
    return n


def positive_float(value: str) -> float:
    n = float(value)
    if not n > 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0 (got {value})")
    return n


def hours_per_day(value: str) -> float:
    n = float(value)
    if not 0 < n <= 24:
        raise argparse.ArgumentTypeError(f"must be between 0 and 24 (got {value})")
    return n
