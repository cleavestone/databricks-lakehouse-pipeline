"""Command-line entry points, run as wheel tasks on Databricks or locally."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
from pathlib import Path

from fmcg_sales_lakehouse.generator import GeneratorConfig, generate_day


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate one day of synthetic FMCG sales files"
    )
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument(
        "--day",
        type=date.fromisoformat,
        default=None,
        help="YYYY-MM-DD, defaults to today (UTC)",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--n-orders", type=int, default=500)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    day = args.day or datetime.now(timezone.utc).date()
    config = GeneratorConfig(seed=args.seed, n_orders=args.n_orders)
    for path in generate_day(args.output_dir, day, config):
        print(f"wrote {path}")