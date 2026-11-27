from pathlib import Path

import pytest

from fmcg_sales_lakehouse.cli import main, parse_args


def test_parse_args_defaults():
    args = parse_args(["--output-dir", "/tmp/x"])
    assert args.output_dir == Path("/tmp/x")
    assert args.day is None
    assert args.days == 1
    assert args.n_orders == 500


def test_main_writes_files_for_the_given_day(tmp_path):
    main(["--output-dir", str(tmp_path), "--day", "2026-11-28"])
    assert (tmp_path / "orders" / "orders_2026-11-28.csv").exists()


def test_days_generates_consecutive_files_ending_on_day(tmp_path):
    main(["--output-dir", str(tmp_path), "--day", "2026-11-28", "--days", "3"])
    names = sorted(p.name for p in (tmp_path / "orders").iterdir())
    assert names == [
        "orders_2026-11-26.csv",
        "orders_2026-11-27.csv",
        "orders_2026-11-28.csv",
    ]


def test_days_must_be_positive(tmp_path):
    with pytest.raises(SystemExit):
        parse_args(["--output-dir", str(tmp_path), "--days", "0"])