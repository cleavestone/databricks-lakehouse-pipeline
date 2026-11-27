from pathlib import Path

from fmcg_sales_lakehouse.cli import main, parse_args


def test_parse_args_defaults():
    args = parse_args(["--output-dir", "/tmp/x"])
    assert args.output_dir == Path("/tmp/x")
    assert args.day is None
    assert args.n_orders == 500


def test_main_writes_files_for_the_given_day(tmp_path):
    main(["--output-dir", str(tmp_path), "--day", "2026-11-28"])
    assert (tmp_path / "orders" / "orders_2026-11-28.csv").exists()