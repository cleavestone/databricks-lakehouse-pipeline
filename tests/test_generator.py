from datetime import date

from fmcg_sales_lakehouse.generator import (
    ORDER_FIELDS,
    GeneratorConfig,
    build_outlets,
    build_products,
    generate_day,
    generate_orders,
)

DAY = date(2026, 11, 27)


def make_orders(day=DAY, **overrides):
    config = GeneratorConfig(**overrides)
    products = build_products(config)
    outlets = build_outlets(config)
    return generate_orders(config, products, outlets, day)


def test_same_seed_and_day_give_identical_rows():
    assert make_orders() == make_orders()


def test_different_days_give_different_rows():
    assert make_orders() != make_orders(day=date(2026, 11, 28))


def test_duplicates_are_exact_copies_of_existing_orders():
    rows = make_orders(n_orders=500, duplicate_rate=0.02, null_rate=0.0)
    assert len(rows) == 510
    assert len({r["order_id"] for r in rows}) == 500


def test_zero_rates_produce_clean_data():
    rows = make_orders(duplicate_rate=0.0, null_rate=0.0, late_rate=0.0)
    assert len(rows) == 500
    assert len({r["order_id"] for r in rows}) == 500
    assert all(r["outlet_id"] != "" and r["quantity"] != "" for r in rows)
    assert all(r["order_ts"].startswith("2026-11-27") for r in rows)


def test_full_null_rate_blanks_a_field_in_every_row():
    rows = make_orders(duplicate_rate=0.0, null_rate=1.0)
    assert all(r["outlet_id"] == "" or r["quantity"] == "" for r in rows)


def test_late_orders_carry_earlier_timestamps():
    rows = make_orders(late_rate=1.0, duplicate_rate=0.0, null_rate=0.0)
    assert all(not r["order_ts"].startswith("2026-11-27") for r in rows)


def test_generate_day_writes_expected_files(tmp_path):
    paths = generate_day(tmp_path, DAY)
    names = sorted(p.relative_to(tmp_path).as_posix() for p in paths)
    assert names == [
        "orders/orders_2026-11-27.csv",
        "reference/outlets.csv",
        "reference/products.csv",
    ]
    header = (tmp_path / "orders" / "orders_2026-11-27.csv").read_text().splitlines()[0]
    assert header == ",".join(ORDER_FIELDS)


def test_generate_day_is_idempotent(tmp_path):
    path = tmp_path / "orders" / "orders_2026-11-27.csv"
    generate_day(tmp_path, DAY)
    first = path.read_bytes()
    generate_day(tmp_path, DAY)
    assert path.read_bytes() == first