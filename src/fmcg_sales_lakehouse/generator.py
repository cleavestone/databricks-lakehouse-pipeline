"""Synthetic FMCG distributor data generator.

Pure Python, no Spark: runs locally for tests and on Databricks for real.
Every random choice is seeded, so a given seed and day always give the same data.
"""

from __future__ import annotations

import csv
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

CATALOG = {
    "Beverages": ["Soda 500ml", "Juice 1L", "Mineral Water 1L", "Energy Drink 300ml"],
    "Staples": ["Maize Flour 2kg", "Rice 2kg", "Sugar 1kg", "Cooking Oil 1L"],
    "Household": ["Laundry Soap 1kg", "Dish Soap 500ml", "Toilet Tissue 4pk"],
    "Personal Care": ["Toothpaste 100ml", "Body Lotion 400ml", "Bathing Soap 175g"],
}
REGIONS = ["Nairobi", "Central", "Coast", "Rift Valley", "Western", "Nyanza"]
CHANNELS = ["Kiosk", "Supermarket", "Wholesale", "Mini-mart"]

PRODUCT_FIELDS = ["sku", "product_name", "category", "unit_price"]
OUTLET_FIELDS = ["outlet_id", "outlet_name", "region", "channel"]
ORDER_FIELDS = ["order_id", "outlet_id", "sku", "quantity", "unit_price", "order_ts"]


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    n_outlets: int = 120
    n_orders: int = 500
    duplicate_rate: float = 0.02
    null_rate: float = 0.01
    late_rate: float = 0.05


def build_products(config: GeneratorConfig) -> list[dict]:
    rng = random.Random(f"{config.seed}-products")
    products = []
    n = 0
    for category, names in CATALOG.items():
        for name in names:
            n += 1
            products.append(
                {
                    "sku": f"SKU-{n:04d}",
                    "product_name": name,
                    "category": category,
                    "unit_price": rng.randrange(40, 900, 5),
                }
            )
    return products


def build_outlets(config: GeneratorConfig) -> list[dict]:
    rng = random.Random(f"{config.seed}-outlets")
    return [
        {
            "outlet_id": f"OUT-{i:04d}",
            "outlet_name": f"Outlet {i:04d}",
            "region": rng.choice(REGIONS),
            "channel": rng.choice(CHANNELS),
        }
        for i in range(1, config.n_outlets + 1)
    ]


def generate_orders(
    config: GeneratorConfig, products: list[dict], outlets: list[dict], day: date
) -> list[dict]:
    rng = random.Random(f"{config.seed}-orders-{day.isoformat()}")
    rows = []
    for i in range(config.n_orders):
        product = rng.choice(products)
        outlet = rng.choice(outlets)

        order_date = day
        if rng.random() < config.late_rate:
            order_date = day - timedelta(days=rng.randint(1, 3))
        order_ts = datetime.combine(order_date, datetime.min.time()) + timedelta(
            seconds=rng.randint(6 * 3600, 20 * 3600)
        )

        rows.append(
            {
                "order_id": f"ORD-{day:%Y%m%d}-{i:05d}",
                "outlet_id": outlet["outlet_id"],
                "sku": product["sku"],
                "quantity": rng.randint(1, 48),
                "unit_price": product["unit_price"],
                "order_ts": order_ts.isoformat(),
            }
        )

    for row in rows:
        if rng.random() < config.null_rate:
            row[rng.choice(["outlet_id", "quantity"])] = ""

    n_duplicates = int(len(rows) * config.duplicate_rate)
    rows.extend(dict(row) for row in rng.sample(rows, n_duplicates))
    rng.shuffle(rows)
    return rows


def _write_csv(rows: list[dict], fieldnames: list[str], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_day(
    output_dir: Path, day: date, config: GeneratorConfig = GeneratorConfig()
) -> list[Path]:
    """Write reference files plus one orders file for `day`. Safe to re-run."""
    products = build_products(config)
    outlets = build_outlets(config)
    orders = generate_orders(config, products, outlets, day)

    targets = [
        (products, PRODUCT_FIELDS, output_dir / "reference" / "products.csv"),
        (outlets, OUTLET_FIELDS, output_dir / "reference" / "outlets.csv"),
        (orders, ORDER_FIELDS, output_dir / "orders" / f"orders_{day.isoformat()}.csv"),
    ]
    for rows, fieldnames, path in targets:
        _write_csv(rows, fieldnames, path)
    return [path for _, _, path in targets]