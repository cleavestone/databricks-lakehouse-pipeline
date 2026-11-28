# FMCG Sales Lakehouse on Databricks

![Databricks](https://img.shields.io/badge/Databricks-Asset_Bundles-FF3621)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB)
![Pipelines](https://img.shields.io/badge/Lakeflow-Declarative_Pipelines-0B2026)
![Status](https://img.shields.io/badge/Status-In_progress-yellow)

A production-style data engineering project for a fictional FMCG distributor in Kenya. Raw daily sales files land in cloud storage, are ingested incrementally into Delta tables, and are refined through a medallion architecture (bronze, silver, gold). Everything, including the schema, storage, jobs, pipeline, and deployment, is defined as code and deployed with **Databricks Asset Bundles (DABs)**.

## Why this project exists

I am learning how Databricks is used professionally, beyond the workspace UI. Most tutorials stop at notebooks and clicking through menus. Real data teams do not work that way: they keep everything in Git, review changes in pull requests, deploy the same definition to every environment, test their logic, and automate releases.

This repository is my hands-on way of learning those practices by building a realistic project end to end, one phase at a time, and documenting the decisions along the way.

### What I am learning, and where to find it

| Practice | Where to look |
|---|---|
| Infrastructure as code with Asset Bundles | `databricks.yml`, `resources/` |
| Packaging Python as a wheel and deploying it | `pyproject.toml`, `src/fmcg_sales_lakehouse/` |
| Testing logic locally, without deploying | `tests/` |
| Environments through targets and variables | `databricks.yml` (dev now, prod planned) |
| Incremental ingestion with Auto Loader | `src/pipelines/bronze.py` |
| Data quality rules and a quarantine table | `src/pipelines/silver.py` |
| Deduplication on a stream with an auto CDC flow | `src/pipelines/silver_orders.py` |
| Reference data as materialized views | `src/pipelines/dimensions.py` |
| Business-ready aggregates | `src/pipelines/gold.py` |
| CI/CD with GitHub Actions | planned |

## Architecture

```mermaid
flowchart LR
    subgraph Source["Upstream system (simulated)"]
        GEN["Generator job<br/>Python wheel"]
    end

    subgraph UC["Unity Catalog: workspace.fmcg_sales"]
        LAND[("landing Volume<br/>raw CSV files")]

        subgraph Bronze["Bronze: raw"]
            B["bronze_orders<br/>streaming table"]
        end

        subgraph Silver["Silver: trusted"]
            T["orders_typed<br/>temporary view"]
            V["orders_validated"]
            Q["orders_quarantine"]
            S["silver_orders<br/>one row per order"]
        end

        subgraph Gold["Gold: business-ready"]
            DP["dim_products"]
            DO["dim_outlets"]
            G["gold_daily_sales<br/>materialized view"]
        end
    end

    GEN --> LAND
    LAND -->|Auto Loader| B
    B --> T
    T -->|passes all rules| V
    T -->|fails a rule| Q
    V -->|auto CDC dedupe| S
    LAND -->|batch read| DP
    LAND -->|batch read| DO
    S --> G
    DP --> G
    DO --> G
```

### The tables

| Table | Layer | Type | Purpose |
|---|---|---|---|
| `bronze_orders` | Bronze | Streaming table | Raw rows as received, all text, plus source file and ingestion time |
| `orders_typed` | Silver | Temporary view | Casts text to real types, unparseable values become NULL |
| `orders_validated` | Silver | Streaming table | Rows that pass every data quality rule |
| `orders_quarantine` | Silver | Streaming table | Rows that fail a rule, with the names of the failed rules |
| `silver_orders` | Silver | Streaming table (auto CDC) | One row per order, newest version wins |
| `dim_products` | Gold | Materialized view | Product catalog |
| `dim_outlets` | Gold | Materialized view | Outlet list with region and channel |
| `gold_daily_sales` | Gold | Materialized view | Daily units, orders, and revenue per outlet and product |

## Deployment workflow

```mermaid
flowchart LR
    DEV["Developer<br/>WSL2 and uv"] --> TEST["pytest<br/>local unit tests"]
    TEST --> VAL["bundle validate"]
    VAL --> DEPLOY["bundle deploy -t dev<br/>builds the wheel, uploads files,<br/>creates or updates resources"]
    DEPLOY --> WS[("Databricks workspace<br/>jobs, pipeline, schema, volume")]
    DEV --> GH["GitHub repository<br/>source of truth"]
    GH -.->|planned| CI["GitHub Actions<br/>validate on pull request,<br/>deploy on merge"]
    CI -.-> PROD["bundle deploy -t prod"]
```

Solid lines exist today. Dotted lines are planned.

## The data

The generator produces realistic, deliberately messy data, because a pipeline that only sees clean input proves nothing.

**Files**

- `orders/orders_YYYY-MM-DD.csv`: one file per day (new data arrives daily)
- `reference/products.csv` and `reference/outlets.csv`: small, slow-changing lists

**Order columns:** `order_id`, `outlet_id`, `sku`, `quantity`, `unit_price`, `order_ts`

**Injected problems** (each controlled by a rate in `GeneratorConfig`)

| Problem | Simulates | Handled in |
|---|---|---|
| Duplicate rows | An upstream system re-sending records | `silver_orders` (auto CDC) |
| Blank `outlet_id` or `quantity` | Fields missing at the source | Expectations and quarantine |
| Late-arriving orders | Records with earlier timestamps in a later file | `gold_daily_sales` (event date) |

The generator is **deterministic**: a given seed and day always produce identical files, which makes tests reproducible and reruns safe (idempotent).

## Data quality

Silver applies named rules to every row. Rows that pass go to `orders_validated`. Rows that fail go to `orders_quarantine`, together with the names of the rules they broke, so nothing is silently dropped.

| Rule | Condition |
|---|---|
| `order_id_present` | `order_id` is not null |
| `outlet_id_present` | `outlet_id` is not null |
| `sku_present` | `sku` is not null |
| `quantity_positive` | `quantity` is not null and greater than 0 |
| `unit_price_positive` | `unit_price` is not null and greater than 0 |
| `order_ts_present` | `order_ts` is not null |

The rules are defined once and used for both destinations, so they cannot drift apart. The gold layer adds warning expectations that count orders with an unknown outlet or product.

### Reconciliation checks

Counts must add up across layers. If they do not, rows are going missing.

```sql
-- Every unique order is in silver or in quarantine
SELECT
  (SELECT count(*) FROM silver_orders) AS silver_rows,
  (SELECT count(DISTINCT order_id) FROM orders_quarantine) AS quarantined_orders,
  (SELECT count(DISTINCT order_id) FROM bronze_orders) AS distinct_bronze_orders;
-- silver_rows + quarantined_orders = distinct_bronze_orders

-- Aggregation neither creates nor loses sales
SELECT
  (SELECT sum(units_sold) FROM gold_daily_sales) AS gold_units,
  (SELECT sum(quantity) FROM silver_orders) AS silver_units;
-- gold_units = silver_units
```

## Repository layout

```
.
├── databricks.yml              # bundle entry point: name, variables, artifacts, targets
├── pyproject.toml              # Python package, entry points, test config
├── uv.lock
├── resources/                  # Databricks resources, one file per concern
│   ├── storage.yml             # schema and landing Volume
│   ├── generate_data.yml       # daily data generator job
│   ├── backfill_data.yml       # one-off multi-day backfill job
│   ├── sales_pipeline.yml      # Lakeflow pipeline
│   └── smoke_test.yml          # connectivity check job
├── src/
│   ├── fmcg_sales_lakehouse/   # Python package, built into a wheel
│   │   ├── generator.py        # synthetic data generator (pure Python)
│   │   └── cli.py              # command-line entry point: `generate`
│   ├── pipelines/              # Lakeflow pipeline source
│   │   ├── bronze.py           # bronze_orders
│   │   ├── silver.py           # typing, expectations, quarantine
│   │   ├── silver_orders.py    # deduplication with auto CDC
│   │   ├── dimensions.py       # dim_products, dim_outlets
│   │   └── gold.py             # gold_daily_sales
│   └── smoke_test.py           # notebook-format script
└── tests/                      # unit tests, run locally
```

## Getting started

### Prerequisites

- A Databricks workspace (Free Edition works) with Unity Catalog
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) version 0.205 or higher (the new Go-based CLI, not the legacy pip package)
- [`uv`](https://docs.astral.sh/uv/)
- Python 3.11 or higher

### Setup

```bash
git clone https://github.com/cleavestone/databricks-lakehouse-pipeline.git
cd databricks-lakehouse-pipeline

# Authenticate (opens a browser)
databricks auth login --host https://<your-workspace-url> --profile fmcg-dev

# Point the bundle at your workspace: edit the host under targets.dev in databricks.yml

# Install dependencies and run the tests
uv sync
uv run pytest -v
```

### Deploy and run

```bash
databricks bundle validate
databricks bundle deploy -t dev

# Load 14 days of history into the landing Volume
databricks bundle run backfill_data -t dev

# Build bronze, silver, and gold
databricks bundle run sales_pipeline -t dev
```

Deploying builds the Python wheel automatically (`uv build --wheel`) and uploads it with the bundle files.

To clean up everything the bundle created:

```bash
databricks bundle destroy -t dev
```

## Development workflow

1. Change code locally, then run `uv run pytest -v`. The generator is pure Python, so tests take milliseconds and need no deployment.
2. Run `databricks bundle validate` to check the configuration.
3. Run `databricks bundle deploy -t dev` and trigger the relevant job or pipeline.
4. Commit and push.

Local code and deployed code are separate: a change only reaches Databricks after a deploy.

## Design decisions

- **Code ships as a wheel, not as copied notebooks.** The exact package that the tests exercise is what runs on Databricks.
- **The generator has no Spark dependency.** It runs and is tested locally, then runs unchanged on Databricks, where a Volume path behaves like an ordinary folder.
- **Notebooks are stored as `.py` files.** Diffs stay readable in pull requests and no output pollutes Git history.
- **Resources reference each other instead of repeating names.** For example, the Volume path is built from the schema resource, so the dev prefix flows through automatically.
- **Bronze keeps data raw.** All columns stay as text, nothing is dropped or fixed, and each row records its source file and ingestion time. Silver can always be rebuilt from bronze.
- **Auto Loader provides incremental ingestion.** Each file is read exactly once, so adding a day of data does not reprocess history.
- **Bad rows are quarantined, not dropped.** The same rules decide both destinations, and a count check proves nothing vanished.
- **`try_cast` instead of `cast`.** One unparseable value becomes a NULL that the rules catch, instead of failing the whole pipeline.
- **Auto CDC for deduplication.** Streaming `DISTINCT` is unsupported and `dropDuplicates` needs unbounded state. Auto CDC keeps the newest version per key, so it also handles corrected re-sends, not just exact duplicates.
- **Gold uses materialized views.** Silver is updated in place, which streaming reads do not tolerate, and late orders must correct past dates.
- **Event date, not arrival date.** Sales are reported on the day the order happened, not the day its file arrived.
- **Left joins with an `Unknown` label.** Orphan keys become visible and counted instead of silently dropping revenue.
- **One workspace, separate environments by schema.** Free Edition provides a single workspace, so environments will be separated by schema and deploy identity instead of separate workspaces.

## Known limitations

- Auto Loader does not re-read a file it has already ingested, even if the file is later overwritten. Sources are expected to write new, uniquely named files.
- The generator rewrites the reference files on every run. This is harmless because the content is identical, but it is wasteful.
- Outlet and product data never changes, so there is no slowly changing dimension yet.

## Roadmap

- [x] Bundle skeleton, authentication, smoke-test job
- [x] Schema and landing Volume as code, with bundle variables
- [x] Synthetic data generator with unit tests, packaged as a wheel
- [x] Generator and backfill jobs
- [x] Bronze layer with Auto Loader
- [x] Silver layer: typing, expectations, quarantine, deduplication
- [x] Gold layer: dimensions and daily sales
- [ ] Scheduling, and a `prod` target with its own deploy identity
- [ ] Integration tests against the dev target
- [ ] GitHub Actions: validate on pull requests, deploy on merge
- [ ] Drift handling, monitoring, and cost notes