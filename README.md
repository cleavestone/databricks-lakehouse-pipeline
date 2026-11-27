# FMCG Sales Lakehouse on Databricks

A production-style data engineering project for a fictional FMCG distributor in Kenya. Raw daily sales files land in cloud storage, get ingested incrementally into Delta tables, and are refined through a medallion architecture. Everything, including infrastructure, jobs, pipelines, and deployment, is defined as code and deployed with **Databricks Asset Bundles (DABs)**.

The goal is to show how professional teams work on Databricks: version-controlled code, reviewable changes, reproducible environments, tested logic, and automated deployment, instead of clicking through the workspace UI.

## Architecture

```
generator job (Python wheel)
        |   writes daily CSV files
        v
landing Volume  (Unity Catalog, raw files)
        |   Auto Loader reads each new file once
        v
bronze_orders   (streaming table: raw text plus lineage columns)
        |
        v
silver_orders   (typed, deduplicated, validated)       [planned]
        |
        v
gold tables     (daily sales by outlet, product, region) [planned]
```

## Tech stack

- **Platform:** Databricks (Free Edition, serverless compute), Unity Catalog, Delta Lake
- **Ingestion and transformation:** Lakeflow Declarative Pipelines, Auto Loader
- **Deployment:** Databricks Asset Bundles, Databricks CLI
- **Language and tooling:** Python 3.11+, `uv`, pytest
- **CI/CD:** GitHub Actions (planned)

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
│   ├── pipelines/
│   │   └── bronze.py           # bronze_orders streaming table
│   └── smoke_test.py           # notebook-format script
└── tests/                      # unit tests, run locally
```

## Resources managed by the bundle

| Resource | Type | Purpose |
|---|---|---|
| `fmcg_sales` | Schema | Namespace for all project tables |
| `landing` | Volume | Landing zone for raw files from upstream systems |
| `generate-sales-data` | Job | Generates today's order and reference files |
| `backfill-sales-data` | Job | Generates 14 days of history in one run |
| `sales-pipeline` | Pipeline | Ingests and transforms data into Delta tables |
| `smoke-test` | Job | Verifies the deployment pipeline works end to end |

In the `dev` target, development mode prefixes resource names with the deploying user and pauses schedules, so experiments never collide with other environments.

## The data

The generator produces realistic, deliberately messy data, because a pipeline that only sees clean input proves nothing.

**Files**

- `orders/orders_YYYY-MM-DD.csv`: one file per day (new data arrives daily)
- `reference/products.csv` and `reference/outlets.csv`: slow-changing reference lists

**Order columns:** `order_id`, `outlet_id`, `sku`, `quantity`, `unit_price`, `order_ts`

**Injected problems** (each controlled by a rate in `GeneratorConfig`)

| Problem | Simulates | Handled in |
|---|---|---|
| Duplicate rows | An upstream system re-sending records | Silver |
| Blank `outlet_id` or `quantity` | Fields missing at the source | Silver (expectations) |
| Late-arriving orders | Records with earlier timestamps in today's file | Incremental logic |

The generator is **deterministic**: a given seed and day always produce identical files, which makes tests reproducible and reruns safe (idempotent).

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

# Ingest it into the bronze table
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

Local code and the deployed code are separate: a change only reaches Databricks after a deploy.

## Design decisions

- **Code ships as a wheel, not as copied notebooks.** The exact package that the tests exercise is what runs on Databricks.
- **The generator has no Spark dependency.** It runs and is tested locally, then runs unchanged on Databricks, where a Volume path behaves like an ordinary folder.
- **Notebooks are stored as `.py` files.** Diffs stay readable in pull requests and no output pollutes Git history.
- **Resources reference each other instead of repeating names.** For example, the Volume path is built from the schema resource, so the dev prefix flows through automatically.
- **Bronze keeps data raw.** All columns stay as text, nothing is dropped or fixed, and each row records its source file and ingestion time. Silver can always be rebuilt from bronze.
- **Auto Loader provides incremental ingestion.** Each file is read exactly once, so adding a day of data does not reprocess history.
- **One workspace, separate environments by schema.** Free Edition provides a single workspace, so environments will be separated by schema and deploy identity instead of separate workspaces.

## Known limitations

- Auto Loader does not re-read a file it has already ingested, even if the file is later overwritten. Sources are expected to write new, uniquely named files.
- The generator rewrites the reference files on every run. This is harmless because the content is identical, but it is wasteful.

## Roadmap

- [x] Bundle skeleton, authentication, smoke-test job
- [x] Schema and landing Volume as code, with bundle variables
- [x] Synthetic data generator with unit tests, packaged as a wheel
- [x] Generator and backfill jobs
- [x] Bronze layer with Auto Loader
- [ ] Silver layer: typing, deduplication, data quality expectations
- [ ] Gold layer: daily sales aggregates and an outlet dimension
- [ ] Scheduling, and a `prod` target with its own deploy identity
- [ ] Integration tests against the dev target
- [ ] GitHub Actions: validate on pull requests, deploy on merge
- [ ] Drift handling, monitoring, and cost notes