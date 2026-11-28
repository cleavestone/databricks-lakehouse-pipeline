# FMCG Sales Lakehouse on Databricks

![Databricks](https://img.shields.io/badge/Databricks-Asset_Bundles-FF3621)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB)
![Pipelines](https://img.shields.io/badge/Lakeflow-Declarative_Pipelines-0B2026)
![Status](https://img.shields.io/badge/Status-In_progress-yellow)

A production-style data engineering project for a fictional FMCG distributor in Kenya. Raw daily sales files land in cloud storage, are ingested incrementally into Delta tables, and are refined through a medallion architecture (bronze, silver, gold). Everything, including the schema, storage, jobs, pipeline, schedule, permissions, and deployment, is defined as code and deployed with **Databricks Asset Bundles (DABs)** to separate dev and prod environments.

## Why this project exists

I am learning how Databricks is used professionally, beyond the workspace UI. Most tutorials stop at notebooks and clicking through menus. Real data teams do not work that way: they keep everything in Git, review changes in pull requests, deploy the same definition to every environment, run production as a machine identity, test their logic, and automate releases.

This repository is my hands-on way of learning those practices by building a realistic project end to end, one phase at a time, and documenting the decisions and the mistakes along the way.

### What I am learning, and where to find it

| Practice | Where to look |
|---|---|
| Infrastructure as code with Asset Bundles | `databricks.yml`, `resources/` |
| Packaging Python as a wheel and deploying it | `pyproject.toml`, `src/fmcg_sales_lakehouse/` |
| Testing logic locally, without deploying | `tests/` |
| Environments through targets and variables | `databricks.yml` (dev and prod) |
| Production mode, and a service principal as the deploy identity | `databricks.yml`, the prod target |
| Permissions and grants declared in code | `databricks.yml`, `permissions` and `grants` |
| Job orchestration: task dependencies and a schedule | `resources/daily_run.yml` |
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

### The daily run

```mermaid
flowchart LR
    CRON["Schedule<br/>06:00 Africa/Nairobi"] --> GEN["generate<br/>wheel task"]
    GEN --> PIPE["refresh_pipeline<br/>bronze, silver, gold"]
```

The second task starts only if the first succeeds. The job allows one concurrent run and has a one-hour timeout.

## Environments and identities

The same YAML files deploy to two targets. Free Edition provides a single workspace, so the environments are separated by names, schemas, and identities instead of separate workspaces.

```mermaid
flowchart TB
    subgraph People["Humans"]
        ME["Developer<br/>browser login, profile fmcg-dev"]
    end
    subgraph Machine["Machine identity"]
        SP["Service principal<br/>OAuth client credentials"]
    end
    subgraph WS["One Databricks workspace"]
        subgraph DEVENV["dev target"]
            DS["schema dev_USER_fmcg_sales<br/>names prefixed, schedule paused"]
        end
        subgraph PRODENV["prod target"]
            PS["schema fmcg_sales<br/>exact names, schedule active"]
        end
    end
    ME -->|deploys and runs| DS
    SP -->|deploys, owns and runs| PS
    ME -.->|read only, through grants| PS
```

| | `dev` target | `prod` target |
|---|---|---|
| Mode | `development` | `production` |
| Deployed by | A developer, with a personal login | A service principal, with OAuth client credentials |
| Resource names | Prefixed with the deploying user | Exact |
| Schema | `dev_<user>_fmcg_sales` | `fmcg_sales` |
| Schedules | Paused | Active |
| Files deployed to | The developer's own folder | The service principal's own folder |
| Owner of tables and jobs | The developer | The service principal |

### Permissions and grants

Two separate permission systems are involved, and they accept different principals:

| System | Protects | Declared in the bundle as | Accepts |
|---|---|---|---|
| Workspace permissions | Jobs, pipelines, deployed files | `permissions:` | Workspace groups such as `admins`, and service principals |
| Unity Catalog grants | Schemas, tables, volumes | `grants:` on the schema | Account-level principals only, such as `account users` |

The service principal holds only two privileges on the catalog (`USE CATALOG` and `CREATE SCHEMA`). Once it creates the schema it owns everything inside it, so it needs nothing broader. Read access for people is declared as a schema grant in the prod target, so nobody has to be granted access by hand.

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
├── databricks.yml              # bundle entry point: variables, artifacts, dev and prod targets
├── pyproject.toml              # Python package, entry points, test config
├── uv.lock
├── resources/                  # Databricks resources, one file per concern
│   ├── storage.yml             # schema and landing Volume
│   ├── backfill_data.yml       # one-off multi-day backfill job
│   ├── daily_run.yml           # scheduled job: generate, then refresh the pipeline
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

# Authenticate as yourself (opens a browser)
databricks auth login --host https://<your-workspace-url> --profile fmcg-dev

# Point the bundle at your workspace: edit the host under both targets in databricks.yml

# Install dependencies and run the tests
uv sync
uv run pytest -v
```

### Deploy and run in dev

```bash
databricks bundle validate -t dev -p fmcg-dev
databricks bundle deploy -t dev -p fmcg-dev

# Load 14 days of history into the landing Volume
databricks bundle run backfill_data -t dev -p fmcg-dev

# Run the daily flow: generate today's file, then build bronze, silver, and gold
databricks bundle run daily_run -t dev -p fmcg-dev
```

Deploying builds the Python wheel automatically (`uv build --wheel`) and uploads it with the bundle files. In dev, the schedule is paused, so nothing runs unless you start it.

### Deploy to prod as a service principal

One-time setup, done by a workspace admin:

1. Create a service principal in the workspace settings.
2. Generate an OAuth secret for it. Store the secret in a password manager, never in the repo.
3. Create a local profile for it in `~/.databrickscfg` (outside the repo) with its host, client ID, and secret.
4. Grant it exactly two privileges on the catalog: `USE CATALOG` and `CREATE SCHEMA`.
5. Set `prod_sp_id` in `databricks.yml` to its application ID.

Then:

```bash
databricks bundle validate -t prod -p <service-principal-profile>
databricks bundle deploy -t prod -p <service-principal-profile>
databricks bundle run backfill_data -t prod -p <service-principal-profile>
databricks bundle run daily_run -t prod -p <service-principal-profile>
```

Always pass the profile explicitly and read the `User:` line in the output before confirming anything. The prod schedule is active, so the daily run then fires by itself at 06:00 Nairobi time.

To clean up everything a target created:

```bash
databricks bundle destroy -t dev -p fmcg-dev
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
- **One definition, two behaviours.** Targets, not copies of the code, decide what differs between dev and prod.
- **Production runs as a machine.** A service principal owns and runs prod, so nothing depends on a person's account, and humans get read access only.
- **Least privilege.** The principal holds two catalog privileges. People get read access to prod through a declared grant, not through ownership.
- **Everything is declared.** Permissions and grants live in the bundle, so access that exists in the workspace but not in code is a finding.
- **Credentials stay out of the repo.** The bundle names a host only. Secrets live in a local profile or, later, in CI secrets.

## Lessons learned

Real problems met while building this, and what they taught.

| Symptom | Cause | Fix |
|---|---|---|
| `NameError: name 'spark' is not defined` when running pytest | Pytest collected a notebook named `smoke_test.py` as a test file | Set `testpaths = ["tests"]` so only the tests folder is searched |
| `unknown field: prod`, then `no such target` | `prod:` was indented as a setting inside `dev` | Siblings share the same indentation |
| Warning that the root path is writable by all workspace users | Prod files were placed under `/Workspace/Shared` | Deploy to a restricted folder in a user or principal home |
| A picker asking which of several profiles matches the host | Two profiles (a person and a service principal) point at one workspace | Pass `-p` explicitly, or set a default profile in the shell |
| `Scopes 'all-apis' are not assigned to the client` | The OAuth secret was created with narrower scopes than the CLI requests by default | Generate a secret that includes all APIs, or set the scopes the CLI requests |
| `no value assigned to required variable` while validating dev | A variable without a default is required in every target | Give it a default, or supply it per environment |
| `User does not have USE SCHEMA` for a workspace admin | Admin rights do not grant access to the principal's data | Declare a grant on the schema in the bundle |
| `Could not find principal with name admins` on a schema grant | Unity Catalog accepts account-level principals only, not workspace groups | Grant to `account users` or an account-level group |

## Known limitations

- Auto Loader does not re-read a file it has already ingested, even if the file is later overwritten. Sources are expected to write new, uniquely named files.
- The generator rewrites the reference files on every run. This is harmless because the content is identical, but it is wasteful.
- Outlet and product data never changes, so there is no slowly changing dimension yet.
- Dev and prod share one workspace, because Free Edition provides only one.
- The prod read grant uses `account users`, which is broader than a named analyst group would be.
- The service principal's secret was created with all-API scope, which is broader than a deploy strictly needs.
- Prod is still deployed from a laptop. CI will take over that job.

## Roadmap

- [x] Bundle skeleton, authentication, smoke-test job
- [x] Schema and landing Volume as code, with bundle variables
- [x] Synthetic data generator with unit tests, packaged as a wheel
- [x] Backfill job
- [x] Bronze layer with Auto Loader
- [x] Silver layer: typing, expectations, quarantine, deduplication
- [x] Gold layer: dimensions and daily sales
- [x] Orchestrated daily job with a task dependency and a schedule
- [x] Prod target in production mode, deployed by a service principal, with least-privilege grants
- [ ] Integration tests against the dev target
- [ ] GitHub Actions: validate on pull requests, deploy to prod on merge
- [ ] Drift handling, monitoring, and cost notes