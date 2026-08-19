# Walmart Retail Data Pipeline (Databricks, Airflow & dbt)

This project is an end-to-end analytics engineering pipeline: it takes raw Walmart-style retail data and turns it into clean, analytics-ready tables. It's orchestrated with **Apache Airflow**, transformed with **dbt**, and runs on the **Databricks Lakehouse**.

It follows a medallion (bronze → silver → gold) architecture, with automated CDC ingestion, incremental transformations, automated data quality tests, and full history tracking on the dimension tables (SCD Type 2).

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Data Model](#data-model)
- [Orchestration](#orchestration)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Testing & Data Quality](#testing--data-quality)
- [Future Tasks](#future-tasks)

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        CDC[Databricks Job\nCDC Ingestion] --> Bronze[(Bronze\nraw tables)]
    end

    subgraph "dbt transformations (Databricks SQL Warehouse)"
        Bronze --> Silver_T[Silver: Technical\nincremental, deduped, typed]
        Silver_T --> Silver_B[Silver: Business\none-big-table join]
        Silver_B --> Gold_E[Gold: Ephemeral\ndeduped business views]
        Gold_E --> Gold_Dim[Gold: Dimensions\nSCD Type 2 snapshots]
        Silver_B --> Gold_Fact[Gold: Fact\nfact_orders]
    end

    Airflow[Apache Airflow DAG\nhourly schedule] -.orchestrates.-> CDC
    Airflow -.orchestrates.-> Silver_T
    Airflow -.orchestrates.-> Silver_B
    Airflow -.orchestrates.-> Gold_E
    Airflow -.orchestrates.-> Gold_Dim
    Airflow -.orchestrates.-> Gold_Fact
```

**Layers**

| Layer | Purpose | Materialization |
|---|---|---|
| **Bronze** | Raw source tables landed via CDC ingestion (Databricks job) | Delta tables |
| **Silver – Technical** | 1:1 cleaned copy of each source table: typed, deduplicated, incrementally loaded off `updated_timestamp` | `incremental` |
| **Silver – Business** | A single wide "one big table" (`obt_b`) joining orders, customers, order items, products, employees and stores | `table` |
| **Gold – Ephemeral** | Business-friendly, deduplicated slices of the OBT per entity (customers, employees, orders, products, stores) | `ephemeral` |
| **Gold – Dimensions** | Full history of each entity (SCD Type 2), built from the ephemeral models via dbt snapshots | Snapshot (Delta) |
| **Gold – Fact** | `fact_orders`: the grain-level fact table of order line items with FKs to every dimension | `table` |

## Tech Stack

- **[dbt-core](https://www.getdbt.com/) + [dbt-databricks](https://github.com/databricks/dbt-databricks)**: SQL-based transformation, testing and documentation
- **[Databricks](https://www.databricks.com/)**: Lakehouse compute/storage (SQL Warehouse) and the source CDC ingestion job
- **[Apache Airflow](https://airflow.apache.org/)**: DAG scheduling/orchestration, containerized via Docker
- **[dbt_utils](https://github.com/dbt-labs/dbt-utils)**: reusable generic data tests (e.g. `accepted_range`)
- **Docker Compose**: local Airflow deployment
- **[uv](https://docs.astral.sh/uv/)**: Python dependency/environment management

## Data Model

The gold layer follows a **star schema**: a simple, widely-used way to model data for analytics. A central **fact table** stores the measurable events (here, order line items), while surrounding **dimension tables** store the descriptive attributes about who/what/where was involved (customers, products, stores, etc.). It's called a "star" because if you draw the fact table in the middle with all its dimensions branching out around it, it looks like a star.

- **Fact:** `fact_orders`: one row per order line item (`order_item_id`), with foreign keys to every dimension and measures (`quantity`, `unit_price`, `line_amount`, `total_amount`).
- **Dimensions:** `dim_customers`, `dim_employees`, `dim_orders`, `dim_products`, `dim_stores`: each keeps full history (SCD Type 2) via `dbt_valid_from` / `dbt_valid_to` columns, so past attribute changes (e.g. a customer's city, a product's price) are preserved instead of overwritten.

Data quality is enforced with dbt generic tests (`not_null`, `unique`, `dbt_utils.accepted_range`) on every primary key and key business column, defined in [`airflow/walmart_dbt/models/silver_technical/properties.yml`](airflow/walmart_dbt/models/silver_technical/properties.yml).

## Orchestration

The Airflow DAG ([`airflow/dags/orchestrate.py`](airflow/dags/orchestrate.py)) runs hourly and builds the medallion layers in order, as a strict dependency chain:

```
ingest_cdc → source_dbt (freshness) → silver_technical (run) → silver_technical (test)
           → silver_business (test) → gold/ephemeral (test) → gold snapshot → gold/fact (test)
```

1. **`ingest_cdc`**: triggers a Databricks job via the `databricks-sdk` and polls it until it finishes.
2. **`source_dbt`**: runs `dbt source freshness` to fail fast if bronze data is stale.
3. **`silver_technical` / test**: incrementally refreshes and tests the technical silver layer.
4. **`silver_business`**: tests the `obt_b` one-big-table model.
5. **`gold_ephemeral`**: tests the deduplicated per-entity gold views.
6. **`gold_dimensions`**: runs `dbt snapshot` to append SCD2 history for every dimension.
7. **`gold_fact`**: tests the final `fact_orders` model.

## Project Structure

```
└── airflow/                    # Airflow deployment
    ├── Dockerfile              # apache/airflow image + Python deps
    ├── docker-compose.yaml     # Local Airflow stack
    ├── requirements.txt        # dbt-core, dbt-databricks, databricks-sdk
    ├── .env.example            # Airflow/Databricks env var template
    ├── dags/
    │   └── orchestrate.py      # Hourly ingestion → dbt build DAG
    └── walmart_dbt/            # dbt project (mounted into the containers)
        ├── dbt_project.yml
        ├── profiles.yml.example    # dbt connection profile template
        ├── profiles.yml            # gitignored: see Getting Started
        ├── models/
        │   ├── source/              # source.yml: bronze table declarations
        │   ├── silver_technical/    # incremental, typed, per-source-table models
        │   ├── silver_business/     # obt_b.sql: one-big-table join
        │   └── gold/
        │       ├── ephemeral/       # deduplicated per-entity views
        │       └── fact/            # fact_orders.sql
        ├── snapshots/               # SCD2 dimension snapshots (dim_*.yml)
        ├── macros/                  # custom_schema.sql: flat (non-prefixed) schema naming
        └── tests/                   # singular data tests
```

## Getting Started

### Prerequisites

- A Databricks workspace with a SQL Warehouse and a catalog named `walmart` (or update the target in `profiles.yml`)
- Docker Desktop (for running Airflow locally)
- [uv](https://docs.astral.sh/uv/) (for running dbt locally, outside of Airflow)

### 1. Configure credentials

Configure your credentials using the provided example files, then fill them in with your own values:

```bash
cp airflow/walmart_dbt/profiles.yml.example airflow/walmart_dbt/profiles.yml
cp airflow/.env.example airflow/.env
```

- [`airflow/walmart_dbt/profiles.yml.example`](airflow/walmart_dbt/profiles.yml.example): dbt connection profile (Databricks host, SQL warehouse HTTP path, token)
- [`airflow/.env.example`](airflow/.env.example): Airflow container env vars (Databricks credentials + the CDC ingestion job ID)

### 2. Run dbt locally

```bash
uv sync
uv run dbt deps --project-dir airflow/walmart_dbt
uv run dbt build --project-dir airflow/walmart_dbt
```

### 3. Run the full pipeline with Airflow

```bash
cd airflow
docker compose up airflow-init
docker compose up
```

Then open the Airflow UI at [http://localhost:8080](http://localhost:8080) and trigger (or wait for) the `orchestrate` DAG.

## Testing & Data Quality

- **Schema tests**: `not_null`, `unique`, and `dbt_utils.accepted_range` on every entity's primary key and critical columns.
- **Singular tests**: [`tests/test_obt.sql`](airflow/walmart_dbt/tests/test_obt.sql) validates the integrity of the `obt_b` join.
- **Source freshness**: checked at the start of every DAG run so stale bronze data blocks the pipeline instead of silently propagating.

Run tests locally with:

```bash
uv run dbt test --project-dir airflow/walmart_dbt
```

## Future Tasks

- [ ] Publish `dbt docs` (e.g. via GitHub Pages) for interactive lineage exploration
- [ ] Add CI (GitHub Actions) running `dbt build --target ci` on pull requests
- [ ] Add a BI layer (e.g. a dashboard) on top of the gold star schema
