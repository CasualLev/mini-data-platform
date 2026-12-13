# Mini Data Platform (Dockerized)

![CI/CD](https://github.com/<your-username>/mini-data-platform/actions/workflows/main.yml/badge.svg)

An end-to-end data platform that runs entirely on **Docker Compose**. It covers the full data lifecycle:
**collection → processing → storage → visualization**, with automated testing and deployment through **GitHub Actions**.

---

## Architecture

```
data-generator ──► MinIO (raw CSV) ──► Airflow (clean + transform) ──► PostgreSQL ──► Metabase
                   raw/ → clean/ → archive/        every 5 min          sales table      KPI dashboard
```

| Component  | Technology     | Purpose                                                  |
|------------|----------------|----------------------------------------------------------|
| Storage    | MinIO          | S3-compatible object storage for raw CSV files           |
| Processing | Apache Airflow | Orchestrates the pipeline (detect → clean → load)        |
| Database   | PostgreSQL     | Stores cleaned, structured data and KPI views            |
| Dashboards | Metabase       | KPIs and trend charts                                    |
| CI/CD      | GitHub Actions | Lint, test, build, deploy and validate the data flow     |

All services run on one private Docker network (`data-platform`) and reach each other by service name
(for example, Airflow connects to `postgres:5432` and `minio:9000`).

---

## Repository structure

```text
├── .github/workflows/
│   └── main.yml                 # CI/CD pipeline
├── config/
│   ├── airflow/
│   │   ├── Dockerfile           # Custom Airflow image (adds pandas + minio)
│   │   └── requirements.txt
│   └── postgres/
│       ├── init.sql             # Creates the airflow and metabase databases
│       └── analytics.sql        # Read-only Metabase user + KPI views
├── dags/
│   ├── sales_pipeline.py        # Airflow DAG
│   └── sales_cleaning.py        # Cleaning rules (plain pandas, unit-tested)
├── data_generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── sales_generator.py       # Synthetic sales data → MinIO
├── docs/images/
│   └── dashboard.png            # Dashboard screenshot
├── tests/
│   ├── test_sales_cleaning.py   # Unit tests
│   ├── test_sales_generator.py  # Unit tests
│   └── integration/
│       └── check_data_flow.py   # End-to-end data flow check
├── docker-compose.yml           # Platform orchestration
├── .env.example                 # Template for environment variables
├── pyproject.toml               # ruff + pytest settings
├── requirements-dev.txt         # Dev/CI tools
├── .gitignore
└── README.md
```

---

## Getting started

### Prerequisites
- Docker Desktop (Docker Compose v2), with **at least 4 GB of memory** allocated
- Git
- Python 3.12 (optional, only to run tests locally)

### 1. Clone and configure
```bash
git clone https://github.com/<your-username>/mini-data-platform.git
cd mini-data-platform
cp .env.example .env
```
Edit `.env` and set your own passwords. Avoid the characters `@ : / # ' \` in passwords, because they break
connection URLs.

Generate the two Airflow keys and paste them into `.env`:
```bash
# AIRFLOW_FERNET_KEY (encrypts connection passwords stored by Airflow)
docker run --rm apache/airflow:3.1.5 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# AIRFLOW_JWT_SECRET (lets Airflow components trust each other)
docker run --rm apache/airflow:3.1.5 python -c "import secrets; print(secrets.token_hex(32))"
```

### 2. Start the platform
```bash
docker compose build
docker compose up -d
docker compose ps
```
`airflow-init` should show **Exited (0)**. All other services should be **Up** or **healthy**.

### 3. Access the tools

| Tool          | URL                    | Login                                             |
|---------------|------------------------|---------------------------------------------------|
| Airflow       | http://localhost:8080  | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`   |
| MinIO console | http://localhost:9001  | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`         |
| Metabase      | http://localhost:3000  | Create an admin account on first visit            |
| PostgreSQL    | `localhost:5433`       | `POSTGRES_USER` / `POSTGRES_PASSWORD`             |

PostgreSQL is exposed on port **5433** so it doesn't clash with a local Postgres installation.

---

## Running the pipeline

### 1. Generate data
```bash
docker compose run --rm data-generator              # 200 orders
docker compose run --rm data-generator --rows 1000  # custom size
```
This uploads a CSV to `raw-data/raw/` in MinIO. About 5% of rows are deliberately dirty (missing values,
negative quantities, invalid dates, messy text and duplicates), so the cleaning step has real work to do.

### 2. Run the DAG
In Airflow, switch `sales_pipeline` **on**. It runs every 5 minutes, or click **Trigger** to run it now.

| Task               | What it does                                                             |
|--------------------|--------------------------------------------------------------------------|
| `detect_new_files` | Lists CSVs in `raw/`. If there are none, the rest of the run is skipped. |
| `clean_files`      | Cleans each file and saves the result to `clean/`                        |
| `load_to_postgres` | Upserts rows into the `sales` table and moves the raw file to `archive/` |

### 3. Create the analytics layer (once, after the first DAG run)
```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -v reader_password="$METABASE_READER_PASSWORD" -f /sql/analytics.sql'
```
This creates the read-only `metabase_reader` user and the KPI views. The script is safe to run again.

### 4. Connect Metabase
In **Admin settings → Databases → Add database**, choose PostgreSQL and enter:

| Field    | Value                       |
|----------|-----------------------------|
| Host     | `postgres`                  |
| Port     | `5432`                      |
| Database | `sales_db`                  |
| Username | `metabase_reader`           |
| Password | `METABASE_READER_PASSWORD`  |

The host is `postgres` (the Docker service name) and the port is `5432`. Metabase runs inside the Docker
network, so it doesn't use `localhost:5433`.

---

## Data model

**Table `sales`** (created by the DAG)

| Column           | Type          | Notes                              |
|------------------|---------------|------------------------------------|
| `order_id`       | VARCHAR(20)   | Primary key                        |
| `order_date`     | DATE          |                                    |
| `customer_id`    | VARCHAR(20)   |                                    |
| `product`        | VARCHAR(100)  |                                    |
| `category`       | VARCHAR(50)   |                                    |
| `region`         | VARCHAR(50)   |                                    |
| `payment_method` | VARCHAR(30)   |                                    |
| `quantity`       | INTEGER       | Must be greater than 0             |
| `unit_price`     | NUMERIC(10,2) |                                    |
| `total_amount`   | NUMERIC(12,2) | `quantity × unit_price`            |
| `source_file`    | VARCHAR(255)  | Lineage: which file the row came from |
| `loaded_at`      | TIMESTAMP     | Lineage: when the row was loaded   |

**KPI views** (created by `config/postgres/analytics.sql`)

| View                    | Purpose                                                        |
|-------------------------|----------------------------------------------------------------|
| `v_kpi_summary`         | Total revenue, orders, average order value, units, customers   |
| `v_daily_sales`         | Daily orders, revenue and average order value, for trends      |
| `v_product_performance` | Orders, units and revenue per product                          |

### Data quality rules
Implemented in `dags/sales_cleaning.py` and covered by unit tests:
1. Trim whitespace and standardise capitalisation in text columns
2. Convert types; invalid dates and numbers become missing values
3. Drop rows missing required fields
4. Drop rows with a quantity or unit price of zero or less
5. Remove duplicate orders
6. Calculate `total_amount`

---

## Dashboard

![Sales Performance Dashboard](docs/images/sales_dashboard_1.png)
![Sales Performance Dashboard](docs/images/sales_dashboard_2.png)

The **Sales Performance Dashboard** reads from top to bottom:
- **Headline KPIs:** total revenue, total orders, average order value, unique customers
- **Trend:** weekly revenue
- **Breakdowns:** top 5 products, revenue by region, payment method mix

---

## CI/CD (GitHub Actions)

`.github/workflows/main.yml` runs on every push. The jobs run in order and stop at the first failure.

| Job               | What it checks                                                                 |
|-------------------|--------------------------------------------------------------------------------|
| `lint`            | ruff (Python) and hadolint (Dockerfiles)                                       |
| `test`            | pytest unit tests for data cleaning and data generation                        |
| `build`           | `docker-compose.yml` validation and Docker image builds                        |
| `deploy-and-test` | Deploys the full stack to the `test` environment and validates the data flow   |

The `deploy-and-test` job runs only for pushes to `main`. It:
1. Builds `.env` from GitHub Secrets
2. Deploys the platform with `docker compose up`
3. Ingests sample data into **MinIO**
4. Triggers the DAG through the **Airflow** REST API and waits for success
5. Checks that the file moved from `raw/` to `archive/`
6. Checks that rows landed in **PostgreSQL**
7. Queries the KPI through the **Metabase** API and compares it with PostgreSQL
8. Tears the environment down, whether the run passed or failed

### Required GitHub Secrets
Set these in **Settings → Secrets and variables → Actions**:

`POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_FERNET_KEY`,
`AIRFLOW_JWT_SECRET`, `METABASE_READER_PASSWORD`

---

## Running tests locally
```bash
pip install -r requirements-dev.txt
ruff check .                                   # lint
pytest -v                                      # unit tests

# End-to-end check (the platform must be running)
docker compose run --rm data-generator --rows 100
python tests/integration/check_data_flow.py
```

---

## Design decisions

- **Secrets management:** passwords live only in `.env` locally and in GitHub Secrets in CI. Only
  `.env.example` with placeholder values is committed.
- **Pinned image versions:** Postgres, Airflow and Metabase use fixed versions, so builds are repeatable.
  The exception is MinIO: MinIO stopped publishing official community Docker images in late 2025, so this
  project uses Chainguard's free MinIO image, which is only available as `latest`.
- **One Postgres server, three databases:** `sales_db` (business data), `airflow` (Airflow metadata) and
  `metabase` (Metabase settings) are kept separate without running three servers.
- **Raw, clean and archive zones:** raw files are never changed. Clean copies are stored separately, and
  processed files are archived, so nothing is processed twice.
- **Idempotent loads:** rows are upserted on `order_id`, so re-running the pipeline never creates duplicates.
- **Small XComs:** only file names are passed between Airflow tasks; the data itself stays in MinIO.
- **Least privilege:** Metabase connects with a read-only user and can't change data.
- **KPIs defined in SQL views:** metric definitions are version-controlled in Git and identical across
  every chart.
- **Testable logic:** cleaning rules are plain pandas with no Airflow imports, so they can be unit-tested
  quickly in CI.
- **Containers don't run as root:** the data generator image runs as a dedicated non-root user.

---

## Troubleshooting

| Problem                                    | Fix                                                                       |
|--------------------------------------------|---------------------------------------------------------------------------|
| `port is already allocated`                | Another container or program uses that port. Stop it, or change the left-hand port in `docker-compose.yml`. |
| Airflow keeps restarting                   | Give Docker Desktop at least 4 GB of memory.                              |
| DAG doesn't appear in Airflow              | `docker compose logs airflow-dag-processor`                               |
| `relation "sales" does not exist`          | Run the DAG at least once before running `analytics.sql`.                 |
| Views don't show up in Metabase            | Admin → Databases → Sales DB → **Sync database schema**                   |
| Changed `init.sql` or the Postgres password | `docker compose down -v` (deletes all data), then `docker compose up -d` |

### Stopping the platform
```bash
docker compose down      # stop containers, keep data
docker compose down -v   # stop containers and delete all data
```

---
