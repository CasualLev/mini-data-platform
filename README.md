# Mini Data Platform (Dockerized)

An end-to-end data platform that runs entirely on Docker Compose. It covers the full data lifecycle:
**collect → process → store → visualize**.

## Architecture

```
data_generator ──► MinIO (raw CSV) ──► Airflow (clean + transform) ──► PostgreSQL ──► Metabase (dashboards)
```

| Component  | Technology     | Purpose                                   |
|------------|----------------|-------------------------------------------|
| Storage    | MinIO          | S3-compatible storage for raw CSV files   |
| Processing | Apache Airflow | Orchestrates the data pipeline (DAGs)     |
| Database   | PostgreSQL     | Stores the cleaned, structured data       |
| Dashboards | Metabase       | KPIs and trend charts                     |

## Repository structure

```text
├── dags/                # Airflow DAG definitions
├── data_generator/      # Python scripts for synthetic data
├── config/              # Configuration files (Postgres/Airflow)
├── tests/               # Integration tests (data flow validation)
├── .github/workflows/   # CI/CD pipelines
├── docker-compose.yml   # Platform orchestration
├── .env.example         # Template for environment variables
├── .gitignore           # Excludes volumes, logs and .env
└── README.md
```

## Getting started

> Prerequisites: Docker Desktop and Git.

```bash
git clone <your-repo-url>
cd mini-data-platform
cp .env.example .env      # then edit the passwords
docker compose up -d      # (available once docker-compose.yml is added)
```

