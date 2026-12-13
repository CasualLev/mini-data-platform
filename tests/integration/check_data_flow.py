"""
End-to-end data flow check:
    MinIO (ingestion) -> Airflow (processing) -> PostgreSQL (storage) -> Metabase (API)

Run it after the platform is up and a CSV has been uploaded:
    docker compose up -d
    docker compose run --rm data-generator --rows 100
    python tests/integration/check_data_flow.py

Settings are read from the .env file in the repo root.
Exits with an error (and a clear message) as soon as one check fails.
"""
import os
import secrets
import subprocess
import time
from pathlib import Path

import psycopg2
import requests
from minio import Minio

AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://localhost:8080")
METABASE_URL = os.getenv("METABASE_URL", "http://localhost:3000")
DAG_ID = "sales_pipeline"


def load_env(path=".env"):
    """Read KEY=VALUE lines from .env into a dict."""
    env = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def wait_for(url, name, timeout=300):
    """Keep calling a URL until it answers 200, or give up after `timeout` seconds."""
    print(f"Waiting for {name} ...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(url, timeout=5).status_code == 200:
                print(f"  {name} is up")
                return
        except requests.ConnectionError:
            pass
        time.sleep(5)
    raise RuntimeError(f"{name} did not become ready within {timeout}s")


# ---------- Step 1: Airflow processes the file ----------
def run_dag(env):
    response = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": env["AIRFLOW_ADMIN_USER"], "password": env["AIRFLOW_ADMIN_PASSWORD"]},
        timeout=10,
    )
    response.raise_for_status()
    headers = {"Authorization": f"Bearer {response.json()['access_token']}"}
    dag_url = f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}"

    # The DAG appears in the API once the dag-processor has parsed the file
    wait_for_dag = time.time() + 180
    while requests.get(dag_url, headers=headers, timeout=10).status_code != 200:
        if time.time() > wait_for_dag:
            raise RuntimeError(f"DAG '{DAG_ID}' was not found in Airflow")
        time.sleep(5)

    response = requests.patch(dag_url, headers=headers, json={"is_paused": False}, timeout=10)
    response.raise_for_status()
    response = requests.post(
        f"{dag_url}/dagRuns", headers=headers, json={"logical_date": None}, timeout=10
    )
    response.raise_for_status()
    run_id = response.json()["dag_run_id"]
    print(f"Triggered DAG run {run_id}")

    deadline = time.time() + 300
    while time.time() < deadline:
        run = requests.get(f"{dag_url}/dagRuns/{run_id}", headers=headers, timeout=10).json()
        state = run["state"]
        if state == "success":
            print("  DAG run succeeded")
            return
        if state == "failed":
            raise RuntimeError("DAG run failed - check the task logs in Airflow")
        time.sleep(5)
    raise RuntimeError("DAG run did not finish in time")


# ---------- Step 2: the file moved out of raw/ in MinIO ----------
def check_minio(env):
    client = Minio(
        "localhost:9000",
        access_key=env["MINIO_ROOT_USER"],
        secret_key=env["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    bucket = env["MINIO_BUCKET"]
    raw = list(client.list_objects(bucket, prefix="raw/", recursive=True))
    archived = list(client.list_objects(bucket, prefix="archive/", recursive=True))
    assert not raw, f"Files still waiting in raw/: {[o.object_name for o in raw]}"
    assert archived, "No files found in archive/"
    print(f"MinIO OK: raw/ is empty, {len(archived)} file(s) in archive/")


# ---------- Step 3: rows landed in PostgreSQL ----------
def check_postgres(env):
    conn = psycopg2.connect(
        host="localhost",
        port=5433,
        dbname=env["POSTGRES_DB"],
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
    )
    with conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM sales")
        count = cur.fetchone()[0]
    conn.close()
    assert count > 0, "The sales table is empty"
    print(f"PostgreSQL OK: {count} rows in sales")
    return count


def create_analytics_layer():
    """Create the read-only Metabase user and KPI views (config/postgres/analytics.sql)."""
    command = (
        'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 '
        '-v reader_password="$METABASE_READER_PASSWORD" -f /sql/analytics.sql'
    )
    subprocess.run(["docker", "compose", "exec", "-T", "postgres", "sh", "-c", command], check=True)
    print("Analytics views created")


# ---------- Step 4: Metabase can read the data through its API ----------
def check_metabase(env, expected_rows):
    properties = requests.get(f"{METABASE_URL}/api/session/properties", timeout=10).json()
    setup_token = properties.get("setup-token")
    if not setup_token:
        print("Metabase is already set up (local run) - health check passed, skipping setup")
        return

    # Fresh Metabase (CI): create an admin user via the API
    response = requests.post(
        f"{METABASE_URL}/api/setup",
        json={
            "token": setup_token,
            "user": {
                "email": "ci@example.com",
                "password": f"Ci-{secrets.token_hex(8)}!",
                "first_name": "CI",
                "last_name": "Bot",
            },
            "prefs": {"site_name": "Mini Data Platform CI", "allow_tracking": False},
        },
        timeout=60,
    )
    response.raise_for_status()
    headers = {"X-Metabase-Session": response.json()["id"]}

    # Connect Metabase to Postgres with the read-only user
    response = requests.post(
        f"{METABASE_URL}/api/database",
        headers=headers,
        json={
            "engine": "postgres",
            "name": "Sales DB",
            "details": {
                "host": "postgres",
                "port": 5432,
                "dbname": env["POSTGRES_DB"],
                "user": "metabase_reader",
                "password": env["METABASE_READER_PASSWORD"],
            },
        },
        timeout=60,
    )
    response.raise_for_status()
    database_id = response.json()["id"]

    # Ask Metabase for the KPI and compare with Postgres
    response = requests.post(
        f"{METABASE_URL}/api/dataset",
        headers=headers,
        json={
            "database": database_id,
            "type": "native",
            "native": {"query": "SELECT total_orders FROM v_kpi_summary"},
        },
        timeout=60,
    )
    response.raise_for_status()
    metabase_rows = response.json()["data"]["rows"][0][0]
    assert metabase_rows == expected_rows, (
        f"Metabase sees {metabase_rows} orders, Postgres has {expected_rows}"
    )
    print(f"Metabase OK: query through the API returned {metabase_rows} orders")


def main():
    env = load_env()
    wait_for(f"{AIRFLOW_URL}/api/v2/version", "Airflow")
    wait_for(f"{METABASE_URL}/api/health", "Metabase")

    run_dag(env)
    check_minio(env)
    rows = check_postgres(env)
    create_analytics_layer()
    check_metabase(env, rows)
    print("\nAll checks passed: MinIO -> Airflow -> PostgreSQL -> Metabase")


if __name__ == "__main__":
    main()