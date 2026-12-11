"""
Sales pipeline: MinIO -> clean -> PostgreSQL

Every 5 minutes:
  1. detect_new_files  - look for CSVs in  <bucket>/raw/
  2. clean_files       - clean each file, save the result to <bucket>/clean/
  3. load_to_postgres  - load clean rows into the "sales" table,
                         then move the raw file to <bucket>/archive/
If there are no new files, the run stops after step 1.
"""
import io
import os
from datetime import timedelta

import pandas as pd
from minio import Minio
from minio.commonconfig import CopySource
from pendulum import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from sales_cleaning import clean_sales_data

BUCKET = os.environ["MINIO_BUCKET"]
POSTGRES_CONN_ID = "sales_postgres"  # comes from AIRFLOW_CONN_SALES_POSTGRES

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sales (
    order_id        VARCHAR(20) PRIMARY KEY,
    order_date      DATE          NOT NULL,
    customer_id     VARCHAR(20)   NOT NULL,
    product         VARCHAR(100)  NOT NULL,
    category        VARCHAR(50),
    region          VARCHAR(50),
    payment_method  VARCHAR(30),
    quantity        INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10,2) NOT NULL,
    total_amount    NUMERIC(12,2) NOT NULL,
    source_file     VARCHAR(255),
    loaded_at       TIMESTAMP     DEFAULT NOW()
);
"""

TABLE_COLUMNS = [
    "order_id", "order_date", "customer_id", "product", "category", "region",
    "payment_method", "quantity", "unit_price", "total_amount", "source_file",
]


# ---------- Small MinIO helpers ----------
def get_minio_client():
    return Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ACCESS_KEY"],
        secret_key=os.environ["MINIO_SECRET_KEY"],
        secure=False,
    )


def read_csv_from_minio(client, key):
    response = client.get_object(BUCKET, key)
    try:
        return pd.read_csv(response)
    finally:
        response.close()
        response.release_conn()


def write_csv_to_minio(client, df, key):
    data = df.to_csv(index=False).encode("utf-8")
    client.put_object(BUCKET, key, io.BytesIO(data),
                      length=len(data), content_type="text/csv")


def move_object(client, source_key, target_key):
    client.copy_object(BUCKET, target_key, CopySource(BUCKET, source_key))
    client.remove_object(BUCKET, source_key)


# ---------- The DAG ----------
@dag(
    dag_id="sales_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["sales", "minio", "postgres"],
)
def sales_pipeline():

    @task.short_circuit
    def detect_new_files():
        """Return the list of new CSV files. An empty list skips the rest."""
        client = get_minio_client()
        if not client.bucket_exists(BUCKET):
            print(f"Bucket '{BUCKET}' does not exist yet")
            return []

        keys = [
            obj.object_name
            for obj in client.list_objects(BUCKET, prefix="raw/", recursive=True)
            if obj.object_name.endswith(".csv")
        ]
        print(f"Found {len(keys)} new file(s): {keys}")
        return keys

    @task
    def clean_files(raw_keys):
        """Clean each raw file and save it under clean/."""
        client = get_minio_client()
        results = []
        for raw_key in raw_keys:
            raw_df = read_csv_from_minio(client, raw_key)
            clean_df = clean_sales_data(raw_df)
            clean_df["source_file"] = raw_key

            clean_key = raw_key.replace("raw/", "clean/", 1)
            write_csv_to_minio(client, clean_df, clean_key)

            print(f"{raw_key}: {len(raw_df)} rows in, {len(clean_df)} rows kept")
            results.append({"raw_key": raw_key, "clean_key": clean_key})
        return results

    @task
    def load_to_postgres(files):
        """Insert clean rows into Postgres, then archive the raw file."""
        client = get_minio_client()
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run(CREATE_TABLE_SQL)

        for f in files:
            df = read_csv_from_minio(client, f["clean_key"])[TABLE_COLUMNS]
            df = df.astype(object).where(df.notna(), None)  # NaN -> NULL
            rows = [tuple(row) for row in df.itertuples(index=False)]

            # replace=True -> "upsert": re-running never creates duplicates
            hook.insert_rows(
                table="sales",
                rows=rows,
                target_fields=TABLE_COLUMNS,
                replace=True,
                replace_index="order_id",
            )
            move_object(client, f["raw_key"], f["raw_key"].replace("raw/", "archive/", 1))
            print(f"Loaded {len(rows)} rows from {f['clean_key']}")

    load_to_postgres(clean_files(detect_new_files()))


sales_pipeline()