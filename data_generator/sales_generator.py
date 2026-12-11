"""
Synthetic sales data generator.

Creates a CSV of fake sales orders and uploads it to MinIO (bucket/raw/).
About 5% of the rows are deliberately "dirty" (duplicates, missing values,
bad numbers, messy text) so the Airflow pipeline has something to clean.

Usage:
    python sales_generator.py --rows 200
"""
import argparse
import csv
import io
import os
import random
import uuid
from datetime import date, datetime, timedelta

from minio import Minio

# Product catalog: product -> (category, unit price)
PRODUCTS = {
    "Laptop": ("Electronics", 850.00),
    "Smartphone": ("Electronics", 420.00),
    "Headphones": ("Electronics", 75.50),
    "Office Chair": ("Furniture", 160.00),
    "Desk Lamp": ("Furniture", 32.99),
    "Coffee Maker": ("Appliances", 89.90),
    "Blender": ("Appliances", 55.00),
    "Backpack": ("Accessories", 45.00),
    "Water Bottle": ("Accessories", 12.50),
}
REGIONS = ["Kigali", "Northern", "Southern", "Eastern", "Western"]
PAYMENT_METHODS = ["Card", "Mobile Money", "Cash", "Bank Transfer"]
COLUMNS = [
    "order_id", "order_date", "customer_id", "product", "category",
    "region", "payment_method", "quantity", "unit_price",
]


def make_clean_row():
    """Build one valid sales order."""
    product = random.choice(list(PRODUCTS))
    category, price = PRODUCTS[product]
    order_date = date.today() - timedelta(days=random.randint(0, 90))
    return {
        "order_id": f"ORD-{uuid.uuid4().hex[:10].upper()}",
        "order_date": order_date.isoformat(),
        "customer_id": f"CUST-{random.randint(1, 500):04d}",
        "product": product,
        "category": category,
        "region": random.choice(REGIONS),
        "payment_method": random.choice(PAYMENT_METHODS),
        "quantity": random.randint(1, 5),
        "unit_price": price,
    }


def make_dirty(row):
    """Break one row in a random way, like real-world messy data."""
    problem = random.choice(["missing_product", "negative_qty", "bad_date", "messy_text"])
    if problem == "missing_product":
        row["product"] = ""
    elif problem == "negative_qty":
        row["quantity"] = -random.randint(1, 5)
    elif problem == "bad_date":
        row["order_date"] = "not-a-date"
    else:
        row["region"] = f"  {row['region'].upper()} "
    return row


def generate_rows(n_rows, dirty_ratio=0.05):
    rows = []
    for _ in range(n_rows):
        row = make_clean_row()
        if random.random() < dirty_ratio:
            row = make_dirty(row)
        rows.append(row)

    # Add a few exact duplicates (a classic data quality problem)
    rows.extend(random.sample(rows, k=max(1, n_rows // 50)))
    random.shuffle(rows)
    return rows


def rows_to_csv_bytes(rows):
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8")


def upload_to_minio(data, object_name):
    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ACCESS_KEY"],
        secret_key=os.environ["MINIO_SECRET_KEY"],
        secure=False,  # plain HTTP inside our local Docker network
    )
    bucket = os.environ["MINIO_BUCKET"]

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"Created bucket '{bucket}'")

    client.put_object(
        bucket, object_name, io.BytesIO(data),
        length=len(data), content_type="text/csv",
    )
    print(f"Uploaded {object_name} to bucket '{bucket}'")


def main():
    parser = argparse.ArgumentParser(description="Generate fake sales data")
    parser.add_argument("--rows", type=int, default=200, help="number of orders")
    args = parser.parse_args()

    rows = generate_rows(args.rows)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    object_name = f"raw/sales_{timestamp}.csv"

    upload_to_minio(rows_to_csv_bytes(rows), object_name)
    print(f"Done: {len(rows)} rows generated")


if __name__ == "__main__":
    main()