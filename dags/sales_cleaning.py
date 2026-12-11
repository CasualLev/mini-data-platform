"""
Cleaning rules for the sales data.

Kept separate from the DAG and written in plain pandas (no Airflow),
so we can unit-test it easily in CI later.
"""
import pandas as pd

TEXT_COLUMNS = ["product", "category", "region", "payment_method"]


def clean_sales_data(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    # 1. Tidy text: remove extra spaces and use consistent capitalisation
    for col in TEXT_COLUMNS:
        df[col] = df[col].astype("string").str.strip().str.title()

    # 2. Turn empty strings into real missing values
    df = df.replace("", pd.NA)

    # 3. Convert types; anything invalid becomes missing (NaN / NaT)
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce").dt.date
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")

    # 4. Drop rows missing required fields
    df = df.dropna(subset=["order_id", "order_date", "customer_id",
                           "product", "quantity", "unit_price"])

    # 5. Drop impossible values
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]

    # 6. Remove duplicate orders
    df = df.drop_duplicates(subset=["order_id"])

    # 7. Add a calculated column
    df["quantity"] = df["quantity"].astype(int)
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    return df.reset_index(drop=True)