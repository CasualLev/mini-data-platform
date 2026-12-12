"""Unit tests for the cleaning rules in dags/sales_cleaning.py."""
import pandas as pd

from sales_cleaning import clean_sales_data


def make_row(**overrides):
    """A valid row; pass keyword arguments to break one field."""
    row = {
        "order_id": "ORD-1",
        "order_date": "2026-12-01",
        "customer_id": "CUST-0001",
        "product": "Laptop",
        "category": "Electronics",
        "region": "Kigali",
        "payment_method": "Card",
        "quantity": 2,
        "unit_price": 850.0,
    }
    row.update(overrides)
    return row


def test_valid_row_is_kept_and_total_is_calculated():
    result = clean_sales_data(pd.DataFrame([make_row()]))
    assert len(result) == 1
    assert result.loc[0, "total_amount"] == 1700.0


def test_duplicate_orders_are_removed():
    df = pd.DataFrame([make_row(), make_row()])
    assert len(clean_sales_data(df)) == 1


def test_missing_product_is_dropped():
    df = pd.DataFrame([make_row(product="")])
    assert clean_sales_data(df).empty


def test_negative_quantity_is_dropped():
    df = pd.DataFrame([make_row(quantity=-3)])
    assert clean_sales_data(df).empty


def test_invalid_date_is_dropped():
    df = pd.DataFrame([make_row(order_date="not-a-date")])
    assert clean_sales_data(df).empty


def test_messy_text_is_standardised():
    df = pd.DataFrame([make_row(region="  KIGALI ")])
    assert clean_sales_data(df).loc[0, "region"] == "Kigali"