"""Unit tests for the data generator (no MinIO needed)."""
from sales_generator import COLUMNS, generate_rows, rows_to_csv_bytes


def test_generates_requested_rows_plus_duplicates():
    rows = generate_rows(100)
    assert len(rows) == 102  # 100 orders + 2 duplicates (100 // 50)


def test_csv_has_header_and_all_rows():
    rows = generate_rows(10)
    lines = rows_to_csv_bytes(rows).decode("utf-8").strip().splitlines()
    assert lines[0] == ",".join(COLUMNS)
    assert len(lines) == len(rows) + 1