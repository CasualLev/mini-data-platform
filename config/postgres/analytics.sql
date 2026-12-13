-- =============================================================
-- Analytics layer for Metabase
--   1. A read-only user for Metabase (least privilege)
--   2. Views that define our KPIs in one place
-- Safe to run many times (idempotent).
-- Run AFTER the DAG has created the "sales" table.
-- =============================================================

-- ---------- 1. Read-only user ----------
-- Create the user only if it doesn't exist yet
SELECT 'CREATE ROLE metabase_reader LOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'metabase_reader')
\gexec

-- The password comes from the .env file (passed in with -v)
ALTER ROLE metabase_reader PASSWORD :'reader_password';

-- Allow it to connect and read, nothing else
SELECT format('GRANT CONNECT ON DATABASE %I TO metabase_reader', current_database())
\gexec
GRANT USAGE ON SCHEMA public TO metabase_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase_reader;
-- Tables/views created later by us also become readable
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO metabase_reader;


-- ---------- 2. KPI views ----------

-- Headline numbers (one row)
CREATE OR REPLACE VIEW v_kpi_summary AS
SELECT
    COUNT(*)                                   AS total_orders,
    SUM(total_amount)                          AS total_revenue,
    ROUND(SUM(total_amount) / NULLIF(COUNT(*), 0), 2) AS avg_order_value,
    SUM(quantity)                              AS units_sold,
    COUNT(DISTINCT customer_id)                AS unique_customers
FROM sales;

-- One row per day: for trend charts
CREATE OR REPLACE VIEW v_daily_sales AS
SELECT
    order_date,
    COUNT(*)                                   AS orders,
    SUM(total_amount)                          AS revenue,
    SUM(quantity)                              AS units_sold,
    ROUND(SUM(total_amount) / COUNT(*), 2)     AS avg_order_value
FROM sales
GROUP BY order_date;

-- One row per product: for "best sellers"
CREATE OR REPLACE VIEW v_product_performance AS
SELECT
    product,
    category,
    COUNT(*)                                   AS orders,
    SUM(quantity)                              AS units_sold,
    SUM(total_amount)                          AS revenue
FROM sales
GROUP BY product, category;

-- Views created above need the grant too
GRANT SELECT ON v_kpi_summary, v_daily_sales, v_product_performance TO metabase_reader;