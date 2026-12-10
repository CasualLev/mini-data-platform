-- Runs ONLY the first time Postgres starts with an empty volume.
-- One Postgres server, three separate databases:
--   sales_db  -> our business data (created automatically from POSTGRES_DB)
--   airflow   -> Airflow's internal metadata
--   metabase  -> Metabase's internal settings (users, dashboards)
CREATE DATABASE airflow;
CREATE DATABASE metabase;