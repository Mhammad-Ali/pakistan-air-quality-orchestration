"""Paths and settings shared by the DAGs (inside the Airflow container)."""
WAREHOUSE = "/opt/projects/warehouse"       # Project 1, mounted read-write (dbt writes target/)
FORECASTING = "/opt/projects/forecasting"   # Project 2, mounted read-only
DOCS = "/opt/airflow/project/docs"          # this project's docs/ folder

JOBS_PY = "/home/airflow/venvs/jobs/bin/python"
DBT = "/home/airflow/venvs/dbt/bin/dbt"

WINDOW_DAYS = 7          # every run reloads the last 7 days, so late data fills in
CITIES = 8
MAX_LAG_DAYS = 5         # fail if the newest complete day is older than this
FACT = "analytics_marts.fact_hourly_observation"
