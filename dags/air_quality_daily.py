"""Daily pipeline: load the last 7 days, rebuild the warehouse, and check the result.

    load_weather ─┐
                  ├─> dbt_build ─> quality_gate
    load_air ─────┘

Every run reloads a 7-day window rather than one day. The weather archive fills in
recent days late, and the loader's upsert overwrites earlier rows instead of
duplicating them, so a missing day is repaired by the next runs without manual work.
"""
import csv
import json
import os
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from aq_common import CITIES, DBT, DOCS, FACT, JOBS_PY, MAX_LAG_DAYS, WAREHOUSE, WINDOW_DAYS

WINDOW = "--start {{ macros.ds_add(ds, -%d) }} --end {{ ds }}" % (WINDOW_DAYS - 1)
LOAD = f"cd {WAREHOUSE} && {JOBS_PY} -m ingestion.load_open_meteo --source "

RUN_LOG_FIELDS = ["run_id", "logical_date", "window_start", "window_end", "complete_days",
                  "latest_complete_day", "lag_days", "duplicate_rows", "dbt_models_ok",
                  "dbt_tests_passed", "dbt_tests_failed", "status"]


def dbt_summary() -> dict:
    """Count model and test results from dbt's run_results.json."""
    path = Path(WAREHOUSE) / "dbt" / "target" / "run_results.json"
    results = json.loads(path.read_text())["results"]
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    models = [r for r in results if r["unique_id"].startswith("model.")]
    return {
        "dbt_models_ok": sum(r["status"] == "success" for r in models),
        "dbt_tests_passed": sum(r["status"] == "pass" for r in tests),
        "dbt_tests_failed": sum(r["status"] in ("fail", "error") for r in tests),
    }


def check_quality(ds: str, run_id: str, **_) -> dict:
    """Completeness, duplicates and freshness for the window; one row per run in docs/run_log.csv."""
    import psycopg2

    end = date.fromisoformat(ds)
    start = end - timedelta(days=WINDOW_DAYS - 1)
    conn = psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                            dbname=os.environ["POSTGRES_DB"])
    with conn, conn.cursor() as cur:
        # A day is complete when all 8 cities have all 24 hours of both PM2.5 and temperature
        cur.execute(f"""
            select observed_at::date as day,
                   count(pm2_5_ugm3) as pm25_hours, count(temperature_c) as temp_hours
            from {FACT}
            where observed_at >= %s and observed_at < %s
            group by 1 order by 1""", (start, end + timedelta(days=1)))
        days = cur.fetchall()
        cur.execute(f"""
            select count(*) - count(distinct (city_key, observed_at))
            from {FACT} where observed_at >= %s and observed_at < %s""", (start, end + timedelta(days=1)))
        duplicates = cur.fetchone()[0]
    conn.close()

    expected = CITIES * 24
    complete = [d for d, pm, temp in days if pm == expected and temp == expected]
    latest = max(complete) if complete else None
    lag = (end - latest).days if latest else None

    row = {"run_id": run_id, "logical_date": ds, "window_start": start.isoformat(),
           "window_end": end.isoformat(), "complete_days": f"{len(complete)}/{WINDOW_DAYS}",
           "latest_complete_day": latest.isoformat() if latest else "", "lag_days": lag,
           "duplicate_rows": duplicates, **dbt_summary()}

    problems = []
    if duplicates:
        problems.append(f"{duplicates} duplicate city-hours")
    if lag is None or lag > MAX_LAG_DAYS:
        problems.append(f"no complete day in the last {MAX_LAG_DAYS} days")
    if row["dbt_tests_failed"]:
        problems.append(f"{row['dbt_tests_failed']} dbt tests failed")
    row["status"] = "failed: " + "; ".join(problems) if problems else "passed"

    log_path = Path(DOCS) / "run_log.csv"
    new_file = not log_path.exists()
    with log_path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=RUN_LOG_FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)

    print(json.dumps(row, indent=2, default=str))
    if problems:
        raise AirflowFailException("Quality gate failed: " + "; ".join(problems))
    return row


with DAG(
    dag_id="pakistan_air_quality_daily",
    description="Load the last 7 days from Open-Meteo, rebuild the dbt warehouse, check quality",
    schedule="0 8 * * *",                      # 08:00 Pakistan time
    start_date=pendulum.datetime(2026, 12, 15, tz="Asia/Karachi"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["warehouse", "dbt", "data-quality"],
) as dag:
    load_weather = BashOperator(task_id="load_weather", bash_command=LOAD + "weather " + WINDOW)
    load_air = BashOperator(task_id="load_air_quality", bash_command=LOAD + "air_quality " + WINDOW)
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {WAREHOUSE}/dbt && {DBT} build --profiles-dir .",
    )
    quality_gate = PythonOperator(task_id="quality_gate", python_callable=check_quality, retries=0)

    [load_weather, load_air] >> dbt_build >> quality_gate
