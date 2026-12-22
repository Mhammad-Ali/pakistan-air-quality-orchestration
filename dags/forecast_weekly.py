"""Weekly pipeline: retrain the 24-hour PM2.5 forecast on the latest warehouse data.

    retrain ─> record_results

The forecasting project is mounted read-only. Its code is copied to a scratch folder
and run there, so retraining never overwrites the charts committed in that project.
Each run's scores are appended to docs/retrain_log.csv.
"""
import csv
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from aq_common import DOCS, FORECASTING, JOBS_PY

SCRATCH = "/tmp/forecasting"
FIELDS = ["run_id", "logical_date", "baseline_mae", "best_realistic_model", "best_realistic_mae",
          "best_with_weather_model", "best_with_weather_mae"]


def record_results(ds: str, run_id: str, **_) -> dict:
    with open(Path(SCRATCH) / "docs" / "summary.csv") as f:
        rows = {r["model"]: float(r["mae"]) for r in csv.DictReader(f)}
    baseline = rows["Baseline: same as today"]
    realistic = {m: v for m, v in rows.items() if not m.startswith("Baseline") and "weather" not in m}
    weather = {m: v for m, v in rows.items() if "weather" in m}
    best_r, best_w = min(realistic, key=realistic.get), min(weather, key=weather.get)
    row = {"run_id": run_id, "logical_date": ds, "baseline_mae": baseline,
           "best_realistic_model": best_r, "best_realistic_mae": realistic[best_r],
           "best_with_weather_model": best_w, "best_with_weather_mae": weather[best_w]}

    path = Path(DOCS) / "retrain_log.csv"
    new_file = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)
    print(row)
    return row


with DAG(
    dag_id="pm25_forecast_weekly",
    description="Retrain the 24-hour PM2.5 forecast on the latest warehouse data",
    schedule="0 9 * * 0",                      # Sundays, 09:00 Pakistan time
    start_date=pendulum.datetime(2026, 12, 15, tz="Asia/Karachi"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=10)},
    tags=["ml", "mlflow"],
) as dag:
    retrain = BashOperator(
        task_id="retrain",
        bash_command=(
            f"rm -rf {SCRATCH} && mkdir -p {SCRATCH}/docs && cp -r {FORECASTING}/src {SCRATCH}/ "
            f"&& cd {SCRATCH} && {JOBS_PY} -m src.run_all --refresh"
        ),
    )
    record = PythonOperator(task_id="record_results", python_callable=record_results)

    retrain >> record
