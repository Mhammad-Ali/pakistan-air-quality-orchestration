# Pakistan Air Quality Pipeline, Orchestrated with Airflow

This project turns two earlier projects into one system that runs itself. **Apache Airflow** loads new weather and air quality data every day, rebuilds the [data warehouse](https://github.com/Mhammad-Ali/pakistan-air-quality-warehouse) with dbt, checks the result with a quality gate, and retrains the [24-hour PM2.5 forecast](https://github.com/Mhammad-Ali/pakistan-pm25-forecasting) every week.

**Results from the first runs:**
- The daily pipeline ran in **about 37 seconds**, extended the warehouse from 15 to **22 December 2026** without manual work, and passed every check: **7 of 7 days complete** for all 8 cities, **0 duplicate rows**, and **all 26 dbt tests passing**.
- **Running it again was safe.** A second run overlapping 6 of the same 7 days still found 0 duplicates, because the loader overwrites rows instead of adding them.
- The weekly retrain on the new data improved the models' lead over the baseline: the best realistic model went from **3% to 5% better**, and the model with a weather forecast from **11% to 13% better**.

## The daily pipeline

![Daily pipeline in Airflow](docs/airflow_daily_graph.png)

| Task | What it does |
|---|---|
| `load_weather`, `load_air_quality` | Run the warehouse project's loader for the **last 7 days**, from the Open-Meteo weather archive and air quality API |
| `dbt_build` | Rebuild the staging, fact and dimension models and run all 26 data tests |
| `quality_gate` | Check the result and record one row per run in [docs/run_log.csv](docs/run_log.csv); fail the run if anything is wrong |

**Why reload 7 days, not 1?** The weather archive fills in the most recent days late. Each run reloads the whole week, and the loader *upserts* (it overwrites an existing city-hour instead of adding a second copy), so a gap is repaired by the next runs without anyone touching it. dbt's incremental model picks up reloaded rows because it filters on load time, not on the hour they describe.

**What the quality gate checks:**

| Check | Rule | Fails the run when |
|---|---|---|
| Completeness | a day is complete when all 8 cities have all 24 hours of both PM2.5 and temperature | no day in the last 5 is complete |
| Duplicates | each city-hour appears once in the fact table | any city-hour appears twice |
| dbt tests | the 26 tests from the warehouse project | any test fails |

### Daily runs so far

| Run | Window | Complete days | Newest complete day | Duplicates | dbt tests | Status |
|---|---|---|---|---|---|---|
| Scheduled | 15–21 Dec 2026 | 7/7 | 21 Dec | 0 | 26 passed | passed |
| Manual rerun | 16–22 Dec 2026 | 7/7 | 22 Dec | 0 | 26 passed | passed |

## The weekly pipeline

`retrain` → `record_results`, every Sunday at 09:00 Pakistan time.

<p align="center"><img src="docs/airflow_weekly_graph.png" alt="Weekly pipeline in Airflow" width="560"></p>

The forecasting project is mounted **read-only**. Its code is copied to a scratch folder and run there, so a retrain never overwrites the charts committed in that project. Each run's scores are added to [docs/retrain_log.csv](docs/retrain_log.csv).

| | Original project (data to 15 Dec) | Airflow retrain (data to 22 Dec) |
|---|---|---|
| "Same as today" baseline, test MAE | 24.22 | 24.92 |
| Best realistic model | Linear model, 23.45 (3% better) | Linear model, 23.58 (5% better) |
| Best model given the actual weather | Gradient boosting, log change, 21.46 (11% better) | Same model, 21.63 (13% better) |

The test period runs from November, so the extra week adds more of the hardest smog weeks to it. All errors rose slightly, the baseline's most.

## How it runs

```mermaid
flowchart LR
    subgraph C[Airflow container]
        S[Scheduler + web UI]
        J[jobs venv:<br/>loader, forecasting]
        D[dbt venv:<br/>dbt-postgres]
    end
    W[(Warehouse PostgreSQL<br/>Project 1)]
    P1[Warehouse project folder<br/>read-write]
    P2[Forecasting project folder<br/>read-only]
    O[Open-Meteo APIs]
    S --> J & D
    J --> O
    J --> W
    D --> W
    P1 -.mounted.-> C
    P2 -.mounted.-> C
```

- **One container**, Airflow 2.10 in standalone mode (scheduler and web UI together), built from [airflow/Dockerfile](airflow/Dockerfile).
- **Two separate Python environments** inside it, one for dbt and one for the projects' code, so their libraries never clash with Airflow's own.
- The earlier projects are **mounted, not copied**, so Airflow always runs their current code. The warehouse's PostgreSQL is reached at `host.docker.internal`.

## Lessons learned

- **Pin the versions your libraries depend on.** The first retrain failed with an import error inside MLflow: a fresh install had pulled SQLAlchemy 2.1, which removed a class MLflow 2 still imports. Pinning `sqlalchemy<2.1` fixed it. The data step had already worked, so the error only showed once the model step started.
- **Design every run to be safe to repeat.** Reloading a window and overwriting rows means a rerun, a retry or a late correction never creates duplicates. The quality gate checks this on every run rather than trusting it.
- **Keep scheduled jobs away from committed results.** Running the forecasting code against a read-only mount and a scratch folder keeps a weekly retrain from silently changing another repository's charts.
- **Read the whole log.** Airflow's own message only says the command returned exit code 1. The real cause was 20 lines higher, in the command's output.

## Limitations

- **Development mode.** Standalone Airflow uses SQLite and runs one task at a time. A production setup would use PostgreSQL for Airflow's metadata and a parallel executor, so the two loads could truly run at the same time.
- **No alerts yet.** A failed run is marked red in Airflow, but nobody is notified. An email or Slack alert on failure is the obvious next step.
- **Retraining is not deployment.** The weekly run retrains and scores the models but does not publish forecasts anywhere. Serving the latest model's predictions would be the next stage.
- **The loader keeps going when a chunk fails** and only logs it. The quality gate catches the resulting gaps, but a stricter loader would fail the task straight away.
- **One machine.** Everything runs on a laptop with Docker; it has not been tested on a cluster or a cloud scheduler.

## How to run it

Requirements: Docker, and the [warehouse](https://github.com/Mhammad-Ali/pakistan-air-quality-warehouse) and [forecasting](https://github.com/Mhammad-Ali/pakistan-pm25-forecasting) projects in sibling folders, with the warehouse's `.env` file in place.

```bash
cd ../pakistan-air-quality-warehouse && docker compose up -d && cd -
docker compose up -d --build
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Open http://127.0.0.1:8080 and log in as `admin` with that password. Both pipelines start unpaused; the daily one runs at once for the latest day. To start the weekly one by hand:

```bash
docker compose exec airflow airflow dags trigger pm25_forecast_weekly
```

## Project structure

```
airflow/Dockerfile        Airflow 2.10 image with separate dbt and jobs environments
dags/air_quality_daily.py daily load, dbt build and quality gate
dags/forecast_weekly.py   weekly retrain and score logging
dags/aq_common.py         shared paths and settings
docker-compose.yml        the Airflow container and its mounts
docs/                     pipeline graphs, run log and retrain log
```

## Data source

Weather and air quality from [Open-Meteo](https://open-meteo.com) (CC BY 4.0); air quality from CAMS via Open-Meteo.
