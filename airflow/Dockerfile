FROM apache/airflow:2.10.5-python3.12

# Two separate virtual environments, so the projects' libraries never clash with Airflow's:
#   dbt  -> dbt-postgres, for the warehouse models and tests
#   jobs -> the loader (Project 1) and the forecasting code (Project 2)
# SQLAlchemy is pinned below 2.1: version 2.1 removed a class that MLflow 2 imports.
RUN python -m venv /home/airflow/venvs/dbt \
 && /home/airflow/venvs/dbt/bin/pip install --no-cache-dir "dbt-postgres~=1.9.0" \
 && python -m venv /home/airflow/venvs/jobs \
 && /home/airflow/venvs/jobs/bin/pip install --no-cache-dir \
      "requests>=2.31" "psycopg2-binary>=2.9" "python-dotenv>=1.0" \
      "pandas>=2.2" "scikit-learn>=1.5" "mlflow>=2.16,<3" "matplotlib>=3.8" \
      "sqlalchemy>=2.0.30,<2.1"
