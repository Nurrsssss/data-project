from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

PROJECT_PATH = "/Users/nursultantolegen/project"
PYTHON_BIN = "/Users/nursultantolegen/project/.venv/bin/python"

with DAG(
    dag_id="job2_clean_store",
    start_date=datetime(2025, 12, 1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["crypto", "cleaner"]
) as dag:

    run_cleaner = BashOperator(
        task_id="run_crypto_cleaner",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"{PYTHON_BIN} src/job2_cleaner.py"
        )
    )

    run_cleaner
