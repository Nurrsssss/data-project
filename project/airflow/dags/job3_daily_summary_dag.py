from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

PROJECT_PATH = "/Users/nursultantolegen/project"
PYTHON_BIN = "/Users/nursultantolegen/project/.venv/bin/python"

with DAG(
    dag_id="job3_daily_summary",
    start_date=datetime(2025, 12, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["crypto", "analytics"]
) as dag:

    run_daily_summary = BashOperator(
        task_id="run_daily_summary",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"{PYTHON_BIN} src/job3_analytics.py"
        )
    )

    run_daily_summary
