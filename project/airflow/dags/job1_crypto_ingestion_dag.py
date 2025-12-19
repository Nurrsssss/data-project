from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

PROJECT_PATH = "/Users/nursultantolegen/project"
PYTHON_BIN = "/Users/nursultantolegen/project/.venv/bin/python"

with DAG(
    dag_id="job1_crypto_ingestion",
    start_date=datetime(2025, 12, 1),
    schedule_interval=None,   # запуск вручную
    catchup=False,
    tags=["kafka", "crypto"]
) as dag:

    run_producer = BashOperator(
        task_id="run_wazirx_producer",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"{PYTHON_BIN} src/job1_producer.py"
        )
    )

    run_producer
