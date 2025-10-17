from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "Saeed",
    # "retries": 5,
    # "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="my_dag",
    default_args=default_args,
    description="This is my first DAG",
    start_date=datetime(2025, 10, 11, 2),
    schedule="@daily",      # ✅ correct key for Airflow 3.x
    catchup=True,          # ✅ stops it from back-running old dates
    tags=["example"],       # optional, helps organize in the UI
) as dag:
    task1 = BashOperator(
        task_id="my_task",
        bash_command='echo "hello world, this is the first task"'
    )
