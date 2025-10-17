from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner" : "Saeed",
    "retries" : 5,
    "retry_delay" : timedelta(minutes=2)
}

with DAG(
    dag_id = "Dag_with_cron_expression_v03",
    default_args = default_args,
    description = "The dag by using cron expressions",
    start_date  = datetime(2025, 10, 1),
    #schedule ="@daily",
    schedule = "0 3 * * Tue,Fri",
    catchup = True
) as dag:

    task1 = BashOperator(
        task_id = "Task_1",
        bash_command = 'echo "Hello This is the dag using cron expression"'

    )

    task1