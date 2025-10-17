from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': "Saeed",
    # 'retries': 5,
    # 'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id="my_first_dag_v4",
    default_args=default_args,
    description="This is my first DAG",
    start_date=datetime(2025, 10, 11, 2),
    schedule="@daily",     
    catchup=False,        
    tags=["example"],      # optional, helps organize in UI
) as dag:

    task1 = BashOperator(
        task_id="my_first_task",
        bash_command='echo "hello world, this is the first task"'

    )

    task2 = BashOperator(
        task_id = 'second_task',
        bash_command = 'echo " Hey I am task 2 and will be running after task 1"'
    )

    task3 = BashOperator(
        task_id ="third_task",
        bash_command = 'echo "Hey I am task 3 and will be running at the same time task 2 is running"'
    )

    # Task dependencies (method 1)
    #task1.set_downstream(task2)
    #task1.set_downstream(task3)

    # # Task dependencies (method 2)
    #task1 >> task2
    #task1 >> task3

    # Task dependencies (method 3)
    task1 >> [task2, task3]


