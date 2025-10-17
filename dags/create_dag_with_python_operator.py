from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
'''
def greet(age, ti):
    name = ti.xcom_pull(task_ids = "get_name")
    print(f"Hello World! My name is {name} and I am {age} years old.")


def get_name():
    return "Saeed"

default_args = {

    'owner' : "Saeed",
    'retries' : 5,
    'retry_delay' : timedelta(minutes = 2)
}

with DAG(
    dag_id = "my_first_dag_with_python_operator_v04",
    description = "This is the first dag with Python Operator",
    default_args = default_args,
    start_date = datetime(2025, 10, 13),
    schedule = "@daily"
) as dag:
    
    
    task1 = PythonOperator(
        task_id = "greet",
        python_callable = greet,
        op_kwargs = {"age" : 20}
    )
    
    task2 = PythonOperator(
        task_id = "get_name",
        python_callable = get_name
    )

task2 >> task1
'''

# transferring multiple variables between the tasks
'''
def greet(age, ti):
    first_name = ti.xcom_pull(task_ids = "get_name", key="first_name")
    last_name = ti.xcom_pull(task_ids = "get_name", key="last_name")
    print(f"Hello World! My name is {first_name} {last_name} and I am {age} years old.")


def get_name(ti):
    ti.xcom_push(key='first_name', value= "Saeed")
    ti.xcom_push(key='last_name', value= "Rafieepour")

default_args = {

    'owner' : "Saeed",
    'retries' : 5,
    'retry_delay' : timedelta(minutes = 2)
}

with DAG(
    dag_id = "my_first_dag_with_python_operator_v05",
    description = "This is the first dag with Python Operator",
    default_args = default_args,
    start_date = datetime(2025, 10, 13),
    schedule = "@daily"
) as dag:
    
    
    task1 = PythonOperator(
        task_id = "greet",
        python_callable = greet,
        op_kwargs = {"age" : 20}
    )
    
    task2 = PythonOperator(
        task_id = "get_name",
        python_callable = get_name
    )

task2 >> task1
'''

# Adding age in the xcom push and pull

def greet(ti):
    first_name = ti.xcom_pull(task_ids = "get_name", key="first_name")
    last_name = ti.xcom_pull(task_ids = "get_name", key="last_name")
    age = ti.xcom_pull(task_ids = "get_age", key="age")
    print(f"Hello World! My name is {first_name} {last_name} and I am {age} years old.")


def get_name(ti):
    ti.xcom_push(key='first_name', value= "Saeed")
    ti.xcom_push(key='last_name', value= "Rafieepour")

def get_age(ti):
    ti.xcom_push(key='age', value=20)

default_args = {

    'owner' : "Saeed",
    'retries' : 5,
    'retry_delay' : timedelta(minutes = 2)
}

with DAG(
    dag_id = "my_first_dag_with_python_operator_v06",
    description = "This is the first dag with Python Operator",
    default_args = default_args,
    start_date = datetime(2025, 10, 13),
    schedule = "@daily"
) as dag:
    
    
    task1 = PythonOperator(
        task_id = "greet",
        python_callable = greet,
        #op_kwargs = {"age" : 20}
    )
    
    task2 = PythonOperator(
        task_id = "get_name",
        python_callable = get_name
    )

    task3 = PythonOperator(
        task_id = "get_age",
        python_callable = get_age
    )

[task2, task3] >> task1