from datetime import datetime
from airflow import DAG
from airflow.providers.mysql.operators.mysql import MySqlOperator

default_args = {"owner": "Saeed"}
'''
with DAG(
    dag_id="mysql_test_dag",
    start_date=datetime(2025, 10, 15),
    schedule=None,   # run manually
    catchup=False,
) as dag:

    query = MySqlOperator(
        task_id="select_users",
        mysql_conn_id="mysql_connection",
        sql="SELECT * FROM users;",
    )

'''