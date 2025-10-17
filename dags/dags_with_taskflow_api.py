from datetime import datetime, timedelta
from airflow.decorators import task, dag


default_args = {
    'owner' : "Saeed",
    'retries' : 5,
    'retry_delay' : timedelta(minutes = 2)
}
'''
@dag (dag_id = "dag_with_taskflow_api",
      default_args = default_args,
      start_date = datetime(2025, 10, 13),
      schedule = "@daily")
def hello_world_etl():
    
    @task()
    def get_name():
        return "Saeed"
    
    @task()
    def get_age():
        return 19
    
    @task()
    def greet(name, age):
        print(f'Hello World! My name is {name} and my age is {age}')

    name = get_name()
    age = get_age()

    greet(name, age)

greet_dage = hello_world_etl()
'''
@dag (dag_id = "dag_with_taskflow_api",
      default_args = default_args,
      start_date = datetime(2025, 10, 13),
      schedule = "@daily")
def hello_world_etl():
    
    @task(multiple_outputs=True)
    def get_name():
        return {'first_name' : "Saeed",
                "last_name" : "Rafieepour"
        }
    
    @task()
    def get_age():
        return 19
    
    @task()
    def greet(first_name, last_name, age):
        print(f'Hello World! My name is {first_name} {last_name} and my age is {age}')

    name_dic = get_name()

    age = get_age()

    greet(first_name = name_dic['first_name'], last_name=name_dic['last_name'], age=age)

greet_dage = hello_world_etl()



