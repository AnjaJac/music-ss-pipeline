from airflow.sdk import dag, task
from datetime import datetime

@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["setup-test"])
def hello_world_dag():
    @task
    def say_hello():
        print("Hello from Airflow!")
    say_hello()

hello_world_dag()
