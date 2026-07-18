from airflow.decorators import dag, task
from pendulum import datetime

@dag(
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    dag_id="first_dag",
    is_paused_upon_creation=False
)
def first_dag():
    @task.python(task_id="t1")
    def t1():
        print("hello")

    @task.python(task_id="t2")
    def t2():
        print("Hello World")

    # Fixed: Indented inside the DAG function
    ph = t1()
    pd = t2()

    ph >> pd

# Fixed: Explicitly instantiate the DAG
first_dag()
