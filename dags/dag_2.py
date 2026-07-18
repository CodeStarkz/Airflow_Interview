from airflow.decorators import dag, task
from pendulum import datetime

@dag(
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    dag_id="dag_2",
    is_paused_upon_creation=False
)
def dag_2():

    # Fixed: Bash commands must be returned as valid Python strings
    @task.bash(task_id="t1")
    def t1():
        return "echo 'hello'"

    @task.bash(task_id="t2")
    def t2():
        return "echo 'hello world'"

    # Fixed: Call the task functions to instantiate them, then set the dependency
    task_1 = t1()
    task_2 = t2()

    task_1 >> task_2

dag_2()