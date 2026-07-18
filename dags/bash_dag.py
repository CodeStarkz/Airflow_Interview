from airflow.decorators import dag, task
from pendulum import datetime

@dag(
    dag_id="bash_dag",
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    is_paused_upon_creation=True
)

def bash_dag():

    @task.bash(task_id="t1")
    def t1():
        return "whoami"

    @task.bash(task_id="t2")
    def t2():
        return "pwd"

    t1= t1()
    t2= t2()

    t1 >> t2

bash_dag()
