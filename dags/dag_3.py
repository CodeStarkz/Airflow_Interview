from airflow.decorators import dag, task
from pendulum import datetime

@dag(dag_id="dag_3",
        schedule="@daily",
        start_date=datetime(2021, 1, 1),
        catchup=False,
        is_paused_upon_creation=True)
def dag_3():
    @task.bash(task_id="t1")
    def t1():
        return "echo 'hello'"

    @task.python(task_id="t2")
    def t2():
        l=[]
        for i in range(10):
            l.append(i)
        print(l)

    t1 =t1()
    t2 =t2()

    t1 >> t2

dag_3()
