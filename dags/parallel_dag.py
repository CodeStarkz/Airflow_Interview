from airflow.decorators import dag, task
from pendulum import datetime


# decalring dag

@dag(
    dag_id="parallel_dag",
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    is_paused_upon_creation=True
)

# defining dag function
def paralell_dag():

    # defining tasks
    @task.python(task_id="t1")
    def t1():
        print("hello")

    @task.python(task_id="t2")
    def t2():
        print("world")

    @task.python(task_id="t3")
    def t3():
        print("t3_1")
    @task.python(task_id="t4")
    def t4():
        print("t4_1")

    @task.python(task_id="t5")
    def t5():
        print("t5_1")

    @task.python(task_id="t6")
    def t6():
        print("t6_1")

    # instantiating tasks
    t1= t1()
    t2 = t2()
    t3 = t3()
    t4 = t4()
    t5 = t5()
    t6 = t6()

    # setting dependencies
    t1 >> t2 >>[t3,t4,t5]>>t6

paralell_dag()
