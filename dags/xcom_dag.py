from airflow.decorators import dag, task
from pendulum import datetime


# define dag
@dag(
    dag_id = "xcom_dag",
    schedule = "@daily",
    start_date = datetime(2021, 1, 1),
    catchup = False,
    is_paused_upon_creation = True
)
# dag function definition

def xcom_dag():

    # Defining task
    @task.python(
        task_id = "t1"
    )
    def t1(**kwargs):
        import os
        #extracting ti from kwargs
        ti = kwargs["ti"]
        current_dir = os.getcwd()
        list_of_files = os.listdir(current_dir)
        ti.xcom_push(key = "list_of_files", value = list_of_files)
        ti.xcom_push(key = "current_dir", value = current_dir)

    @task.python(task_id = "t2")
    def t2(**kwargs):
        import os
        ti = kwargs["ti"]
        working_dir = ti.xcom_pull(key = "current_dir", task_ids = "t1")
        list_of_files = ti.xcom_pull(key = "list_of_files", task_ids = "t1")
        print(f"Working Directory: {working_dir}")
        print(f"List of Files: {list_of_files}")

    t1 = t1()
    t2 = t2()

    t1 >> t2

xcom_dag()



