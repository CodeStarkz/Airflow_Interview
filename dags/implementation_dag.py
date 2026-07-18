"""
Here we are implementing a dag workflow, which will
first check is system admin (task 1)
then  paralelly three task that will be executed that will and assign a value

task 2  ( 1<x=<10)
task 3  ( 20<x=<40)
task 4  ( 40<x=<50)

task 5 (add all the values)

task 6 (a decider that will decide which task to execute)

task 7 (if total value > 100)
task 8 (if total value < 100)


"""
from airflow.decorators import dag, task
from pendulum import datetime
from datetime import timedelta
default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

# implementing dag
@dag(
    dag_id="implementation_dag",
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    is_paused_upon_creation=True,
    default_args=default_args
)
#defining dag function
def implementation_dag():

    # defining task
    @task.bash(task_id="system_admin_checker")
    def system_admin_checker():
        return "whoami"
    @task.python(task_id="first_random_variable_generator")
    def first_random_variable_generator(**kwargs):
        ti=kwargs["ti"]
        import random
        first_var=random.randint(1,11)
        ti.xcom_push(key="first_var",value=first_var)
        print("first variable picked")

    @task.python(task_id="second_random_variable_generator")
    def second_random_variable_generator(**kwargs):
        ti=kwargs["ti"]
        import random
        second_var=random.randint(20,41)
        ti.xcom_push(key="second_var",value=second_var)
        print("second variable picked")
    @task.python(task_id="third_random_variable_generator")
    def third_random_variable_generator(**kwargs):
        ti=kwargs["ti"]
        import random
        third_var=random.randint(40,51)
        ti.xcom_push(key="third_var",value=third_var)
        print("third variable picked")

    @task.python(task_id="total_adder")
    def total_adder(**kwargs):
        ti=kwargs["ti"]
        first_var=ti.xcom_pull(key="first_var",task_ids="first_random_variable_generator")
        second_var=ti.xcom_pull(key="second_var",task_ids="second_random_variable_generator")
        third_var=ti.xcom_pull(key="third_var",task_ids="third_random_variable_generator")
        total=first_var+second_var+third_var
        ti.xcom_push(key="total",value=total)
        print("total value pushed")

    @task.branch(task_id="decider")
    def decider(**kwargs):
        ti=kwargs["ti"]
        total=ti.xcom_pull(key="total",task_ids="total_adder")
        if total>100:
            return "total_greater_than_100"
        else:
            return "total_less_than_100"

    @task.python(task_id="total_greater_than_100")
    def total_greater_than_100():
        print("total greater than 100")
    @task.python(task_id="total_less_than_100")
    def total_less_than_100():
        print("total less than 100")

    # instanceing tasks
    system_admin_checker=system_admin_checker()
    first_random_variable_generator=first_random_variable_generator()
    second_random_variable_generator=second_random_variable_generator()
    third_random_variable_generator=third_random_variable_generator()
    total_adder=total_adder()
    #decider=decider()
    total_greater_than_100=total_greater_than_100()
    total_less_than_100=total_less_than_100()
    #setting dependencies
    (system_admin_checker >> [first_random_variable_generator, second_random_variable_generator, third_random_variable_generator] >>
     total_adder >> decider() >> [total_greater_than_100, total_less_than_100])

# calling dag function
implementation_dag()
