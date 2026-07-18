from airflow.decorators import dag, task
from pendulum import datetime

# declaring dag
@dag(
    dag_id = "pract_flow_dag",
    schedule = '@daily',
    start_date = datetime(2026, 7, 1),
    catchup = True,
    is_paused_upon_creation = True
)

# defining dag
def pract_flow_dag():
    # dags first task to prepare first variable
    @task.python(task_id = "preparing_first_variable")
    def preparing_first_variable(**kwargs):
        ti = kwargs["ti"]
        import random
        first_var = random.randint(30,35)
        print(first_var)
        ti.xcom_push(key = "first_var", value = first_var)
        print("first variable created and pushed")
    @task.python(task_id = "preparing_second_variable")

    def preparing_second_variable(**kwargs):
        ti = kwargs["ti"]
        import random
        second_var = random.randint(30,35)
        print(second_var)
        ti.xcom_push(key = "second_var", value = second_var)
        print("second variable created and pushed")
    @task.python(task_id = "preparing_third_variable")
    def preparing_third_variable(**kwargs):
        ti = kwargs["ti"]
        import random
        third_var = random.randint(35,40)
        print(third_var)
        ti.xcom_push(key = "third_var", value = third_var)
        print("third variable created and pushed")

    @task.python(task_id = "third_variable")
    def third_variable(**kwargs):
        import random
        ti = kwargs["ti"]
        third_var = random.randint(24,30)
        print(third_var)
        ti.xcom_push(key = "third_var", value = third_var)
        print("third variable created and pushed")

    @task.python(task_id = "total_adder")
    def total_adder(**kwargs):
        ti = kwargs["ti"]
        first_var = ti.xcom_pull(key = "first_var", task_ids = "preparing_first_variable")
        second_var = ti.xcom_pull(key = "second_var", task_ids = "preparing_second_variable")
        third_var = ti.xcom_pull(key = "third_var", task_ids = "preparing_third_variable")
        total = first_var + second_var + third_var
        print(total)
        ti.xcom_push(key = "total", value = total)
        print("total value pushed")

    @task.branch(task_id = "decider")
    def decider(**kwargs):
        ti = kwargs["ti"]
        total = ti.xcom_pull(key = "total", task_ids = "total_adder")
        if total > 100:
            return "total_greater_than_100"
        else:
            return "total_less_than_100"

    @task.python(task_id = "total_greater_than_100")
    def total_greater_than_100():
        print("total greater than 100")
    @task.python(task_id = "total_less_than_100")
    def total_less_than_100():
        print("total less than 100")

    @task.bash(task_id = "adming_checker")
    def admin_checker():
        return "whoami"
    # initializing functions
    preparing_first_variable = preparing_first_variable()
    preparing_second_variable = preparing_second_variable()
    preparing_third_variable = preparing_third_variable()
    total_adder = total_adder()
    decider = decider()
    total_greater_than_100 = total_greater_than_100()
    total_less_than_100 = total_less_than_100()
    admin_checker = admin_checker()
    # setting dependencies
    (admin_checker >> [preparing_first_variable, preparing_second_variable, preparing_third_variable] >> total_adder >>
     decider >> [total_greater_than_100, total_less_than_100])


pract_flow_dag()
