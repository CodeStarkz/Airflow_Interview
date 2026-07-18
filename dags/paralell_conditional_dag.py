from airflow.decorators import dag, task
from pendulum import datetime

# defining dag
@dag (
    dag_id = "paralell_conditional_dag",
    schedule = "@daily",
    start_date = datetime(2021, 1, 1),
    catchup = False,
    is_paused_upon_creation = True
)
def paralell_conditional_dag(**kwargs):

    # defining task
    @task.co
