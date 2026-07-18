from airflow.decorators import dag, task
from alembic.util import status
from pendulum import datetime
from datetime import timedelta

from tornado.process import task_id

"""
NIQ data flow 
"""
default_args = {"owner": "abhishek",
                "retries":3,
                "retry_delay":timedelta(minutes=5) }
@dag(
    dag_id="NIQ_data_flow",
    start_date =datetime(2026,7,1),
    schedule_interval="@daily",
    default_args = default_args
)
def NIQ_data_flow():


    # NIQ login task
    @task.branch(task_id ="NIQ_login")
    def NIQ_login():
        from random import randint
        status=["success","failed"]
        final_status= status[randint(0,1)]

        if final_status == "failed":
            return "mail_for_failure"
        else:
            return "fetch_processed_job_status"
    @task.branch(task_id ="NIQ_processed_job_status")
    def NIQ_processed_job_status(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        GRFE_Processed_Data= "data"
        ti.xcoms_push(key=GRFE_Processed_Data, value=GRFE_Processed_Data)
        final_status= status[randint(0,1)]
        if final_status == "failed":
            return "mail_for_failure"
        else:
            return "filter_failed_job_status"
    @task.python(task_id ="filter_failed_job_status")
    def filter_failed_job_status(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        all_processed_data = ti.xcom_pull(task_ids="NIQ_processed_job_status")
        data_with_failed_status = "failed or interrupted list after filtering the list"
        ti.xcom_push(key=data_with_failed_status, value=data_with_failed_status)

    @task.python(task_id ="fetching_KPI_Interrupted")
    def fetching_KPI_Interrupted(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        list_of_retailer_to_fetch_KPI = ti.xcom_pull(key="data_with_failed_status", task_ids="filter_failed_job_status")
        """
        have to download the kpi for each retailer of last 8 weeks and last year same week
        """
        """
        all kpi combined into a single csv file
        """
        path_to_downloaded_KPI = "full kpi csv"
        ti.xcom_push(key=path_to_downloaded_KPI, value=path_to_downloaded_KPI)
    @task.branch(task_id ="KPI_validattion_decide_action")
    def KPI_validattion_decide_action(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        KPI_data= ti.xcom_pull(task_ids="fetching_KPI_Interrupted", key ="path_to_downloaded_KPI")
        """
        validate the KPI and decide the action for each retailer 
        """
        temp_devitation =[randint(20,100)]
        last_year_value =[randint(0,1)]
        if temp_devitation[0] < 25:
            return Approve_job
        elif temp_devitation[0] > 25 and last_year_value==1:
            return Approve_Job
        elif temp_devitation[0] > 25 and last_year_value==0:
            return Email_sent_to_retailer
        else :
            return Nullify_the_job
    @task.python(task_id ="Approve_job")
    def Approve_job(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        print("Job Approved")
    @task.python(task_id ="Nullify_the_job")
    def Nullify_the_job(**kwargs):
        from random import randint
        print("Job Nullified")
    @task.python(task_id ="Email_sent_to_retailer")
    def Email_sent_to_retailer(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        print("Email sent to retailer")
    @task.python(task_id="mail_for_failure")
    def mail_for_failure(**kwargs):
        from random import randint
        ti=kwargs["ti"]
        print("mail sent for failure")
    # Initializing the tasks
    NIQ_login=NIQ_login()
    NIQ_processed_job_status=NIQ_processed_job_status()
    filter_failed_job_status=filter_failed_job_status()
    fetching_KPI_Interrupted=fetching_KPI_Interrupted()
    KPI_validattion_decide_action=KPI_validattion_decide_action()
    approve_job=Approve_job()
    mail_for_failure = mail_for_failure()


    # Setting Dependencies order

    NIQ_login >> [filter_failed_job_status,mail_for_failure] >> fetching_KPI_Interrupted >> KPI_validattion_decide_action >> [Approve_job,mail_for_failure]



