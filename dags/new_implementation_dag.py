from airflow.decorators import dag,task
from airflow.utils import retries
from pendulum import datetime
from datetime import timedelta

default_args = {
    "retries":3,
    "retry_delay":timedelta(minutes=5)
}
@dag(
    dag_id="new_implementation_dag",
    start_date=datetime(2021,1,1),
    schedule_interval="@daily",
    default_args=default_args
)

def new_implementation_dag():
    @task.python(task_id="Check_For_File")
    def Check_For_File(**kwargs):
        import os
        ti=kwargs["ti"]
        Data_Recieve_Folder ="/Users/abhisheksingh/Airflow_Interview/Data_Raw/"
        if os.lseek(Data_Recieve_Folder,0,0):
            print("File Exists")
            files_recieved= os.listdir(Data_Recieve_Folder)
            ti.xcom_push(key="files_recieved",value=files_recieved)
            return (files_recieved)
        else:
            return("File Doesn't Exists")


    @task.branch(task_id="decider")
    def decider(**kwargs):
        ti=kwargs["ti"]
        files_recieved_status=ti.xcom_pull(key="files_recieved",task_ids="Check_For_File")
        if files_recieved_status == "files_recieved":
            return "Check_For_Data_Quality"
        else:
            return "Emails_sent_to_Retailer"

    @task.python(
        taks_id ="Emails_sent_to_Retailer"
    )
    def Emails_sent_to_Retailer():
        print("Emails sent to retailer")

    @task.python(task_id="Check_For_Data_Quality")
    def Check_For_Data_Quality():
        print("Data Quality Checked")

    @task.python(
        task_id="Email_Data_Quality_Report"
    )
    def Email_Data_Quality_Report():
        print("Email sent to Data Quality Team")

    @task.python(
        task_id= "Move_file_to_Internal_Folders"
    )
    def Move_file_to_Internal_Folders():
        print("File moved to Internal Folder")

    @task.python(
        task_id = "Data_Cleaning"
    )
    def Data_Cleaning():
        print("Data Cleaned")
    @task.python(
        task_id = "Data_Transformation"
    )
    def Data_Transformation():
        print("Data Transformed")

    @task.python(
        task_id = "Report_Generation"
    )
    def Report_Generation():
        print("Report Generated")

    @task.python(
        task_id = "Ingestion_to_DB"
    )
    def Ingestion_to_DB():
        print("Data Ingested to DB")

    # Instancing tasks
    Check_For_File=Check_For_File()
    decider=decider()
    Emails_sent_to_Retailer=Emails_sent_to_Retailer()
    Check_For_Data_Quality=Check_For_Data_Quality()
    Email_Data_Quality_Report=Email_Data_Quality_Report()
    Move_file_to_Internal_Folders=Move_file_to_Internal_Folders()
    Data_Cleaning=Data_Cleaning()
    Data_Transformation=Data_Transformation()
    Report_Generation=Report_Generation()
    Ingestion_to_DB=Ingestion_to_DB()

    # Setting Dependencies order
    Check_For_File >> decider >> [Emails_sent_to_Retailer,Check_For_Data_Quality] >> [Email_Data_Quality_Report,Move_file_to_Internal_Folders] >> [Data_Cleaning,Data_Transformation] >> [Report_Generation,Ingestion_to_DB]

new_implementation_dag()