
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="logs_practice",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def logs_practice():

    @task
    def extract():
        print("Starting extraction...")
        print("Connecting to World Bank API...")
        print("Received 100 records.")

    @task
    def clean():
        print("Starting data cleaning...")
        print("Cleaning completed.")

    @task
    def load():
        print("Starting database load...")
        raise ValueError("Simulated database connection failure")

    extract_task = extract()
    clean_task = clean()
    load_task = load()

    extract_task >> clean_task >> load_task


logs_practice()
