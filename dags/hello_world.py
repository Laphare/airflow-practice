
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="hello_world",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def hello_world():

    @task
    def extract():
        print("Extracting data...")
    
    @task
    def clean():
        print("Cleaning data...")
    
    @task
    def load():
        print("Loading data into database...")

    extract_task = extract()
    clean_task = clean()
    load_task = load()

    extract_task >> clean_task >> load_task


hello_world()
