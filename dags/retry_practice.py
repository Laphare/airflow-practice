from datetime import datetime, timezone, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="retry_practice",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def retry_practice():

    @task(retries=2, retry_delay=timedelta(seconds=10))
    def extract():
        print("Attempting to extract data...")
        raise ValueError("Simulated extraction failure")

    @task
    def check_source():
        print("Checking source...")

    @task(trigger_rule="none_failed_min_one_success")
    def clean():
        print("Cleaning data...")

    @task
    def load():
        print("Loading data...")

    extract_task = extract()
    check_source_task = check_source()
    clean_task = clean()
    load_task = load()

    [extract_task, check_source_task] >> clean_task
    clean_task >> load_task


retry_practice()