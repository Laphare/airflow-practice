from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="catchup_practice",
    schedule="@daily",
    start_date=datetime(2026, 12, 26, tzinfo=timezone.utc),
    catchup=True,
    tags=["practice"],
)
def catchup_practice():

    @task
    def run_task():
        print("Catchup practice running...")

    run_task()


catchup_practice()