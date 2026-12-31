from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="branching_practice",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def branching_practice():

    @task.branch
    def choose_branch():
        return "process_data"

    @task
    def process_data():
        print("Processing data...")

    @task
    def send_notification():
        print("Sending notification...")

    @task(trigger_rule="none_failed_min_one_success")
    def join():
        print("Branching completed.")

    branch_task = choose_branch()
    process_task = process_data()
    notification_task = send_notification()
    join_task = join()

    branch_task >> [process_task, notification_task]
    [process_task, notification_task] >> join_task


branching_practice()