
from datetime import datetime, timezone

from airflow.sdk import dag, task, Variable


@dag(
    dag_id="variables_practice",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def variables_practice():

    @task
    def read_variables():

        api_url = Variable.get("world_bank_api_url")

        country_codes = Variable.get(
            "country_codes",
            deserialize_json=True
        )

        incremental_years = int(
            Variable.get("incremental_years")
        )

        print(f"API URL: {api_url}")
        print(f"Country codes: {country_codes}")
        print(f"Incremental years: {incremental_years}")

    read_variables()


variables_practice()
