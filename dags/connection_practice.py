
from datetime import datetime, timezone

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="connection_practice",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["practice"],
)
def connection_practice():

    @task
    def test_connection():
        hook = PostgresHook(
            postgres_conn_id="worldbank_postgres"
        )

        conn = hook.get_conn()

        print("PostgreSQL connection successful!")
        print(f"Database: {conn.info.dbname}")

        conn.close()

    test_connection()


connection_practice()
