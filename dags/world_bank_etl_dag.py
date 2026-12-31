
import json
import logging
import re

from pathlib import Path
from datetime import datetime, timezone

import pendulum

from airflow.sdk import dag, task, Variable, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from src.de.config import COUNTRY_CODE_mapping, Indicator_code
from src.de.extract import extract_data
from src.de.transform import transform_data
from src.de.storage import save_raw, save_parquet
from src.de.load import load_to_postgres


DATA_DIR = Path("/opt/etl_project/data/airflow_runs")


@dag(
    dag_id="world_bank_etl",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["world-bank", "etl"],
)
def world_bank_etl():

    @task
    def extract():

        context = get_current_context()
        run_id = context["run_id"]

        safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)

        run_dir = DATA_DIR / safe_run_id
        raw_path = run_dir / "raw.json"

        api_url = Variable.get("world_bank_api_url").rstrip("/")
        country_codes = Variable.get(
            "country_codes",
            deserialize_json=True
        )
        incremental_years = int(
            Variable.get("incremental_years")
        )

        end_year = datetime.now(timezone.utc).year
        start_year = end_year - incremental_years + 1

        country_code = ";".join(country_codes)

        invalid_codes = [
                    code for code in country_codes
                    if code not in COUNTRY_CODE_mapping
                ]
        
        if invalid_codes:
            raise ValueError(f"Unsupported country codes: {invalid_codes}")

        url = (
            f"{api_url}/country/{country_code}"
            f"/indicator/{Indicator_code}"
        )

        params = {
            "format": "json",
            "date": f"{start_year}:{end_year}",
            "per_page": 10,
            "page": 1,
        }

        records = extract_data(url, params)

        save_raw(records, raw_path)

        logging.info(f"Extracted {len(records)} records")
        logging.info(f"Saved raw data to {raw_path}")

        return {
        "raw_path": str(raw_path),
        "start_year": start_year,
        "end_year": end_year,
        "country_codes": country_codes
        }


    @task
    def transform(extract_result):

        raw_path = extract_result["raw_path"]
        start_year = extract_result["start_year"]
        end_year = extract_result["end_year"]
        country_codes = extract_result["country_codes"]

        

        with open(raw_path, "r", encoding="utf-8") as file:
            records = json.load(file)


        country_code_mapping = {
            code: COUNTRY_CODE_mapping[code]
            for code in country_codes
        }

        country_name_mapping = {
            name: code
            for code, name in country_code_mapping.items()
        }

        

        reject_values, final_values = transform_data(
            records,
            country_code_mapping,
            country_name_mapping,
            Indicator_code,
            start_year,
            end_year,
        )

        run_dir = Path(raw_path).parent

        valid_path = run_dir / "valid.parquet"
        rejected_path = run_dir / "rejected.parquet"

        save_parquet(final_values, valid_path)
        save_parquet(reject_values, rejected_path)

        logging.info(f"Valid rows: {len(final_values)}")
        logging.info(f"Rejected rows: {len(reject_values)}")

        return {
            "valid_path": str(valid_path),
            "rejected_path": str(rejected_path),
        }


    @task
    def load(paths):

        hook = PostgresHook(
            postgres_conn_id="worldbank_postgres"
        )

        conn = hook.get_conn()

        try:
            load_to_postgres(
                paths["valid_path"],
                conn=conn
            )
        finally:
            conn.close()

        logging.info("World Bank ETL completed successfully.")


    extract_result = extract()
    transformed_paths = transform(extract_result)
    load(transformed_paths)


world_bank_etl()
