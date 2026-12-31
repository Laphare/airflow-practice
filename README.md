# World Bank Population ETL Orchestration with Apache Airflow

## 1. Project Overview

An end-to-end ETL orchestration project built with Apache Airflow 3.4.1.

The project integrates an existing Python ETL pipeline with Apache Airflow to extract population data from the World Bank API, transform and validate records, store intermediate datasets in Parquet format, and load validated data into PostgreSQL.

The workflow uses Airflow TaskFlow API, XCom, Variables, and Connections to orchestrate and manage the pipeline.

## 2. Architecture

```text
World Bank API
      |
      v
    Extract
      |
      v
   Raw JSON
      |
      v
   Transform
      |
      +------> Valid Parquet
      |
      +------> Rejected Parquet
                  |
                  v
                 Load
                  |
                  v
              PostgreSQL
```

## 3. Technologies

- Apache Airflow 3.4.1
- Python
- Docker & Docker Compose
- PostgreSQL
- Pandas
- PyArrow
- Requests
- World Bank API

## 4. Key Features

### Workflow Orchestration
- Created an Airflow DAG using the TaskFlow API.
- Defined dependencies between Extract, Transform, and Load tasks.
- Used Airflow to manage workflow execution.

### Data Extraction
- Retrieved population data from the World Bank API.
- Supported multiple countries: GBR, FRA, and DEU.
- Used configurable date ranges and API pagination.
- Saved raw API responses as JSON.

### Data Transformation
- Normalised nested JSON records using Pandas.
- Standardised column names and data types.
- Validated country codes, years, and duplicate records.
- Separated valid and rejected records.
- Stored transformed datasets in Parquet format.

### Data Loading
- Loaded validated Parquet data into PostgreSQL.
- Implemented UPSERT logic using `ON CONFLICT DO UPDATE`.
- Supported repeatable execution without introducing duplicate database records.

### Airflow Integration
- Used XCom to pass task metadata, including file paths and processing parameters.
- Used Airflow Variables for runtime configuration.
- Used Airflow Connections to manage PostgreSQL connection details.
- Mounted the existing ETL source code into Airflow containers.

## 5. Project Structure

```text
project/
│
├── airflow-practice/
│   ├── dags/
│   │   ├── world_bank_etl_dag.py
│   │   ├── branching_practice.py
│   │   ├── catchup_practice.py
│   │   ├── connection_practice.py
│   │   ├── hello_world.py
│   │   ├── logs_practice.py
│   │   ├── retry_practice.py
│   │   └── variables_practice.py
│   │
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   ├── requirements-etl.txt
│   ├── .gitignore
│   └── README.md
│
└── etl-pipelines/
    └── world-bank-population-etl-practice/
        ├── src/
        └── data/
```

The ETL source code is maintained in a separate repository:

https://github.com/Laphare/etl-pipelines

## 6. Prerequisites

- Docker Desktop
- Git
- Python 3
- The companion `etl-pipelines` repository
- A PostgreSQL database for World Bank data

Docker Compose also runs its own PostgreSQL and Redis services for Airflow's internal metadata and task execution infrastructure. These are separate from the PostgreSQL database used by the ETL pipeline.

## 7. Setup and Installation

### Step 1: Clone the repositories

Both repositories should be placed in the same parent directory because Docker Compose uses relative paths to mount the ETL source code.

```bash
git clone https://github.com/Laphare/airflow-practice.git

git clone https://github.com/Laphare/etl-pipelines.git
```

Expected directory structure:

```text
project/
├── airflow-practice/
└── etl-pipelines/
```

### Step 2: Configure environment variables

Navigate to the Airflow project directory:

```bash
cd airflow-practice
```

Create a local `.env` file. This file is intentionally excluded from Git.

Generate a Fernet key using Python:

```bash
python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Create `.env` with the following variables:

```dotenv
AIRFLOW_UID=50000
FERNET_KEY=YOUR_GENERATED_FERNET_KEY

_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=YOUR_LOCAL_PASSWORD
```

Replace the Fernet key and local password with your own values. Do not commit this file.

### Step 3: Build the custom Airflow image

```bash
docker compose build
```

This builds the custom Airflow image with the additional Python dependencies required by the ETL pipeline.

### Step 4: Initialise Airflow

```bash
docker compose up airflow-init
```

This initialises the Airflow metadata database and creates the Airflow administrator account.

### Step 5: Start Airflow

```bash
docker compose up -d
```

Check the running services:

```bash
docker compose ps
```

### Step 6: Access the Airflow UI

Open:

http://localhost:8080

Log in using the administrator credentials configured in `.env`.

## 8. Airflow Configuration

### Airflow Variables

Create the following Variables in the Airflow UI:

| Variable | Value |
|---|---|
| `world_bank_api_url` | `https://api.worldbank.org/v2` |
| `country_codes` | `["GBR", "FRA", "DEU"]` |
| `incremental_years` | `5` |

### PostgreSQL Connection

Create an Airflow Connection with the following settings:

| Field | Value |
|---|---|
| Connection ID | `worldbank_postgres` |
| Connection Type | Postgres |
| Host | `host.docker.internal` |
| Database | `worldbank` |
| Port | `5432` |
| Username | Your PostgreSQL username |
| Password | Your PostgreSQL password |

The PostgreSQL database must be running on the host machine and accessible from Docker.

## 9. Running the Pipeline

1. Open the Airflow UI.
2. Find the `world_bank_etl` DAG.
3. Enable the DAG if it is paused.
4. Trigger the DAG manually.
5. Monitor task execution in the Graph or Grid view.

The pipeline executes three main tasks:

- Extract: Retrieves data from the World Bank API and saves raw JSON.
- Transform: Validates and separates valid and rejected records, saving both as Parquet files.
- Load: Loads validated records into PostgreSQL.

## 10. Data Output

Intermediate files are stored under the mounted ETL data directory:

```text
data/
└── airflow_runs/
    └── <run_id>/
        ├── raw.json
        ├── valid.parquet
        └── rejected.parquet
```

The final validated records are loaded into PostgreSQL.

## 11. Verification

The pipeline was executed successfully more than once.

PostgreSQL verification confirmed:

- 79 total records.
- 3 distinct countries.
- Data covering the period from 2000 to 2026.
- No duplicate records introduced by repeated pipeline execution.

The 2026 GBR record was already present from an earlier manual data operation and was retained during subsequent pipeline runs.

## 12. Stopping Airflow

Stop the running containers:

```bash
docker compose down
```

This stops the containers without deleting persistent Docker volumes.

To start the environment again:

```bash
docker compose up -d
```

## 13. Notes

- This project is intended for local development and learning, not production deployment.
- The ETL source code is maintained in a separate repository.
- Local configuration files, credentials, and generated logs are excluded from Git.
- The World Bank PostgreSQL database must be running before triggering the ETL DAG.