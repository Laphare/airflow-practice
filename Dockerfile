FROM apache/airflow:3.4.1

COPY requirements-etl.txt /requirements-etl.txt

RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements-etl.txt