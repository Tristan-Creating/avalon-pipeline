FROM apache/airflow:2.10.4-python3.11

# dbt runs inside the Airflow workers (BashOperator)
RUN pip install --no-cache-dir "dbt-postgres==1.9.*"
