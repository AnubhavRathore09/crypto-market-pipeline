from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "anubhav",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="crypto_bigquery_dbt_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 29),
    schedule_interval="*/15 * * * *",
    catchup=False,
    tags=["crypto", "bigquery", "dbt"],
) as dag:

    load_to_bq = BashOperator(
        task_id="load_parquet_to_bigquery",
        bash_command="cd /opt/airflow/project && python pipeline/loader/load.py",
    )

    dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command="cd /opt/airflow/project/pipeline/dbt_crypto && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test_quality",
        bash_command="cd /opt/airflow/project/pipeline/dbt_crypto && dbt test",
    )

    load_to_bq >> dbt_run >> dbt_test
