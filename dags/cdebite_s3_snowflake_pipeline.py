from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "cdebite",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="cdebite_s3_snowflake_pipeline",
    description="Ingest authorized S3 datasets, load Snowflake, run dbt models and tests",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 18, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["cdebite", "s3", "snowflake", "dbt"],
) as dag:

    ingest_app_events = BashOperator(
        task_id="ingest_app_events",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_s3_ingestion.py --dataset app_events"
        ),
        env={"ALLOW_SOURCE_DATA_TRANSFER": "true"},
        append_env=True,
    )

    ingest_driver_gps = BashOperator(
        task_id="ingest_driver_gps_pings",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_s3_ingestion.py --dataset driver_gps_pings"
        ),
        env={"ALLOW_SOURCE_DATA_TRANSFER": "true"},
        append_env=True,
    )

    load_app_events = BashOperator(
        task_id="load_app_events_to_snowflake",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_snowflake_loading.py "
            "--source s3 --dataset app_events"
        ),
    )

    load_driver_gps = BashOperator(
        task_id="load_driver_gps_to_snowflake",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_snowflake_loading.py "
            "--source s3 --dataset driver_gps_pings"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "/home/airflow/dbt-venv/bin/dbt run --project-dir dbt "
            "--profiles-dir /home/airflow/.dbt --log-path /tmp/dbt-logs --target-path /tmp/dbt-target"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "/home/airflow/dbt-venv/bin/dbt test --project-dir dbt "
            "--profiles-dir /home/airflow/.dbt --log-path /tmp/dbt-logs --target-path /tmp/dbt-target"
        ),
    )

    ingest_app_events >> load_app_events
    ingest_driver_gps >> load_driver_gps

    [load_app_events, load_driver_gps] >> dbt_run >> dbt_test
