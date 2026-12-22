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
    description="Ingest PostgreSQL, Google Sheets and S3 data, load Snowflake, run dbt models and tests",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 18, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["cdebite", "postgres", "google-sheets", "s3", "snowflake", "dbt"],
) as dag:

    # Source ingestion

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

    ingest_postgres = BashOperator(
        task_id="ingest_postgres",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_postgres_ingestion.py --all"
        ),
        env={"ALLOW_SOURCE_DATA_TRANSFER": "true"},
        append_env=True,
    )

    ingest_google_sheets = BashOperator(
        task_id="ingest_google_sheets",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_google_sheets_ingestion.py --all"
        ),
        env={"ALLOW_SOURCE_DATA_TRANSFER": "true"},
        append_env=True,
    )

    # Snowflake loading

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

    load_postgres = BashOperator(
        task_id="load_postgres_to_snowflake",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_snowflake_loading.py "
            "--source postgres --all"
        ),
    )

    load_google_sheets = BashOperator(
        task_id="load_google_sheets_to_snowflake",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python scripts/run_snowflake_loading.py "
            "--source google_sheets --all"
        ),
    )

    # dbt transformations and tests

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "/home/airflow/dbt-venv/bin/dbt run --project-dir dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--log-path /tmp/dbt-logs "
            "--target-path /tmp/dbt-target"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "/home/airflow/dbt-venv/bin/dbt test --project-dir dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--log-path /tmp/dbt-logs "
            "--target-path /tmp/dbt-target"
        ),
    )

    # Dependencies

    ingest_app_events >> load_app_events
    ingest_driver_gps >> load_driver_gps
    ingest_postgres >> load_postgres
    ingest_google_sheets >> load_google_sheets

    [
        load_app_events,
        load_driver_gps,
        load_postgres,
        load_google_sheets,
    ] >> dbt_run >> dbt_test
