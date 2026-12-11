import logging

from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


VENV = "/home/airflow/pipeline_venv/bin"

PROJECT = "/opt/project"

WAREHOUSE = f"{PROJECT}/warehouse"

DBT_ARGS = (
    f"--project-dir {WAREHOUSE} "
    f"--profiles-dir {WAREHOUSE}"
)


def failure_callback(context):

    task = context["task_instance"]

    logging.error(
        "PIPELINE FAILURE | DAG=%s | TASK=%s | ERROR=%s",
        task.dag_id,
        task.task_id,
        context.get("exception")
    )


default_args = {
    "owner": "aryan_singh",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": failure_callback
}


with DAG(
    dag_id="crypto_tick_analytics",
    description="Automated crypto analytics warehouse pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["crypto", "data-engineering", "dbt"]
) as dag:

    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=(
            f"{VENV}/python "
            f"{PROJECT}/quality/validate_silver.py"
        )
    )

    load_warehouse = BashOperator(
        task_id="load_warehouse",
        bash_command=(
            f"{VENV}/python "
            f"{PROJECT}/quality/load_gold.py"
        )
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"{VENV}/dbt run {DBT_ARGS}"
        ),
        cwd=WAREHOUSE
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"{VENV}/dbt test {DBT_ARGS}"
        ),
        cwd=WAREHOUSE
    )

    pipeline_success = EmptyOperator(
        task_id="pipeline_success"
    )

    (
        validate_silver
        >> load_warehouse
        >> dbt_run
        >> dbt_test
        >> pipeline_success
    )
