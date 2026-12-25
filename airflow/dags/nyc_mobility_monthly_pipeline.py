from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator


PROJECT_ROOT = "/opt/nyc-mobility"
PYTHON_BIN = f"{PROJECT_ROOT}/.venv/bin/python"

MONTHLY_ARGS = (
    '--year "$PIPELINE_YEAR" '
    '--month "$PIPELINE_MONTH"'
)

PIPELINE_ENV = {
    "PIPELINE_YEAR": "{{ params.year }}",
    "PIPELINE_MONTH": "{{ params.month }}",
}

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="nyc_mobility_monthly_pipeline",
    description=(
        "Monthly NYC mobility data pipeline "
        "from Bronze to Silver to Gold"
    ),
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(
        2024, 1, 1, tz="UTC"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=3),
    params={
        "year": Param(
            default=2024,
            type="integer",
            minimum=2009,
            maximum=2100,
            description="Source data year",
        ),
        "month": Param(
            default=1,
            type="integer",
            minimum=1,
            maximum=12,
            description="Source data month",
        ),
    },
    tags=[
        "nyc-mobility",
        "data-engineering",
        "monthly",
        "medallion",
    ],
) as dag:

    def pipeline_task(
        task_id: str,
        module: str,
        monthly: bool = True,
    ) -> BashOperator:

        command = f"{PYTHON_BIN} -m {module}"

        if monthly:
            command = f"{command} {MONTHLY_ARGS}"

        return BashOperator(
            task_id=task_id,
            bash_command=command,
            cwd=PROJECT_ROOT,
            env=PIPELINE_ENV,
            append_env=True,
            execution_timeout=timedelta(minutes=45),
            do_xcom_push=False,
        )

    initialize_storage = pipeline_task(
        task_id="initialize_storage",
        module="src.utils.init_storage",
        monthly=False,
    )

    ingest_bronze = pipeline_task(
        task_id="ingest_bronze",
        module="src.ingestion.ingest",
    )

    transform_silver = pipeline_task(
        task_id="transform_silver",
        module="src.transformation.bronze_to_silver",
    )

    build_dimensions = pipeline_task(
        task_id="build_dimensions",
        module="src.gold.build_dimensions",
        monthly=False,
    )

    build_fact_trips = pipeline_task(
        task_id="build_fact_trips",
        module="src.gold.build_fact_trips",
    )

    build_aggregates = pipeline_task(
        task_id="build_aggregates",
        module="src.gold.build_aggregates",
    )

    (
        initialize_storage
        >> ingest_bronze
        >> transform_silver
        >> build_dimensions
        >> build_fact_trips
        >> build_aggregates
    )