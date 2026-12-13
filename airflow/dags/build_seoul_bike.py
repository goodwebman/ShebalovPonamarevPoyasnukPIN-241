"""DAG ЛР № 8: дождаться загрузки raw и выполнить сборку и тесты dbt."""

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

with DAG(
    dag_id="build_seoul_bike",
    description="Ожидает загрузку raw и обновляет staging, карантин, витрину и метрики в dbt.",
    start_date=pendulum.datetime(2026, 10, 24, tz="UTC"),
    end_date=pendulum.datetime(2026, 10, 24, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["dbt", "seoul-bike"],
    params={
        "period_start": "2017-12-01",
        "period_end": "2018-12-01",
    },
) as dag:
    wait_for_raw = ExternalTaskSensor(
        task_id="wait_for_raw",
        external_dag_id="ingest_raw",
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=5,
        timeout=600,
    )

    build = BashOperator(
        task_id="dbt_build",
        cwd="/opt/airflow/project/dbt",
        bash_command=(
            "dbt build --vars '{"
            '"source_ingested_on": "{{ ds }}", '
            '"period_start": "{{ params.period_start }}", '
            '"period_end": "{{ params.period_end }}"'
            "}'"
        ),
    )

    wait_for_raw >> build
