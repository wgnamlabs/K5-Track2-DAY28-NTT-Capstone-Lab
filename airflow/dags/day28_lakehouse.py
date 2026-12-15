"""CDC -> Bronze -> Silver -> contract -> Gold -> publish, every minute."""

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from day28_common import DEFAULT_ARGS, call_step, changed

with DAG(
    dag_id="day28_lakehouse",
    description="Debezium topics to published Gold (pseudocode/01-pipeline.md)",
    schedule="* * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["day28", "data"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze", python_callable=changed, op_kwargs={"step": "bronze"},
    )
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver", python_callable=call_step, op_kwargs={"step": "silver"},
    )
    contract_check = PythonOperator(
        task_id="contract_check", python_callable=call_step, op_kwargs={"step": "contract"},
    )
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold", python_callable=call_step, op_kwargs={"step": "gold"},
    )
    publish = PythonOperator(
        task_id="publish", python_callable=call_step, op_kwargs={"step": "publish"},
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
