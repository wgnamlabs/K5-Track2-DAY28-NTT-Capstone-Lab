"""Policy documents -> Bronze -> Silver -> contract -> Qdrant `docs` (pseudocode/02-documents-qdrant.md)."""

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from day28_common import DEFAULT_ARGS, call_step, changed

with DAG(
    dag_id="day28_documents",
    description="Embed policy documents through LiteLLM alias embed into Qdrant",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["day28", "data"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze", python_callable=changed, op_kwargs={"step": "docs_bronze"},
    )
    docs_silver = PythonOperator(
        task_id="docs_silver", python_callable=call_step, op_kwargs={"step": "docs_silver"},
    )
    docs_contract = PythonOperator(
        task_id="docs_contract", python_callable=call_step, op_kwargs={"step": "docs_contract"},
    )
    docs_embed = PythonOperator(
        task_id="docs_embed", python_callable=call_step, op_kwargs={"step": "docs_embed"},
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed
