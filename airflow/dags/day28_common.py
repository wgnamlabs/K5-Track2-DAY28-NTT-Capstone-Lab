"""Shared helpers: every task is one HTTP call to the pipeline service."""

import os
from datetime import timedelta

import requests
from airflow.exceptions import AirflowFailException

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8080")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

DEFAULT_ARGS = {
    "owner": "data",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "execution_timeout": timedelta(minutes=10),
}


def call_step(step, **context):
    response = requests.post(
        f"{PIPELINE_URL}/steps/{step}",
        json={"airflow_run_id": context["run_id"]},
        headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
        timeout=600,
    )
    if response.status_code == 422:
        # Contract violation: a data problem, not a transient one. Fail without retry;
        # downstream tasks become upstream_failed and Gold stays at the published version.
        raise AirflowFailException(f"{step}: data contract violated: {response.text[:4000]}")
    if response.status_code == 409:
        raise AirflowFailException(f"{step}: called out of order: {response.text[:2000]}")
    response.raise_for_status()
    result = response.json()
    print(f"{step}: {result}")
    return result


def changed(step, **context):
    """ShortCircuit callable: stop the run early when the step reports nothing new."""
    return bool(call_step(step, **context).get("changed"))
