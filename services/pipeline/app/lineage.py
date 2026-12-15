"""OpenLineage RunEvents written to s3://lake/lineage/YYYYMMDD/<ms>-<step>-<event>.json."""

import time
import uuid
from datetime import datetime, timezone

from . import lake

PRODUCER = "https://github.com/wgnamlabs/K5-Track2-DAY28-NTT-Capstone-Lab/services/pipeline"
SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent"
NAMESPACE = "day28"


def run_id(airflow_run_id, step):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"day28/{airflow_run_id}/{step}"))


def dataset(name, rows=None, extra=None):
    facets = {}
    if rows is not None:
        facets["outputStatistics"] = {
            "_producer": PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
            "rowCount": int(rows),
        }
    if extra:
        facets["day28"] = {"_producer": PRODUCER, "_schemaURL": SCHEMA_URL, **extra}
    return {"namespace": "s3://lake", "name": name, "facets": facets}


def emit(event_type, step, airflow_run_id, inputs=(), outputs=(), details=None, error=None):
    now_ms = time.time_ns() // 1_000_000
    run_facets = {"day28": {"_producer": PRODUCER, "_schemaURL": SCHEMA_URL,
                            "airflow_run_id": airflow_run_id, **(details or {})}}
    if error:
        run_facets["errorMessage"] = {
            "_producer": PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ErrorMessageRunFacet.json",
            "message": str(error)[:2000], "programmingLanguage": "python",
        }
    event = {
        "eventType": event_type,
        "eventTime": datetime.fromtimestamp(now_ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z"),
        "run": {"runId": run_id(airflow_run_id, step), "facets": run_facets},
        "job": {"namespace": NAMESPACE, "name": f"pipeline.{step}"},
        "inputs": [dataset(name) for name in inputs],
        "outputs": list(outputs),
        "producer": PRODUCER,
        "schemaURL": SCHEMA_URL,
    }
    day = datetime.fromtimestamp(now_ms / 1000, timezone.utc).strftime("%Y%m%d")
    lake.put_json(f"lineage/{day}/{now_ms}-{step}-{event_type}.json", event)
    return event


def recent(limit):
    paths = lake.list_json("lineage/")
    return [event for event in (lake.get_json(path) for path in reversed(paths[-limit:])) if event]
