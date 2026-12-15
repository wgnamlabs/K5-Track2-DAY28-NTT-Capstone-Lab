"""Run the YAML data contract against Silver with DuckDB."""

import json
import time
from datetime import datetime, timezone

import duckdb
import pyarrow as pa
import yaml

from . import lake, settings

QUARANTINE_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("check", pa.string()), ("dataset", pa.string()),
    ("row_json", pa.string()), ("detected_ms", pa.int64()),
])
MAX_QUARANTINE_ROWS_PER_CHECK = 1000


class ContractViolation(Exception):
    def __init__(self, report):
        super().__init__(f"{len(report['failed'])} contract checks failed")
        self.report = report


def load_contract():
    with open(settings.CONTRACT_FILE, encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def silver_connection(names):
    connection = duckdb.connect()
    for name in names:
        table = lake.read(f"silver/{name}")
        if table is None:
            raise RuntimeError(f"silver/{name} does not exist yet; run the silver step first.")
        connection.register(name, table)
    return connection


def run(datasets, airflow_run_id, step):
    """Run every check of the given datasets; raise ContractViolation on any violation."""
    contract = load_contract()
    selected = [entry for entry in contract["schema"] if entry["name"] in datasets]
    # FK checks on orders/requests need accounts even when only those datasets run.
    views = set(datasets) | ({"accounts"} if set(datasets) & {"orders", "credit_requests"} else set())
    connection = silver_connection(sorted(views))
    results, failed, quarantine = [], [], []
    now_ms = time.time_ns() // 1_000_000
    for entry in selected:
        for check in entry["quality"]:
            rows = connection.execute(check["query"]).fetch_arrow_table()
            violations = rows.num_rows
            results.append({"dataset": entry["name"], "check": check["name"], "violations": violations})
            if violations:
                failed.append({"dataset": entry["name"], "check": check["name"], "violations": violations,
                               "sample": rows.slice(0, 5).to_pylist()})
                for row in rows.slice(0, MAX_QUARANTINE_ROWS_PER_CHECK).to_pylist():
                    quarantine.append({"run_id": airflow_run_id, "check": check["name"], "dataset": entry["name"],
                                       "row_json": json.dumps(row, default=str, ensure_ascii=False),
                                       "detected_ms": now_ms})
    report = {
        "contract": contract["id"], "contract_version": contract["version"], "step": step,
        "airflow_run_id": airflow_run_id,
        "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "checks": len(results), "passed": len(results) - len(failed), "failed": failed, "results": results,
        "silver_versions": {name: lake.version(f"silver/{name}") for name in sorted(views)},
    }
    day = report["checked_at"][:10].replace("-", "")
    lake.put_json(f"contracts/{day}/{now_ms}-{step}.json", report)
    lake.put_json(f"contracts/latest-{step}.json", report)
    if failed:
        lake.write(settings.QUARANTINE_CONTRACT, pa.Table.from_pylist(quarantine, schema=QUARANTINE_SCHEMA), "append")
        raise ContractViolation(report)
    return report
