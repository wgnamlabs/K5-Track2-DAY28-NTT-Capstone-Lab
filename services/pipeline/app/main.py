"""Pipeline API (docs/API-SPEC.md): steps for Airflow, published Gold for MCP Data."""

import hmac
import logging
import re
import threading
import time
from functools import lru_cache

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from . import contract, documents, lake, lineage, metrics, settings, steps

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("pipeline")
app = FastAPI(title="day28 pipeline")

LAKEHOUSE_LOCK = threading.Lock()
DOCUMENTS_LOCK = threading.Lock()
STEPS = {
    "bronze": (steps.bronze, LAKEHOUSE_LOCK),
    "silver": (steps.silver, LAKEHOUSE_LOCK),
    "contract": (lambda run_id: contract_step(run_id, "contract", ("accounts", "orders", "credit_requests")),
                 LAKEHOUSE_LOCK),
    "gold": (steps.gold, LAKEHOUSE_LOCK),
    "publish": (steps.publish, LAKEHOUSE_LOCK),
    "docs_bronze": (documents.docs_bronze, DOCUMENTS_LOCK),
    "docs_silver": (documents.docs_silver, DOCUMENTS_LOCK),
    "docs_contract": (lambda run_id: contract_step(run_id, "docs_contract", ("documents",)), DOCUMENTS_LOCK),
    "docs_embed": (documents.docs_embed, DOCUMENTS_LOCK),
}


def contract_step(run_id, step, datasets):
    report = contract.run(datasets, run_id, step)
    return {"changed": True, "ok": True, "checks": report["checks"],
            "_lineage": {"inputs": [f"silver/{name}" for name in datasets],
                         "outputs": [(f"contracts/latest-{step}.json", report["checks"])]}}


def require_token(request: Request):
    header = request.headers.get("authorization", "")
    if not hmac.compare_digest(header.encode(), f"Bearer {settings.PIPELINE_TOKEN}".encode()):
        raise HTTPException(status_code=401, detail="invalid or missing bearer token")


class StepRequest(BaseModel):
    airflow_run_id: str = Field(default="manual", min_length=1, max_length=250)


@app.on_event("startup")
def load_gauges():
    try:
        metrics.set_publication(lake.get_json(settings.MANIFEST))
    except Exception:  # the lake may not be reachable yet; gauges fill on the next publish
        log.warning("could not read the manifest at startup", exc_info=True)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{step}", dependencies=[Depends(require_token)])
def run_step(step: str, body: StepRequest | None = None):
    if step not in STEPS:
        raise HTTPException(status_code=404, detail=f"unknown step {step}")
    run_id = (body or StepRequest()).airflow_run_id
    function, lock = STEPS[step]
    started = time.monotonic()
    with lock:
        lineage.emit("START", step, run_id)
        try:
            result = function(run_id)
        except contract.ContractViolation as violation:
            report = violation.report
            for failure in report["failed"]:
                metrics.CONTRACT_FAILURES.labels(failure["check"]).inc()
            metrics.STEPS.labels(step, "failed").inc()
            lineage.emit("FAIL", step, run_id, error=violation, details={"failed": [f["check"] for f in report["failed"]]})
            log.warning("%s %s: contract failed %s", step, run_id, [f["check"] for f in report["failed"]])
            return JSONResponse(status_code=422, content={
                "message": f"Data contract violated: {len(report['failed'])} of {report['checks']} checks failed",
                "failed": report["failed"], "checks": report["checks"]})
        except steps.StepConflict as conflict:
            metrics.STEPS.labels(step, "error").inc()
            lineage.emit("FAIL", step, run_id, error=conflict)
            raise HTTPException(status_code=409, detail=str(conflict))
        except Exception as error:
            metrics.STEPS.labels(step, "error").inc()
            lineage.emit("FAIL", step, run_id, error=error)
            log.exception("%s %s failed", step, run_id)
            raise HTTPException(status_code=500, detail=f"{step} failed: {type(error).__name__}: {error}")
        finally:
            metrics.STEP_SECONDS.labels(step).observe(time.monotonic() - started)
        trace = result.pop("_lineage", {})
        outputs = [lineage.dataset(item[0], item[1], item[2] if len(item) > 2 else None)
                   for item in trace.get("outputs", [])]
        lineage.emit("COMPLETE", step, run_id, inputs=trace.get("inputs", ()), outputs=outputs,
                     details={"changed": result.get("changed"), **trace.get("details", {})})
        metrics.STEPS.labels(step, "ok").inc()
        if step == "bronze":
            metrics.BRONZE_ROWS.inc(result["rows"])
    result["step"] = step
    result["seconds"] = round(time.monotonic() - started, 3)
    log.info("%s %s -> %s", step, run_id, {key: value for key, value in result.items() if key != "tables"})
    return result


def manifest_or_404():
    manifest = lake.get_json(settings.MANIFEST)
    if not manifest:
        raise HTTPException(status_code=404, detail="Gold has not been published yet")
    return manifest


@lru_cache(maxsize=4)
def published_facts(version):
    return {row["account_id"]: row for row in lake.read(settings.GOLD_FACTS, version).to_pylist()}


@lru_cache(maxsize=4)
def published_regions(version):
    return lake.read(settings.GOLD_REGIONS, version).to_pylist()


@app.get("/publication", dependencies=[Depends(require_token)])
def publication():
    manifest = manifest_or_404()
    return {key: manifest.get(key) for key in (
        "gold_version", "published_at", "cdc_delay", "region_summary_version", "latest_source_change_at",
        "rows", "definition")}


@app.get("/facts/{account_id}", dependencies=[Depends(require_token)])
def facts(account_id: str):
    manifest = manifest_or_404()
    row = published_facts(manifest["gold_version"]).get(account_id) if re.fullmatch(r"C-[0-9]+", account_id) else None
    if row is None:
        raise HTTPException(status_code=404, detail=f"account {account_id} not found in gold_version {manifest['gold_version']}")
    return {"gold_version": manifest["gold_version"], "published_at": manifest["published_at"], **row}


@app.get("/gold/region_summary", dependencies=[Depends(require_token)])
def region_summary():
    manifest = manifest_or_404()
    return {"gold_version": manifest["gold_version"], "region_summary_version": manifest["region_summary_version"],
            "published_at": manifest["published_at"], "rows": published_regions(manifest["region_summary_version"])}


@app.get("/tables", dependencies=[Depends(require_token)])
def tables():
    return {"tables": {path: lake.table_info(path) for path in settings.DELTA_TABLES},
            "publication": lake.get_json(settings.MANIFEST), "documents": lake.get_json(settings.DOCS_MANIFEST)}


@app.get("/lineage/events", dependencies=[Depends(require_token)])
def lineage_events(limit: int = Query(default=20, ge=1, le=200)):
    return {"events": lineage.recent(limit)}


@app.get("/contracts/latest", dependencies=[Depends(require_token)])
def contract_reports():
    return {step: lake.get_json(f"contracts/latest-{step}.json") for step in ("contract", "docs_contract")}
