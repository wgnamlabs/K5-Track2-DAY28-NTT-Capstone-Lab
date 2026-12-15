import hmac
import os
import platform
import time
from contextlib import closing
from threading import BoundedSemaphore
from typing import Annotated

import docker
from docker.errors import APIError, DockerException
from docker.types import LogConfig
from fastapi import Depends, FastAPI, Header, HTTPException
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from requests.exceptions import RequestException
from starlette.responses import Response


TOKEN = os.environ["SANDBOX_TOKEN"].encode()
IMAGE = "python:3.12-slim"
TIMEOUT = 10
RUNS = Counter("day28_sandbox_runs_total", "Python sandbox runs", ["outcome"])
SLOTS = BoundedSemaphore(2)
for outcome in ("ok", "error", "timeout"):
    RUNS.labels(outcome)

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


class RunBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str = Field(min_length=1, max_length=8000)


def require_token(authorization: Annotated[str, Header()] = ""):
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(token.encode(), TOKEN):
        raise HTTPException(401, "Invalid sandbox token", headers={"WWW-Authenticate": "Bearer"})


def runtime(daemon):
    return "runsc" if "runsc" in daemon.get("Runtimes", {}) else "runc"


@app.get("/health")
def health():
    try:
        with closing(docker.from_env(timeout=4)) as client:
            client.ping()
            client.images.get(IMAGE)
    except (DockerException, RequestException):
        raise HTTPException(503, "Sandbox runtime or Python image unavailable") from None
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(require_token)])
def probe():
    try:
        with closing(docker.from_env(timeout=4)) as client:
            daemon = client.info()
    except (DockerException, RequestException):
        raise HTTPException(503, "Sandbox runtime unavailable") from None
    return {"kernel": daemon.get("KernelVersion", platform.release()), "runtime": runtime(daemon)}


def run_container(client, code):
    started = time.monotonic()
    container = client.containers.create(
        IMAGE,
        ["python", "-I", "-u", "-c", code],
        user="65534:65534",
        network_mode="none",
        read_only=True,
        cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"],
        pids_limit=32,
        mem_limit="128m",
        memswap_limit="128m",
        nano_cpus=500_000_000,
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m,mode=1777"},
        runtime=runtime(client.info()),
        log_config=LogConfig(type=LogConfig.types.JSON, config={"max-size": "64k", "max-file": "1"}),
        labels={"vin-day28.sandbox-job": "true"},
    )
    try:
        container.start()
        deadline = time.monotonic() + TIMEOUT
        container.reload()
        while container.attrs["State"]["Running"] and time.monotonic() < deadline:
            time.sleep(0.2)
            container.reload()
        timed_out = container.attrs["State"]["Running"]
        if timed_out:
            try:
                container.kill()
            except APIError:
                # The process may have exited after the last status check.
                container.reload()
                if container.attrs["State"]["Running"]:
                    raise
            container.wait(timeout=3)
            container.reload()
        state = container.attrs["State"]
        return {
            "exit_code": state["ExitCode"],
            "timed_out": timed_out,
            "stdout": container.logs(stdout=True, stderr=False).decode("utf-8", "replace")[:4000],
            "stderr": container.logs(stdout=False, stderr=True).decode("utf-8", "replace")[:2000],
            "oom_killed": state["OOMKilled"],
            "runtime": container.attrs["HostConfig"]["Runtime"],
            "seconds": round(time.monotonic() - started, 3),
        }
    finally:
        container.remove(force=True)


@app.post("/run", dependencies=[Depends(require_token)])
def run(body: RunBody):
    if not SLOTS.acquire(blocking=False):
        raise HTTPException(429, "Sandbox busy")
    try:
        with closing(docker.from_env(timeout=5)) as client:
            result = run_container(client, body.code)
    except (DockerException, RequestException):
        RUNS.labels("error").inc()
        raise HTTPException(503, "Sandbox execution failed") from None
    finally:
        SLOTS.release()
    if result["timed_out"]:
        outcome = "timeout"
    else:
        outcome = "error" if result["exit_code"] else "ok"
    RUNS.labels(outcome).inc()
    return result
