import argparse
import base64
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
CORE = ("postgres", "kafka", "minio", "qdrant")
BUCKETS = ("lake", "artifacts", "langfuse")
MODEL = "paraphrase-multilingual-MiniLM-L12-v2"
REVISION = "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
WEIGHTS_SHA256 = "eaa086f0ffee582aeb45b36e34cdd1fe2d6de2bef61f8a559a1bbc9bd955917b"
ONNX_SOURCE = "onnx/model_quint8_avx2.onnx"
ONNX_NAME = "model-quint8-avx2.onnx"
ONNX_SHA256 = "98a01d88b7de996cdea58c32ca71208c09968d143798814b2ea09d3439dc334f"
KEYS_FILE = ROOT / ".work" / "litellm-keys.env"
PROFILES = ("--profile", "models", "--profile", "observability", "--profile", "trace")
MODEL_FILES = (
    "1_Pooling/config.json",
    "config.json",
    "config_sentence_transformers.json",
    "modules.json",
    "sentence_bert_config.json",
    "sentencepiece.bpe.model",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "model.safetensors",
)


def read_env(path):
    if not path.is_file():
        return {}
    values = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            name, separator, value = line.partition("=")
            if separator:
                values[name.strip()] = value.strip()
    return values


def init_env():
    path = ROOT / ".env"
    existing = read_env(path)
    lines = []
    for name in read_env(ROOT / ".env.example"):
        if name in existing:
            continue
        if name == "LITELLM_MASTER_KEY":
            value = "sk-" + secrets.token_hex(24)
        elif name == "LANGFUSE_PUBLIC_KEY":
            value = "pk-lf-" + secrets.token_hex(24)
        elif name == "LANGFUSE_SECRET_KEY":
            value = "sk-lf-" + secrets.token_hex(24)
        elif name == "LANGFUSE_ENCRYPTION_KEY":
            value = secrets.token_hex(32)
        elif name not in {"LLM_API_KEY", "LLM_MODEL"}:
            value = secrets.token_hex(24)
        else:
            continue
        lines.append(f"{name}={value}")
    if not lines:
        return
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as env_file:
        env_file.write("\n" + "\n".join(lines) + "\n")
    print("Initialized missing local credentials in .env.", flush=True)


def compose(*args, capture=False):
    files = ["-f", "compose.yaml", "-f", "compose.local.yaml"] if local_mode() else []
    return subprocess.run(
        ["docker", "compose", *files, *args],
        cwd=ROOT,
        env=read_env(KEYS_FILE) | os.environ,
        check=True,
        stdout=subprocess.PIPE if capture else None,
        text=capture,
    )


def local_mode():
    return os.getenv("DAY28_LOCAL") == "1"


def verify_qdrant():
    key = os.environ.get("QDRANT_API_KEY", read_env(ROOT / ".env").get("QDRANT_API_KEY", ""))
    if not key:
        raise RuntimeError("QDRANT_API_KEY is required. Run init-env first.")
    url = "http://127.0.0.1:28107/collections"
    for attempt in range(30):
        try:
            with urlopen(Request(url, headers={"api-key": key}), timeout=2) as response:
                if json.load(response).get("status") != "ok":
                    raise RuntimeError("Unexpected Qdrant collections response.")
            break
        except (ConnectionError, URLError) as error:
            if isinstance(error, HTTPError) and error.code in {401, 403}:
                raise RuntimeError("Qdrant rejected the configured API key.") from error
            if attempt == 29:
                raise RuntimeError("Qdrant did not become ready on 127.0.0.1:28107.") from error
            time.sleep(1)
    try:
        with urlopen(url, timeout=3):
            raise RuntimeError("Qdrant collections are accessible without an API key.")
    except HTTPError as error:
        if error.code not in {401, 403}:
            raise
    print("Qdrant: authenticated request OK and anonymous request denied.", flush=True)


def minio_buckets(operation):
    command = 'export MC_HOST_day28="http://${MINIO_ROOT_USER}:${MINIO_ROOT_PASSWORD}@127.0.0.1:9000"\n'
    if operation == "create":
        command += 'for bucket in "$@"; do mc mb --ignore-existing "day28/$bucket"; done'
    else:
        command += 'for bucket in "$@"; do mc stat "day28/$bucket" >/dev/null; done'
    compose("exec", "-T", "minio", "sh", "-ec", command, "day28", *BUCKETS)


def verify_core():
    result = compose(
        "exec", "-T", "postgres", "psql", "-XAt", "-U", "postgres", "-d", "capstone",
        "-v", "ON_ERROR_STOP=1", "-c",
        """
        SELECT current_setting('wal_level') = 'logical'
           AND EXISTS (SELECT FROM pg_extension WHERE extname = 'vector')
           AND (SELECT count(*) FROM pg_database
                WHERE datname IN ('capstone', 'agent', 'airflow', 'langfuse', 'litellm')) = 5
           AND (SELECT count(*) FROM pg_namespace
                WHERE nspname IN ('crm', 'erp', 'serving')) = 3
           AND EXISTS (SELECT FROM pg_roles WHERE rolname = 'cdc' AND rolreplication);
        """,
        capture=True,
    )
    if result.stdout.strip() != "t":
        raise RuntimeError("Postgres is missing logical WAL, pgvector, databases, schemas, or the CDC role.")
    print("Postgres: logical WAL, pgvector, five databases, source schemas and CDC role OK.", flush=True)
    compose(
        "exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx96m", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "localhost:9092", "--list", capture=True,
    )
    print("Kafka: KRaft broker accepts topic queries.", flush=True)
    minio_buckets("verify")
    print(f"MinIO: {', '.join(BUCKETS)} buckets present.", flush=True)
    verify_qdrant()


def core_up():
    init_env()
    compose("up", "-d", "--wait", "--wait-timeout", "180", *CORE)
    minio_buckets("create")
    verify_core()


def models():
    model_dir = ROOT / "models" / MODEL
    sources = {"tokenizer.json": "tokenizer.json", ONNX_NAME: ONNX_SOURCE} if local_mode() else {
        name: name for name in MODEL_FILES
    }
    checksums = {ONNX_NAME: ONNX_SHA256, "model.safetensors": WEIGHTS_SHA256}
    for name, source in sources.items():
        target = model_dir / name
        expected = checksums.get(name)
        if target.is_file() and target.stat().st_size > 0:
            if expected:
                verify_weights(target, expected)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        url = f"https://huggingface.co/sentence-transformers/{MODEL}/resolve/{REVISION}/{source}?download=true"
        print(f"Downloading {name}...", flush=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temporary:
            temporary_path = Path(temporary.name)
        try:
            with urlopen(url, timeout=120) as response, temporary_path.open("wb") as output:
                shutil.copyfileobj(response, output)
            if expected:
                verify_weights(temporary_path, expected)
            temporary_path.replace(target)
        finally:
            temporary_path.unlink(missing_ok=True)
    print(f"Model available in models/{MODEL}.", flush=True)


def verify_weights(path, expected):
    with path.open("rb") as weights:
        digest = hashlib.file_digest(weights, "sha256").hexdigest()
    if digest != expected:
        raise RuntimeError(f"Embedding model checksum mismatch at {path.name}.")


def check_model_config():
    if local_mode():
        with urlopen("http://127.0.0.1:11434/api/tags", timeout=5) as response:
            names = {item["name"] for item in json.load(response)["models"]}
        model = os.getenv("DAY28_LOCAL_MODEL", "ollama_chat/qwen3.5:4b").partition("/")[2]
        if model not in names:
            raise RuntimeError(f"Local Ollama model {model} is not installed. Run ollama pull {model} first.")
        return
    llm = read_env(ROOT / ".llm.env")
    if not llm.get("LLM_API_KEY") or "/" not in llm.get("LLM_MODEL", ""):
        raise RuntimeError("Set LLM_API_KEY and LLM_MODEL=provider/model in .llm.env first.")
    if os.name != "nt":
        (ROOT / ".llm.env").chmod(0o600)


def model_up():
    check_model_config()
    init_env()
    models()
    compose("--profile", "models", "up", "-d", "--build", "--wait", "--wait-timeout", "420", "litellm")


def bootstrap_pipeline():
    token = os.environ.get("PIPELINE_TOKEN", read_env(ROOT / ".env").get("PIPELINE_TOKEN", ""))
    base = "http://127.0.0.1:28116"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = json.dumps({"airflow_run_id": f"bootstrap-{uuid4().hex}"}).encode()
    for chain in (
        ("bronze", "silver", "contract", "gold", "publish"),
        ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"),
    ):
        for index, step in enumerate(chain):
            with urlopen(Request(f"{base}/steps/{step}", data=payload, headers=headers), timeout=240) as response:
                result = json.load(response)
            if index == 0 and not result["changed"]:
                break
    print("Pipeline: Gold publication and policy index ready.", flush=True)


def up():
    check_model_config()
    core_up()
    subprocess.run([sys.executable, "scripts/data.py", "bootstrap"], cwd=ROOT, check=True)
    subprocess.run([sys.executable, "scripts/data.py", "cdc"], cwd=ROOT, check=True)
    trace_up()
    model_up()
    model_keys()
    compose("up", "-d", "--build", "--wait", "--wait-timeout", "180", "pipeline")
    bootstrap_pipeline()
    sandbox_up()
    compose("build", "agent-api")
    compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "300", "agent-api", "research-agent", "airflow")
    observe_up()
    verify_observe(wait_seconds=45)


def sandbox_up():
    init_env()
    image = "python:3.12-slim"
    local = subprocess.run(
        ["docker", "image", "inspect", image], cwd=ROOT,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    if local.returncode:
        subprocess.run(["docker", "pull", image], cwd=ROOT, check=True)
    compose("up", "-d", "--build", "--wait", "sandbox-runner")


def verify_sandbox():
    with (ROOT / "tests" / "sandbox_smoke.py").open("rb") as smoke:
        subprocess.run(
            ["docker", "compose", "exec", "-T", "sandbox-runner", "python", "-"],
            cwd=ROOT,
            stdin=smoke,
            check=True,
        )


def observe_up():
    init_env()
    values = read_env(ROOT / ".env")
    monitoring_key = (read_env(KEYS_FILE) | os.environ).get("MONITORING_LITELLM_KEY")
    if not monitoring_key:
        raise RuntimeError("Start LiteLLM and run model-keys before observe-up.")
    directory = ROOT / ".work" / "monitoring"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, value in {
        "qdrant.key": os.environ.get("QDRANT_API_KEY", values["QDRANT_API_KEY"]),
        "litellm.key": monitoring_key,
    }.items():
        key_file = directory / name
        key_file.write_text(value, encoding="utf-8")
        key_file.chmod(0o644)  # The default Prometheus container UID reads the mounted file.
    compose("--profile", "observability", "up", "-d", "--wait", "prometheus", "grafana")


def trace_up():
    init_env()
    compose("up", "-d", "--wait", "minio")
    minio_buckets("create")
    compose("--profile", "trace", "up", "-d", "--wait", "--wait-timeout", "240", "langfuse-web", "langfuse-worker")


def verify_observe(wait_seconds=0):
    deadline = time.monotonic() + wait_seconds
    while True:
        with urlopen("http://127.0.0.1:28106/api/v1/targets?state=active", timeout=10) as response:
            targets = json.load(response)["data"]["activeTargets"]
        healthy = sum(target["health"] == "up" for target in targets)
        if healthy == len(targets) == 10 or time.monotonic() >= deadline:
            break
        time.sleep(2)
    down = ", ".join(target["labels"]["job"] for target in targets if target["health"] != "up")
    print(f"Prometheus: {healthy}/{len(targets)} targets up.", flush=True)
    if down:
        print(f"Pending targets: {down}.", flush=True)

    password = os.environ.get("GRAFANA_ADMIN_PASSWORD", read_env(ROOT / ".env").get("GRAFANA_ADMIN_PASSWORD"))
    if not password:
        raise RuntimeError("GRAFANA_ADMIN_PASSWORD is required. Run init-env first.")
    basic = base64.b64encode(f"admin:{password}".encode()).decode()
    request = Request("http://127.0.0.1:28105/api/dashboards/uid/vin-day28",
                      headers={"Authorization": "Basic " + basic})
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            with urlopen(request, timeout=10) as response:
                panels = json.load(response)["dashboard"]["panels"]
            break
        except HTTPError as error:
            if error.code != 404:
                raise
            # Grafana can report healthy before file provisioning writes the dashboard.
            if time.monotonic() >= deadline:
                raise RuntimeError("Grafana has not provisioned the vin-day28 dashboard yet.") from error
        time.sleep(2)
    if len(panels) < 12:
        raise RuntimeError(f"Grafana dashboard is missing panels ({len(panels)} found).")
    print(f"Grafana: provisioned dashboard has {len(panels)} panels.", flush=True)
    if healthy != 10 or len(targets) != 10:
        raise RuntimeError("Full monitoring verification requires all ten targets.")
    with urlopen("http://localhost:28109/api/public/health", timeout=10):
        pass
    print("Langfuse: web health check passed.", flush=True)


def platform_status(action):
    compose(*PROFILES, *action)


def verify_models():
    key = os.environ.get("LITELLM_MASTER_KEY", read_env(ROOT / ".env").get("LITELLM_MASTER_KEY", ""))
    if not key:
        raise RuntimeError("LITELLM_MASTER_KEY is required. Run init-env first.")
    base_url = "http://127.0.0.1:28108"
    with urlopen(base_url + "/health/liveliness", timeout=10):
        pass
    try:
        with urlopen(Request(base_url + "/v1/models", headers={"Authorization": "Bearer invalid"}), timeout=10):
            raise RuntimeError("LiteLLM accepted an invalid key.")
    except HTTPError as error:
        if error.code != 401:
            raise
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    request = Request(
        base_url + "/v1/embeddings",
        data=json.dumps({"model": "embed", "input": ["Hạn mức tín dụng"]}).encode(),
        headers=headers,
    )
    with urlopen(request, timeout=90) as response:
        vector = json.load(response)["data"][0]["embedding"]
    if len(vector) != 384:
        raise RuntimeError(f"Expected 384 embedding dimensions, got {len(vector)}.")
    print("LiteLLM: wrong key denied, embed returned 384 dimensions.", flush=True)
    request = Request(
        base_url + "/v1/chat/completions",
        data=json.dumps({"model": "llm", "messages": [{"role": "user", "content": "Chào bạn."}]}).encode(),
        headers=headers,
    )
    with urlopen(request, timeout=90) as response:
        content = json.load(response)["choices"][0]["message"].get("content")
    if not content or not content.strip():
        raise RuntimeError("The llm alias returned empty chat content.")
    with urlopen(Request(base_url + "/metrics/", headers=headers), timeout=10) as response:
        if b"litellm_" not in response.read():
            raise RuntimeError("LiteLLM Prometheus metrics are missing.")
    print("LiteLLM: llm returned chat content and Prometheus metrics are available.", flush=True)


def model_keys():
    base = "http://127.0.0.1:28108"
    master = os.environ.get("LITELLM_MASTER_KEY", read_env(ROOT / ".env").get("LITELLM_MASTER_KEY"))
    if not master:
        raise RuntimeError("LITELLM_MASTER_KEY is required. Run init-env first.")
    target = KEYS_FILE
    target.parent.mkdir(exist_ok=True)
    keys = read_env(target)
    services = {
        "AGENT_LITELLM_KEY": ({"key_alias": "agent-api", "models": ["llm", "embed"], "max_budget": 1.0}, "/key/info"),
        "RESEARCH_LITELLM_KEY": ({"key_alias": "research-agent", "models": ["llm"], "max_budget": 0.5}, "/key/info"),
        "PIPELINE_LITELLM_KEY": ({"key_alias": "pipeline", "models": ["embed"], "max_budget": 0.1}, "/key/info"),
        "KNOWLEDGE_LITELLM_KEY": ({"key_alias": "mcp-knowledge", "models": ["embed"], "max_budget": 0.1}, "/key/info"),
        "MONITORING_LITELLM_KEY": ({
            "key_alias": "prometheus", "models": [], "max_budget": 0,
            "allowed_routes": ["/metrics", "/metrics/", "/key/info"],
        }, "/metrics/"),
    }
    for variable, (payload, endpoint) in services.items():
        if variable in keys:
            try:
                check = Request(base + endpoint, headers={"Authorization": "Bearer " + keys[variable]})
                with urlopen(check, timeout=10):
                    continue
            except HTTPError as error:
                if error.code not in (401, 403, 404):
                    raise
        headers = {"Authorization": "Bearer " + master, "Content-Type": "application/json"}
        request = Request(base + "/key/generate", data=json.dumps(payload).encode(), headers=headers)
        with urlopen(request, timeout=15) as response:
            keys[variable] = json.load(response)["key"]
        with tempfile.NamedTemporaryFile(mode="w", dir=target.parent, delete=False, encoding="utf-8") as handle:
            temporary = Path(handle.name)
            handle.write("".join(f"{name}={value}\n" for name, value in keys.items()))
        try:
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    print("Virtual keys available in .work/litellm-keys.env.", flush=True)


def test():
    runner = ROOT / "tests" / "run_acceptance.py"
    if not runner.is_file():
        raise RuntimeError("The acceptance runner is pending. See tests/ACCEPTANCE.md and TEAM.md.")
    subprocess.run([sys.executable, str(runner)], cwd=ROOT, check=True)


def main():
    actions = {
        "init-env": init_env,
        "up": up,
        "core-up": core_up,
        "verify": verify_core,
        "models": models,
        "model-up": model_up,
        "verify-models": verify_models,
        "model-keys": model_keys,
        "sandbox-up": sandbox_up,
        "verify-sandbox": verify_sandbox,
        "observe-up": observe_up,
        "trace-up": trace_up,
        "verify-observe": verify_observe,
        "test": test,
        "stop": lambda: platform_status(["stop"]),
        "status": lambda: platform_status(["ps", "-a"]),
    }
    parser = argparse.ArgumentParser(description="Day 28 lab operations")
    parser.add_argument("action", choices=actions)
    parser.add_argument("--local", action="store_true", help="use host Ollama and the CPU ONNX embedding profile")
    args = parser.parse_args()
    if args.local:
        os.environ["DAY28_LOCAL"] = "1"
    try:
        actions[args.action]()
    except subprocess.CalledProcessError as error:
        print(f"Command failed with exit code {error.returncode}.", file=sys.stderr)
        return error.returncode
    except HTTPError as error:
        print(f"HTTP request failed with status {error.code}.", file=sys.stderr)
        return 1
    except (OSError, RuntimeError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
