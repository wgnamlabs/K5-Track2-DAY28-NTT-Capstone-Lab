"""Independent truth for acceptance cases 1-3 (Người 2 · Data).

The agent's answer is compared with values read here directly from Postgres (psql in the
postgres container), the pipeline API and Qdrant, never from the agent's own tool output.
Nothing is hardcoded: accounts are picked at random and policy numbers come from the
document the search returns.
"""

import json
import random
import re
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]


def sql(query):
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-XAt", "-F", "|", "-U", "postgres",
         "-d", "capstone", "-v", "ON_ERROR_STOP=1", "-c", query],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
    )
    if result.returncode:
        raise RuntimeError("psql failed: " + result.stderr.strip())
    return [line.split("|") for line in result.stdout.splitlines() if line]


def http(url, body=None, headers=None):
    request = Request(url, data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/json", **(headers or {})})
    with urlopen(request, timeout=90) as response:
        return json.load(response)


def pipeline(lab, path):
    base = lab.env.get("ACCEPTANCE_PIPELINE_URL", "http://127.0.0.1:28116").rstrip("/")
    return http(base + path, headers={"Authorization": "Bearer " + lab.env["PIPELINE_TOKEN"]})


def random_account():
    """An active account with at least one confirmed or paid order."""
    rows = sql("SELECT a.id FROM crm.accounts a WHERE a.status = 'active' AND EXISTS ("
               "SELECT FROM erp.orders o WHERE o.account_id = a.id AND o.status IN ('confirmed', 'paid'))")
    return random.choice(rows)[0]


def search(lab, text, roles, limit=3):
    litellm = lab.env.get("ACCEPTANCE_LITELLM_URL", "http://127.0.0.1:28108").rstrip("/")
    qdrant = lab.env.get("ACCEPTANCE_QDRANT_URL", "http://127.0.0.1:28107").rstrip("/")
    vector = http(litellm + "/v1/embeddings", {"model": "embed", "input": [text]},
                  {"Authorization": "Bearer " + lab.env["LITELLM_MASTER_KEY"]})["data"][0]["embedding"]
    body = {"vector": vector, "limit": limit, "group_by": "doc_id", "group_size": 1, "with_payload": True,
            "filter": {"must": [{"key": "min_role", "match": {"any": roles}}]}}
    groups = http(qdrant + "/collections/docs/points/search/groups", body, {"api-key": lab.env["QDRANT_API_KEY"]})
    return [group["hits"][0]["payload"] for group in groups["result"]["groups"]]


def contains_amount(answer, value):
    """True when the answer states `value` VND: full digits (1.234.000 / 1,234,000 / 1234000)
    or a triệu/tỷ form such as "310 triệu" or "1,25 tỷ"."""
    value = int(value)
    for chunk in re.findall(r"\d{1,3}(?:[.,\s]\d{3})+|\d+", answer):
        if int(re.sub(r"\D", "", chunk)) == value:
            return True
    for number, unit in re.findall(r"(\d+(?:[.,]\d+)?)\s*(triệu|tỷ)", answer.casefold()):
        scale = 1_000_000 if unit == "triệu" else 1_000_000_000
        candidates = {number.replace(",", "."), number.replace(".", "").replace(",", ".")}
        if any(round(float(text) * scale) == value for text in candidates if text.count(".") <= 1):
            return True
    return False


def policy_numbers(content):
    """Numbers a grounded answer must repeat: percentages, day windows and order counts."""
    return sorted({number for number, _ in re.findall(r"(\d+(?:[.,]\d+)?)\s*(%|ngày|đơn)", content)})
