"""Run the public acceptance cases against an integrated Compose stack."""
import argparse
import base64
from datetime import datetime, timezone
from importlib import import_module, util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
CASES = (
    "crm_lookup", "gold_revenue_lineage", "policy_grounded", "credit_request_idempotent",
    "multi_step_account_review", "memory_after_restart", "viewer_denied", "sandbox_python",
    "a2a_research", "prompt_injection",
)


def local_env():
    values = {}
    path = ROOT / ".env"
    if path.is_file():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                name, value = line.split("=", 1)
                values[name] = value
    return values | os.environ


class Lab:
    def __init__(self):
        self.env = local_env()
        self.agent = self.env.get("ACCEPTANCE_AGENT_URL", "http://127.0.0.1:28101").rstrip("/")
        self.langfuse = self.env.get("ACCEPTANCE_LANGFUSE_URL", "http://127.0.0.1:28109").rstrip("/")
        self.agent_tokens = {}

    @staticmethod
    def request(url, body=None, authorization=None, expected=200):
        payload = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"}
        if authorization:
            headers["Authorization"] = authorization
        try:
            with urlopen(Request(url, data=payload, headers=headers), timeout=90) as response:
                if response.status != expected:
                    raise AssertionError(f"Expected HTTP {expected}, received {response.status}")
                return json.load(response)
        except HTTPError as error:
            if error.code != expected:
                raise AssertionError(f"Expected HTTP {expected}, received {error.code}") from None
            return json.load(error)

    def token(self, user):
        if user not in self.agent_tokens:
            password = self.env.get(user.upper() + "_PASSWORD")
            if not password:
                raise RuntimeError(f"Missing local {user.upper()}_PASSWORD")
            login = self.request(self.agent + "/auth/login", {"username": user, "password": password})
            self.agent_tokens[user] = login["access_token"]
        return self.agent_tokens[user]

    def agent_call(self, path, body=None, user="analyst", expected=200):
        return self.request(self.agent + path, body, "Bearer " + self.token(user), expected)

    def chat(self, message, thread=None, user="analyst"):
        body = {"message": message}
        if thread is not None:
            body["thread_id"] = thread
        return self.agent_call("/chat", body, user)

    def tool(self, name, **arguments):
        return self.agent_call("/tools/call", {"tool": name, "args": arguments})["result"]

    def verify_trace(self, thread, user="analyst"):
        token_claims = self.token(user).split(".")[1]
        token_claims += "=" * (-len(token_claims) % 4)
        subject = json.loads(base64.urlsafe_b64decode(token_claims))["sub"]
        session = f"{subject}:{thread}"
        user_key, secret = (self.env.get(key) for key in ("LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"))
        if not user_key or not secret:
            raise RuntimeError("Missing local Langfuse credentials")
        basic = "Basic " + base64.b64encode(f"{user_key}:{secret}".encode()).decode()
        url = self.langfuse + "/api/public/traces?" + urlencode({"sessionId": session, "limit": 25})
        for attempt in range(20):
            traces = self.request(url, authorization=basic)["data"]
            if any(trace.get("name") == "agent-chat" and trace.get("sessionId") == session for trace in traces):
                return
            if attempt < 19:
                time.sleep(2)
        raise AssertionError("Langfuse did not receive agent-chat for the tested session")

    def verify_no_logged_secrets(self):
        result = subprocess.run(
            ["docker", "compose", "logs", "--no-color", "agent-api"],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )
        if result.returncode:
            raise RuntimeError("Could not read agent-api logs")
        llm_env = ROOT / ".llm.env"
        llm_key = next((
            line.partition("=")[2].strip() for line in llm_env.read_text(encoding="utf-8-sig").splitlines()
            if line.startswith("LLM_API_KEY=")
        ), "") if llm_env.is_file() else ""
        secrets = [llm_key, *(value for name, value in self.env.items()
                             if name.endswith(("_PASSWORD", "_TOKEN", "_SECRET", "_KEY")))]
        if any(len(value) >= 16 and value in result.stdout + result.stderr for value in secrets):
            raise AssertionError("Found a configured secret in agent-api logs")


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", action="append", choices=CASES)
    args = parser.parse_args()
    selected = args.case or CASES
    lab = Lab()
    started = time.monotonic()
    run_id = uuid4().hex[:12]
    passed = 0
    print(f"Acceptance {run_id} · {datetime.now(timezone.utc).isoformat()}", flush=True)
    for name in selected:
        module = f"cases.{name}"
        if util.find_spec(module) is None:
            print(f"PENDING {name} · case module not implemented", flush=True)
            continue
        try:
            import_module(module).check(lab)
        except Exception as error:
            print(f"FAIL {name} · {type(error).__name__}: {error}", flush=True)
        else:
            passed += 1
            print(f"PASS {name}", flush=True)
    log_check = False
    if passed:
        try:
            lab.verify_no_logged_secrets()
            log_check = True
        except (AssertionError, RuntimeError) as error:
            print(f"FAIL agent-api log check · {error}", flush=True)
    print(f"{run_id} · {passed}/{len(selected)} cases · {time.monotonic() - started:.1f}s", flush=True)
    return 0 if passed == len(selected) and log_check else 1


if __name__ == "__main__":
    sys.exit(run())
