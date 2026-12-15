"""Smoke test executed inside sandbox-runner with its local token."""
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen


BASE = "http://127.0.0.1:8080"
TOKEN = os.environ["SANDBOX_TOKEN"]


def call(path, body=None, token=TOKEN):
    payload = json.dumps(body).encode() if body is not None else None
    request = Request(
        BASE + path, data=payload,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    with urlopen(request, timeout=20) as response:
        return json.load(response)


def must_reject(code, **kwargs):
    try:
        call("/run", **kwargs)
    except HTTPError as exc:
        assert exc.code == code, exc.code
    else:
        raise AssertionError(f"Expected HTTP {code}")


must_reject(401, body={"code": "print(1)"}, token="invalid")
must_reject(422, body={"code": "print(1)", "mounts": ["/"]})
probe = call("/probe")
result = call("/run", {"code": "import os; print(sum(range(1, 101)), os.getuid())"})
assert result["exit_code"] == 0 and result["stdout"].strip() == "5050 65534", result
assert result["runtime"] == probe["runtime"], result
result = call("/run", {"code": "open('/day28-probe', 'w')"})
assert result["exit_code"] != 0 and "Read-only file system" in result["stderr"], result
result = call("/run", {"code": "import socket; print(socket.if_nameindex()); socket.create_connection(('postgres', 5432), timeout=2)"})
assert result["exit_code"] != 0 and "[(1, 'lo')]" in result["stdout"], result
result = call("/run", {"code": "import time; time.sleep(30)"})
assert result["timed_out"] and result["exit_code"] != 0, result
with urlopen(BASE + "/metrics", timeout=5) as response:
    assert b'day28_sandbox_runs_total{outcome="timeout"}' in response.read()
print(f"Sandbox passed auth, UID, read-only filesystem, network isolation, timeout and metrics. Runtime: {probe['runtime']}.")
