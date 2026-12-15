"""Check the live JWT, MCP and LiteLLM boundaries after starting the lab."""

import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from lab import KEYS_FILE, ROOT, read_env

AGENT = os.getenv("AGENT_API_URL", "http://127.0.0.1:28101").rstrip("/")
GATEWAY = os.getenv("LITELLM_URL", "http://127.0.0.1:28108").rstrip("/")
URLS = {
    "data": os.getenv("MCP_DATA_URL", "http://127.0.0.1:28112/mcp"),
    "knowledge": os.getenv("MCP_KNOWLEDGE_URL", "http://127.0.0.1:28113/mcp"),
    "actions": os.getenv("MCP_ACTIONS_URL", "http://127.0.0.1:28114/mcp"),
}


def post(url, body, headers=None, expected=200):
    request = Request(url, data=json.dumps(body).encode(),
                      headers={"Content-Type": "application/json", **(headers or {})})
    try:
        response = urlopen(request, timeout=20)
    except HTTPError as error:
        if error.code != expected:
            raise AssertionError(f"{url}: expected HTTP {expected}, got {error.code}") from None
        return json.load(error)
    with response:
        assert response.status == expected, f"{url}: expected HTTP {expected}, got {response.status}"
        if response.headers.get_content_type() == "text/event-stream":
            for line in response:
                if line.startswith(b"data:"):
                    event = json.loads(line[5:])
                    if event.get("id") == body.get("id"):
                        return event
            raise AssertionError(f"{url}: no matching MCP event")
        return json.load(response)


def rpc(url, method, token=None, params=None, headers=None):
    options = {"Accept": "application/json, text/event-stream", **(headers or {})}
    if token:
        options["Authorization"] = f"Bearer {token}"
    return post(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, options)


def tool(url, name, token=None, arguments=None, headers=None):
    return rpc(url, "tools/call", token, {"name": name, "arguments": arguments or {}}, headers)["result"]


def main():
    env = read_env(ROOT / ".env") | os.environ
    keys = read_env(KEYS_FILE) | os.environ
    login = AGENT + "/auth/login"
    post(login, {"username": "viewer", "password": "incorrect-password"}, expected=401)
    token = {user: post(login, {"username": user, "password": env[f"{user.upper()}_PASSWORD"]})["access_token"]
             for user in ("viewer", "analyst")}
    viewer_header = {"Authorization": f"Bearer {token['viewer']}"}
    api_tool = AGENT + "/tools/call"
    crm = post(api_tool, {"tool": "read_crm", "args": {"limit": 1}}, viewer_header)
    assert crm["result"]["count"] == 1
    post(api_tool, {"tool": "read_erp", "args": {}}, viewer_header, expected=403)
    assert tool(URLS["data"], "read_erp", token["viewer"])["isError"]
    assert not tool(URLS["data"], "read_erp", token["analyst"], {"limit": 1}).get("isError")
    assert tool(URLS["data"], "read_crm")["isError"]
    print("PASS: viewer/analyst rights at Agent API and MCP; missing authentication rejected")

    for server, count in {"data": 5, "knowledge": 2, "actions": 1}.items():
        assert len(rpc(URLS[server], "tools/list", token["analyst"])["result"]["tools"]) == count
    print("PASS: MCP inventory 5 data + 2 knowledge + 1 action")

    arguments = {"account_id": crm["result"]["rows"][0]["id"], "requested_vnd": 1000000,
                 "reason": "MCP approval check", "idempotency_key": "mcp-check-before-approval"}
    error = tool(URLS["actions"], "create_credit_request", token["analyst"], arguments)
    assert error["isError"] and "approval required" in json.dumps(error)
    print("PASS: MCP Actions requires approval even for analyst")

    headers = {"x-litellm-api-key": f"Bearer {keys['AGENT_LITELLM_KEY']}",
               "x-mcp-data-authorization": viewer_header["Authorization"]}
    gateway = f"{GATEWAY}/data/mcp"
    assert not tool(gateway, "data-read_crm", token["viewer"], {"limit": 1}, headers).get("isError")
    assert tool(gateway, "data-read_erp", token["viewer"], headers=headers)["isError"]
    print("PASS: LiteLLM MCP forwards the user JWT and preserves viewer denial")

    restricted = {"doc_id": "DOC-CREDIT-08"}
    post(api_tool, {"tool": "get_document", "args": restricted}, viewer_header, expected=403)
    visible = post(api_tool, {"tool": "get_document", "args": restricted},
                   {"Authorization": f"Bearer {token['analyst']}"})
    assert visible["result"]["min_role"] == "analyst"
    print("PASS: role filter also applies to direct document lookup")


if __name__ == "__main__":
    main()
