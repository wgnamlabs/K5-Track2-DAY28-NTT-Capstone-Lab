"""Live CP4 smoke check for viewer CRM access and ERP denial at both boundaries."""

from __future__ import annotations

import asyncio
import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

ROOT = Path(__file__).resolve().parents[1]


def load_local_env() -> None:
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


async def main() -> None:
    load_local_env()
    base = os.getenv("AGENT_API_URL", "http://127.0.0.1:28101")
    mcp_url = os.getenv("MCP_DATA_URL", "http://127.0.0.1:28112/mcp")
    async with httpx.AsyncClient(timeout=10) as client:
        bad_login = await client.post(f"{base}/auth/login", json={
            "username": "viewer", "password": "incorrect-password"
        })
        assert bad_login.status_code == 401, bad_login.text
        login = await client.post(f"{base}/auth/login", json={
            "username": "viewer", "password": os.environ["VIEWER_PASSWORD"]
        })
        login.raise_for_status()
        token = login.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}

        crm = await client.post(f"{base}/tools/call", headers=headers,
                                json={"tool": "read_crm", "args": {}})
        assert crm.status_code == 200 and crm.json()["result"]["count"] > 0, crm.text
        api_erp = await client.post(f"{base}/tools/call", headers=headers,
                                    json={"tool": "read_erp", "args": {}})
        assert api_erp.status_code == 403, api_erp.text
        analyst_login = await client.post(f"{base}/auth/login", json={
            "username": "analyst", "password": os.environ["ANALYST_PASSWORD"]
        })
        analyst_login.raise_for_status()
        analyst_headers = {"Authorization": f"Bearer {analyst_login.json()['access_token']}"}
        analyst_erp = await client.post(f"{base}/tools/call", headers=analyst_headers,
                                        json={"tool": "read_erp", "args": {}})
        assert analyst_erp.status_code == 200, analyst_erp.text

    async with streamablehttp_client(mcp_url, headers=headers, terminate_on_close=False) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            crm_result = await session.call_tool("read_crm", {})
            assert not crm_result.isError, crm_result
            erp_result = await session.call_tool("read_erp", {})
            assert erp_result.isError, "viewer unexpectedly received read_erp data"

    async with streamablehttp_client(mcp_url, headers=analyst_headers, terminate_on_close=False) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            erp_result = await session.call_tool("read_erp", {})
            assert not erp_result.isError, erp_result

    print("PASS: viewer read_crm allowed by Agent API and MCP")
    print("PASS: viewer read_erp denied by Agent API (403) and MCP (tool error)")
    print("PASS: analyst read_erp allowed by Agent API and MCP; invalid login rejected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local", action="store_true", help="start both services locally for this check")
    options = parser.parse_args()
    load_local_env()
    children: list[subprocess.Popen] = []
    if options.local:
        service_dir = ROOT / "services" / "agent"
        for module, args in (
            ("agent_api:app", ["-m", "uvicorn", "agent_api:app", "--host", "127.0.0.1", "--port", "28101"]),
            (None, ["mcp_data.py"]),
        ):
            child_env = os.environ.copy()
            if module is None:
                child_env["MCP_PORT"] = "28112"
            else:
                child_env["AGENT_API_URL"] = "http://127.0.0.1:28101"
            children.append(subprocess.Popen([sys.executable, *args], cwd=service_dir, env=child_env))
        os.environ["AGENT_API_URL"] = "http://127.0.0.1:28101"
        os.environ["MCP_DATA_URL"] = "http://127.0.0.1:28112/mcp"
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if any(child.poll() is not None for child in children):
                    raise RuntimeError("a local service exited before becoming ready")
                try:
                    httpx.get("http://127.0.0.1:28101/health", timeout=1).raise_for_status()
                    httpx.get("http://127.0.0.1:28112/health", timeout=1).raise_for_status()
                    break
                except httpx.HTTPError:
                    time.sleep(0.25)
            else:
                raise TimeoutError("local services did not become ready in 30 seconds")
            asyncio.run(main())
        finally:
            for child in children:
                child.terminate()
            for child in children:
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
    else:
        asyncio.run(main())
