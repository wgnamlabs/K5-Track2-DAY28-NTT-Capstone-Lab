"""Small Streamable HTTP MCP client used by Agent API and A2A service."""

from __future__ import annotations

import json
import os

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

URLS = {
    "data": os.getenv("MCP_DATA_URL", "http://mcp-data:8100/mcp"),
    "knowledge": os.getenv("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8100/mcp"),
    "actions": os.getenv("MCP_ACTIONS_URL", "http://mcp-actions:8100/mcp"),
}
TOOL_SERVER = {
    "describe_dataset": "data", "read_crm": "data", "read_erp": "data",
    "query_gold": "data", "get_lineage": "data",
    "search_documents": "knowledge", "get_document": "knowledge",
    "create_credit_request": "actions",
}


async def call_tool(tool: str, args: dict, token: str, approval: str | None = None) -> dict:
    server = TOOL_SERVER.get(tool)
    if not server:
        raise KeyError(tool)
    gateway = os.getenv("MCP_GATEWAY_URL", "").rstrip("/")
    if gateway:
        url = f"{gateway}/{server}/mcp"
        headers = {
            "x-litellm-api-key": f"Bearer {os.environ['LITELLM_API_KEY']}",
            "Authorization": f"Bearer {token}",
            f"x-mcp-{server}-authorization": f"Bearer {token}",
        }
        remote_tool = f"{server}-{tool}"
    else:
        url = URLS[server]
        headers = {"Authorization": f"Bearer {token}"}
        remote_tool = tool
    if approval:
        headers["x-day28-approval"] = approval
        if gateway:
            headers[f"x-mcp-{server}-x-day28-approval"] = approval
    async with streamablehttp_client(url, headers=headers,
                                    terminate_on_close=False) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool(remote_tool, args)
    if result.isError:
        detail = "; ".join(item.text for item in result.content if hasattr(item, "text"))
        raise RuntimeError(detail or f"MCP tool {tool} failed")
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        return structured
    for item in result.content:
        if hasattr(item, "text"):
            try:
                return json.loads(item.text)
            except json.JSONDecodeError:
                return {"text": item.text}
    return {}
