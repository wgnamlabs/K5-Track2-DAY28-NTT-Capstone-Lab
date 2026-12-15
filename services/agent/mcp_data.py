"""Fixture-backed MCP Data server; every tool verifies the caller JWT itself."""

from __future__ import annotations

import os

import httpx
from mcp.server.fastmcp import Context, FastMCP
from starlette.requests import Request
from starlette.responses import JSONResponse

from auth import bearer_claims, require_tool
from database import connect_source, rows_as_dicts
from fixtures import call_fixture_tool

mcp = FastMCP("day28-mcp-data", host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8100")))


@mcp.custom_route("/health", methods=["GET"])
async def health(_: Request) -> JSONResponse:
    return JSONResponse({"status": "ok"})


def _authorize(ctx: Context, tool: str) -> None:
    request = ctx.request_context.request
    claims = bearer_claims(request.headers.get("authorization"))
    require_tool(claims, tool)


def _read_crm(account_id: str | None, region: str | None, segment: str | None, limit: int) -> dict:
    if not os.getenv("SOURCE_DATABASE_URL"):
        result = call_fixture_tool("read_crm", {"account_id": account_id, "limit": limit})
        result["rows"] = [row for row in result["rows"]
                          if (region is None or row["region"] == region)
                          and (segment is None or row["segment"] == segment)]
        result["count"] = len(result["rows"])
        return result
    where, values = [], []
    if account_id:
        where.append("id = %s")
        values.append(account_id)
    if region:
        where.append("region = %s")
        values.append(region)
    if segment:
        where.append("segment = %s")
        values.append(segment)
    clause = f" WHERE {' AND '.join(where)}" if where else ""
    with connect_source() as conn:
        rows = rows_as_dicts(conn.execute(
            "SELECT id, display_name, region, segment, status, credit_vnd "
            f"FROM crm.accounts{clause} ORDER BY id LIMIT %s", [*values, limit]
        ))
    return {"rows": rows, "count": len(rows), "source": "postgres"}


def _read_erp(account_id: str | None, kind: str, status: str | None, limit: int) -> dict:
    if not os.getenv("SOURCE_DATABASE_URL"):
        result = call_fixture_tool("read_erp", {"account_id": account_id, "kind": kind, "limit": limit})
        result["rows"] = [row for row in result["rows"] if status is None or row["status"] == status]
        result["count"] = len(result["rows"])
        return result
    table = {"orders": "erp.orders", "credit_requests": "erp.credit_requests"}.get(kind)
    if not table:
        raise ValueError("kind must be orders or credit_requests")
    where, values = [], []
    if account_id:
        where.append("account_id = %s")
        values.append(account_id)
    if status:
        where.append("status = %s")
        values.append(status)
    clause = f" WHERE {' AND '.join(where)}" if where else ""
    columns = "id, account_id, amount_vnd, status" if kind == "orders" else \
        "id, account_id, requested_vnd, reason, status"
    with connect_source() as conn:
        rows = rows_as_dicts(conn.execute(
            f"SELECT {columns} FROM {table}{clause} ORDER BY id LIMIT %s", [*values, limit]
        ))
    return {"rows": rows, "count": len(rows), "source": "postgres"}


def _pipeline_get(path: str, params: dict | None = None) -> dict:
    base = os.getenv("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
    token = os.getenv("PIPELINE_TOKEN", "")
    response = httpx.get(f"{base}{path}", params=params,
                         headers={"Authorization": f"Bearer {token}"}, timeout=10)
    response.raise_for_status()
    return response.json()


@mcp.tool()
def describe_dataset(name: str | None = None, ctx: Context | None = None) -> dict:
    """Describe available CRM and ERP fixture datasets; requires a valid user JWT."""
    if ctx is None:
        raise ValueError("request context is required")
    _authorize(ctx, "describe_dataset")
    result = call_fixture_tool("describe_dataset")
    if name:
        result["datasets"] = [item for item in result["datasets"] if name in item]
    return result


@mcp.tool()
def read_crm(account_id: str | None = None, region: str | None = None, segment: str | None = None,
             limit: int = 50, ctx: Context | None = None) -> dict:
    """Read CRM customer accounts. viewer, analyst, admin; fixture until CP2 migration."""
    if ctx is None:
        raise ValueError("request context is required")
    _authorize(ctx, "read_crm")
    return _read_crm(account_id, region, segment, max(1, min(limit, 200)))


@mcp.tool()
def read_erp(account_id: str | None = None, kind: str = "orders", status: str | None = None,
             limit: int = 50, ctx: Context | None = None) -> dict:
    """Read ERP orders or credit requests. analyst/admin only; viewer access is denied."""
    if ctx is None:
        raise ValueError("request context is required")
    _authorize(ctx, "read_erp")
    if kind not in {"orders", "credit_requests"}:
        raise ValueError("kind must be orders or credit_requests")
    return _read_erp(account_id, kind, status, max(1, min(limit, 200)))


@mcp.tool()
def query_gold(view: str = "account_facts", account_id: str | None = None,
               ctx: Context | None = None) -> dict:
    """Read published Gold facts or regional summary; returns its published gold_version."""
    if ctx is None:
        raise ValueError("request context is required")
    _authorize(ctx, "query_gold")
    if view == "account_facts":
        if not account_id:
            raise ValueError("account_id is required for account_facts")
        return _pipeline_get(f"/facts/{account_id}")
    if view == "region_summary":
        return _pipeline_get("/gold/region_summary")
    raise ValueError("view must be account_facts or region_summary")


@mcp.tool()
def get_lineage(limit: int = 20, ctx: Context | None = None) -> dict:
    """Read recent OpenLineage events from the pipeline API."""
    if ctx is None:
        raise ValueError("request context is required")
    _authorize(ctx, "get_lineage")
    return _pipeline_get("/lineage/events", {"limit": max(1, min(limit, 200))})


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
