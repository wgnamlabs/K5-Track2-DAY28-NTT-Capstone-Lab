"""MCP Actions server. ERP writes are validated, least-privilege, and idempotent."""

from __future__ import annotations

import hashlib
import os
import re

from mcp.server.fastmcp import Context, FastMCP

from auth import bearer_claims, require_tool
from database import connect_source

mcp = FastMCP("day28-mcp-actions", host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8100")))
ACCOUNT_RE = re.compile(r"^C-[0-9]+$")
KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{8,80}$")


def create_request(account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> dict:
    if not ACCOUNT_RE.fullmatch(account_id):
        raise ValueError("account_id must match C-<digits>")
    if not 0 < requested_vnd <= 5_000_000_000:
        raise ValueError("requested_vnd must be between 1 and 5000000000")
    if not reason.strip() or len(reason.strip()) > 1000:
        raise ValueError("reason must contain 1 to 1000 non-space characters")
    if not KEY_RE.fullmatch(idempotency_key):
        raise ValueError("idempotency_key must be 8-80 safe characters")

    digest = hashlib.sha256(idempotency_key.encode()).digest()
    with connect_source() as conn:
        existing = conn.execute(
            "SELECT id, status, account_id, requested_vnd, reason "
            "FROM erp.credit_requests WHERE idempotency_key = %s", (idempotency_key,)
        ).fetchone()
        if existing:
            if (existing["account_id"], existing["requested_vnd"], existing["reason"]) != \
                    (account_id, requested_vnd, reason.strip()):
                raise ValueError("idempotency_key was already used for a different request")
            return {"request_id": existing["id"], "status": existing["status"],
                    "created": False, "idempotent_replay": True}

        # Keep IDs stable for the same key and find a free ID if a different key collides.
        for salt in range(100):
            number = int.from_bytes(hashlib.sha256(digest + bytes([salt])).digest()[:4], "big")
            request_id = f"R-{1_000_000 + number % 8_000_000_000}"
            collision = conn.execute("SELECT idempotency_key FROM erp.credit_requests WHERE id = %s",
                                     (request_id,)).fetchone()
            if collision:
                continue
            inserted = conn.execute(
                "INSERT INTO erp.credit_requests "
                "(id, account_id, requested_vnd, reason, status, idempotency_key) "
                "VALUES (%s, %s, %s, %s, 'submitted', %s) "
                "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, status",
                (request_id, account_id, requested_vnd, reason.strip(), idempotency_key),
            ).fetchone()
            if inserted:
                return {"request_id": inserted["id"], "status": inserted["status"],
                        "created": True, "idempotent_replay": False}
            existing = conn.execute(
                "SELECT id, status, account_id, requested_vnd, reason "
                "FROM erp.credit_requests WHERE idempotency_key = %s", (idempotency_key,)
            ).fetchone()
            if existing and (existing["account_id"], existing["requested_vnd"], existing["reason"]) == \
                    (account_id, requested_vnd, reason.strip()):
                return {"request_id": existing["id"], "status": existing["status"],
                        "created": False, "idempotent_replay": True}
            if existing:
                raise ValueError("idempotency_key was already used for a different request")
        raise RuntimeError("could not allocate an ERP request ID")


@mcp.custom_route("/health", methods=["GET"])
async def health(_):
    from starlette.responses import JSONResponse
    return JSONResponse({"status": "ok"})


@mcp.tool()
def create_credit_request(account_id: str, requested_vnd: int, reason: str,
                          idempotency_key: str, ctx: Context | None = None) -> dict:
    """Create a credit request after human approval. analyst/admin only; never call before approval."""
    if ctx is None:
        raise ValueError("request context is required")
    claims = bearer_claims(ctx.request_context.request.headers.get("authorization"))
    require_tool(claims, "create_credit_request")
    return create_request(account_id, requested_vnd, reason, idempotency_key)


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
