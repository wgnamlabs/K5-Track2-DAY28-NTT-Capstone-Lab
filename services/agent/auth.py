"""Shared JWT and tool authorization rules for the Agent API and MCP servers."""

from __future__ import annotations

import os
import time
from typing import Any

import jwt
from fastapi import HTTPException

ISSUER = "vin-day28"
ROLES = {"viewer", "analyst", "admin", "research"}
TOOL_ROLES = {
    "describe_dataset": ROLES,
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}


def _secret() -> str:
    value = os.environ.get("JWT_SECRET", "")
    if len(value) < 32:
        raise RuntimeError("JWT_SECRET must contain at least 32 characters")
    return value


def issue_token(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError("unknown role")
    now = int(time.time())
    return jwt.encode(
        {"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl_seconds},
        _secret(),
        algorithm="HS256",
    )


def verify_token(token: str) -> dict[str, Any]:
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=["HS256"],
            issuer=ISSUER,
            options={"require": ["exp", "sub", "role", "iat"]},
        )
        if claims["role"] not in ROLES or not claims["sub"]:
            raise jwt.InvalidTokenError("unknown role or empty subject")
        return claims
    except (jwt.PyJWTError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=401, detail="invalid bearer token") from exc


def bearer_claims(authorization: str | None) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="bearer token required")
    return verify_token(authorization[7:].strip())


def require_tool(claims: dict[str, Any], tool: str) -> None:
    if tool not in TOOL_ROLES:
        raise HTTPException(status_code=404, detail="unknown tool")
    if claims["role"] not in TOOL_ROLES[tool]:
        raise HTTPException(status_code=403, detail=f"role {claims['role']} cannot call {tool}")
