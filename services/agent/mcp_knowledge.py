"""Role-filtered policy retrieval from the published Qdrant document index."""

from __future__ import annotations

import os

import httpx
from mcp.server.fastmcp import Context, FastMCP

from auth import bearer_claims, require_tool
from service_http import attach_status_routes

mcp = FastMCP("day28-mcp-knowledge", host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8100")),
              stateless_http=True, json_response=True)
attach_status_routes(mcp)
ROLE_VISIBILITY = {"viewer": ["viewer"], "analyst": ["viewer", "analyst"],
                   "admin": ["viewer", "analyst", "admin"], "research": ["viewer"]}


def _claims(ctx: Context, tool: str) -> dict:
    claims = bearer_claims(ctx.request_context.request.headers.get("authorization"))
    require_tool(claims, tool)
    return claims


def _qdrant_request(path: str, body: dict):
    base = os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/")
    headers = {"api-key": os.environ["QDRANT_API_KEY"]}
    response = httpx.post(f"{base}{path}", headers=headers, json=body, timeout=15)
    response.raise_for_status()
    return response.json()


def _embed(query: str) -> list[float]:
    base = os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/")
    key = os.environ["LITELLM_API_KEY"]
    response = httpx.post(f"{base}/v1/embeddings", json={"model": "embed", "input": [query]},
                          headers={"Authorization": f"Bearer {key}"}, timeout=30)
    response.raise_for_status()
    return response.json()["data"][0]["embedding"]


def _document(payload):
    return {key: payload[key] for key in ("doc_id", "title", "category", "min_role", "content")} | {
        "id": payload["doc_id"],
    }


def search(query: str, top_k: int = 5, category: str | None = None, role: str = "viewer") -> dict:
    top_k = max(1, min(int(top_k), 20))
    must = [{"key": "min_role", "match": {"any": ROLE_VISIBILITY[role]}}]
    if category:
        must.append({"key": "category", "match": {"value": category}})
    payload = _qdrant_request("/collections/docs/points/search/groups", {
        "vector": _embed(query), "group_by": "doc_id", "group_size": 1, "limit": top_k,
        "with_payload": True, "filter": {"must": must},
    })
    hits = [group["hits"][0] for group in payload["result"]["groups"]]
    return {"results": [_document(hit["payload"]) | {"score": hit["score"]} for hit in hits], "source": "qdrant"}


def get_doc(doc_id: str, role: str) -> dict:
    payload = _qdrant_request("/collections/docs/points/scroll", {
        "limit": 1, "with_payload": True, "with_vector": False,
        "filter": {"must": [
            {"key": "doc_id", "match": {"value": doc_id}},
            {"key": "min_role", "match": {"any": ROLE_VISIBILITY[role]}},
        ]},
    })
    points = payload["result"]["points"]
    if not points:
        raise KeyError(doc_id)
    return _document(points[0]["payload"])


@mcp.tool()
def search_documents(query: str, top_k: int = 5, category: str | None = None,
                     ctx: Context | None = None) -> dict:
    """Search policy documents; min_role is filtered inside Qdrant, before retrieval."""
    if not query.strip():
        raise ValueError("query must not be empty")
    if ctx is None:
        raise ValueError("request context is required")
    claims = _claims(ctx, "search_documents")
    return search(query, top_k, category, claims["role"])


@mcp.tool()
def get_document(doc_id: str, ctx: Context | None = None) -> dict:
    """Fetch one policy document only when its min_role permits the caller."""
    if ctx is None:
        raise ValueError("request context is required")
    claims = _claims(ctx, "get_document")
    try:
        return get_doc(doc_id, claims["role"])
    except KeyError as exc:
        raise ValueError("document not found or not visible to this role") from exc


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
