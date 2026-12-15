"""Role-filtered policy retrieval MCP server with Qdrant and fixture modes."""

from __future__ import annotations

import os
import json
from pathlib import Path

import httpx
from mcp.server.fastmcp import Context, FastMCP

from auth import bearer_claims, require_tool

mcp = FastMCP("day28-mcp-knowledge", host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8100")))
_SMALL_FIXTURE = [
    {"id": "DOC-CREDIT-01", "title": "Trần hạn mức tín dụng", "category": "credit",
     "min_role": "viewer", "content": "Hạn mức tối đa: sme 400 triệu VND, mid 2 tỷ VND, enterprise 10 tỷ VND."},
    {"id": "DOC-CREDIT-02", "title": "Điều kiện nâng hạn mức", "category": "credit",
     "min_role": "viewer", "content": "Tài khoản active, tối thiểu 3 đơn paid trong 180 ngày, không có yêu cầu submitted; mức nâng không quá 50% hạn mức và không vượt trần phân khúc."},
    {"id": "DOC-CREDIT-03", "title": "Quy trình duyệt hạn mức", "category": "credit",
     "min_role": "viewer", "content": "Chỉ analyst hoặc admin duyệt. Không ghi ERP trước khi con người phê duyệt."},
    {"id": "DOC-CREDIT-05", "title": "Thông tin nội bộ dành cho analyst", "category": "credit",
     "min_role": "analyst", "content": "Chuyên viên cần rà soát lịch sử và điều kiện trước khi duyệt."},
]
DOC_PATH = Path(__file__).resolve().parent / "data" / "documents" / "policies.json"
if DOC_PATH.exists():
    try:
        DOCS = json.loads(DOC_PATH.read_text(encoding="utf-8"))
        if isinstance(DOCS, dict):
            DOCS = [DOCS]
    except (OSError, json.JSONDecodeError):
        DOCS = _SMALL_FIXTURE
else:
    DOCS = _SMALL_FIXTURE
ROLE_VISIBILITY = {"viewer": ["viewer"], "analyst": ["viewer", "analyst"],
                   "admin": ["viewer", "analyst", "admin"], "research": ["viewer"]}


def _claims(ctx: Context, tool: str) -> dict:
    claims = bearer_claims(ctx.request_context.request.headers.get("authorization"))
    require_tool(claims, tool)
    return claims


def _qdrant_request(path: str, body: dict | None = None, method: str = "POST"):
    base = os.getenv("QDRANT_URL", "").rstrip("/")
    if not base:
        return None
    headers = {"api-key": os.getenv("QDRANT_API_KEY", "")}
    response = httpx.request(method, f"{base}{path}", headers=headers, json=body, timeout=15)
    response.raise_for_status()
    return response.json()


def _embed(query: str) -> list[float]:
    base = os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/")
    key = os.getenv("LITELLM_MASTER_KEY", "")
    response = httpx.post(f"{base}/v1/embeddings", json={"model": "embed", "input": query},
                          headers={"Authorization": f"Bearer {key}"}, timeout=30)
    response.raise_for_status()
    return response.json()["data"][0]["embedding"]


def _visible(role: str, doc: dict) -> bool:
    return doc.get("min_role") in ROLE_VISIBILITY[role]


def _terms(text: str) -> set[str]:
    return {"".join(char for char in part if char.isalnum())
            for part in text.casefold().split() if any(char.isalnum() for char in part)}


def search(query: str, top_k: int = 5, category: str | None = None, role: str = "viewer") -> dict:
    top_k = max(1, min(int(top_k), 20))
    visible_roles = ROLE_VISIBILITY[role]
    qdrant = os.getenv("QDRANT_URL")
    if qdrant:
        must = [{"key": "min_role", "match": {"any": visible_roles}}]
        if category:
            must.append({"key": "category", "match": {"value": category}})
        payload = _qdrant_request("/collections/docs/points/query", {
            "query": _embed(query), "limit": top_k, "with_payload": True,
            "filter": {"must": must},
        })
        points = payload.get("result", {}).get("points", [])
        return {"results": [point.get("payload", {}) | {"score": point.get("score")} for point in points],
                "source": "qdrant"}

    terms = _terms(query)
    docs = [doc for doc in DOCS if _visible(role, doc) and (category is None or doc["category"] == category)]
    ranked = sorted(((len(terms & _terms(doc["title"] + " " + doc["content"])), doc)
                     for doc in docs), key=lambda item: item[0], reverse=True)
    return {"results": [dict(doc, score=float(score)) for score, doc in ranked[:top_k] if score > 0],
            "source": "fixture"}


def get_doc(doc_id: str, role: str) -> dict:
    if os.getenv("QDRANT_URL"):
        visible_roles = ROLE_VISIBILITY[role]
        payload = _qdrant_request("/collections/docs/points/scroll", {
            "limit": 1, "with_payload": True, "with_vectors": False,
            "filter": {"must": [
                {"key": "id", "match": {"value": doc_id}},
                {"key": "min_role", "match": {"any": visible_roles}},
            ]},
        })
        points = payload.get("result", {}).get("points", [])
        if not points:
            raise KeyError(doc_id)
        return points[0].get("payload", {})
    for doc in DOCS:
        if doc["id"] == doc_id and _visible(role, doc):
            return doc
    raise KeyError(doc_id)


@mcp.custom_route("/health", methods=["GET"])
async def health(_):
    from starlette.responses import JSONResponse
    return JSONResponse({"status": "ok"})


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
