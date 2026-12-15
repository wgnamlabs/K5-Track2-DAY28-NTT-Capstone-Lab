"""HTTP entry points for the Day 28 LangGraph agent and its approval workflow."""

import hmac
import os
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field
from starlette.responses import Response

from approval import explicit_request, issue_approval, request_key
from auth import bearer_claims, issue_token, require_tool
from database import initialize_state
from mcp_client import call_tool
from observability import chat_trace, setup_tracing, step
from orchestration import DENIED, TOOL_CALLS, READ_ERP, graph, invoke_tool
from thread_store import open_thread


LOGIN_ROLES = {"viewer": "VIEWER_PASSWORD", "analyst": "ANALYST_PASSWORD"}
CHATS = Counter("day28_agent_chats_total", "Agent chat outcomes", ["outcome"])
CHAT_SECONDS = Histogram("day28_agent_chat_seconds", "Agent request duration",
                         buckets=(0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 60, 90))
for outcome in ("done", "approval_required", "error"):
    CHATS.labels(outcome)


@asynccontextmanager
async def lifespan(_app):
    initialize_state()
    provider = setup_tracing()
    try:
        yield
    finally:
        if provider:
            provider.shutdown()


app = FastAPI(title="Day 28 Agent API", lifespan=lifespan)
bearer = HTTPBearer(auto_error=False)


class LoginBody(BaseModel):
    username: str
    password: str


class ToolCallBody(BaseModel):
    tool: str
    args: dict = Field(default_factory=dict)


class ChatBody(BaseModel):
    message: str = Field(min_length=1, max_length=8000)
    thread_id: str | None = Field(default=None, min_length=1, max_length=96)


class ResumeBody(BaseModel):
    thread_id: str = Field(min_length=1, max_length=96)
    approve: bool


def current_claims(credentials: HTTPAuthorizationCredentials | None = Depends(bearer)):
    return bearer_claims(f"Bearer {credentials.credentials}" if credentials else None)


def reply(thread_id, status, answer, calls=(), denied=(), **fields):
    return {"thread_id": thread_id, "status": status, "answer": answer,
            "tool_calls": list(calls), "denied_tools": list(denied), **fields}


def pending_reply(thread_id, request):
    message = "Yêu cầu đang chờ phê duyệt. ERP chưa ghi nhận yêu cầu này."
    return reply(thread_id, "approval_required", message, ["create_credit_request"],
                 interrupt={"action": "create_credit_request", **request, "message": message})


def add_messages(history, user_message, answer):
    return history + [{"role": "user", "content": user_message}, {"role": "assistant", "content": answer}]


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
def login(body: LoginBody):
    expected = os.getenv(LOGIN_ROLES.get(body.username, ""), "")
    if not expected or not hmac.compare_digest(body.password.encode(), expected.encode()):
        raise HTTPException(401, "invalid username or password")
    token = issue_token(body.username, body.username)
    return {"access_token": token, "token_type": "bearer", "role": body.username}


@app.post("/tools/call")
async def tools_call(body: ToolCallBody, credentials=Depends(bearer), claims=Depends(current_claims)):
    try:
        result = await invoke_tool(body.tool, body.args, claims, credentials.credentials)
    except HTTPException as exc:
        if exc.status_code == 403:
            DENIED.labels(body.tool, claims["role"]).inc()
        raise
    except Exception as exc:
        detail = str(exc)
        if "not visible" in detail or "cannot call" in detail or "approval" in detail:
            raise HTTPException(403, "tool access denied") from None
        if any(word in detail for word in ("must ", "not found", "already used")):
            raise HTTPException(422, "tool arguments rejected") from None
        raise HTTPException(502, "tool unavailable") from None
    return {"tool": body.tool, "result": result}


async def run_turn(message, history, thread_id, claims, token):
    request = explicit_request(message)
    denied, calls = [], []
    if request is not None:
        if claims["role"] in {"analyst", "admin"}:
            if request["account_id"] and request["requested_vnd"] and 0 < len(request["reason"]) <= 1000:
                return pending_reply(thread_id, request), request
            answer = "Cần một mã khách C-…, số VND hợp lệ và lý do rõ ràng để lập yêu cầu chờ duyệt."
            return reply(thread_id, "done", answer), None
        DENIED.labels("create_credit_request", claims["role"]).inc()
        TOOL_CALLS.labels("create_credit_request").inc()
        denied.append("create_credit_request")
        calls.append("create_credit_request")
        if not READ_ERP.search(message):
            return reply(thread_id, "done", "Từ chối tạo yêu cầu hạn mức vì vai trò hiện tại không có quyền.",
                         calls, denied), None

    try:
        result = await graph.ainvoke({"message": message, "history": history[-8:], "claims": claims, "token": token})
    except (httpx.HTTPError, ValueError, KeyError, IndexError):
        return reply(thread_id, "error", "Mô hình hoặc công cụ hiện chưa phản hồi. Vui lòng thử lại.",
                     calls, denied), None
    calls.extend(name for name, _ in result["calls"])
    denied.extend(result["denied"])
    answer = result["answer"]
    if request is not None and denied:
        answer = "Từ chối tạo yêu cầu hạn mức vì vai trò hiện tại không có quyền.\n\n" + answer
    return reply(thread_id, "done", answer, dict.fromkeys(calls), dict.fromkeys(denied)), None


@app.post("/chat")
async def chat(body: ChatBody, credentials=Depends(bearer), claims=Depends(current_claims)):
    subject = claims["sub"]
    thread_id = body.thread_id or str(uuid4())
    with CHAT_SECONDS.time(), chat_trace(subject, thread_id) as span:
        async with open_thread(subject, thread_id) as thread:
            row = await thread.load()
            if body.thread_id and row is None:
                raise HTTPException(404, "thread not found")
            approval = await thread.approval() if row else None
            if approval and approval["state"] == "pending":
                response = pending_reply(thread_id, approval["request"])
            else:
                history = row["messages"] if row else []
                response, request = await run_turn(body.message, history, thread_id, claims, credentials.credentials)
                await thread.save(add_messages(history, body.message, response["answer"]))
                if request:
                    await thread.save_approval(request, "pending")
        CHATS.labels(response["status"]).inc()
        if span:
            span.set_attribute("day28.outcome", response["status"])
        return response


def resolved_reply(thread_id, result, approved):
    if not approved:
        return reply(thread_id, "done", "Người duyệt đã từ chối. ERP không ghi yêu cầu.", approval=result)
    answer = f"Yêu cầu {result['request_id']} có trạng thái {result['status']} trong ERP."
    return reply(thread_id, "done", answer, ["create_credit_request"], approval=result)


@app.post("/chat/resume")
async def resume(body: ResumeBody, credentials=Depends(bearer), claims=Depends(current_claims)):
    if claims["role"] not in {"analyst", "admin"}:
        raise HTTPException(403, "only analyst/admin may resolve approvals")
    thread_id, subject = body.thread_id, claims["sub"]
    with CHAT_SECONDS.time(), chat_trace(subject, thread_id, resumed=True):
        async with open_thread(subject, thread_id) as thread:
            row = await thread.load()
            if row is None:
                raise HTTPException(404, "thread not found")
            approval = await thread.approval()
            decision = "approved" if body.approve else "rejected"
            if approval and approval["state"] == decision:
                return resolved_reply(thread_id, approval["result"], body.approve)
            if not approval or approval["state"] != "pending":
                raise HTTPException(409, "no pending approval for this thread")
            request = approval["request"]
            if body.approve:
                arguments = request | {"idempotency_key": request_key(subject, request)}
                TOOL_CALLS.labels("create_credit_request").inc()
                with step("tool:create_credit_request", "tool"):
                    try:
                        result = await call_tool("create_credit_request", arguments, credentials.credentials,
                                                 approval=issue_approval(subject, request))
                    except Exception as exc:
                        if "account not found" in str(exc):
                            raise HTTPException(422, "account not found") from None
                        raise HTTPException(502, "ERP unavailable; approval may be retried safely") from None
            else:
                result = {"status": "rejected", "written": False}
            response = resolved_reply(thread_id, result, body.approve)
            await thread.save_approval(request, decision, result)
            await thread.save(row["messages"] + [{"role": "assistant", "content": response["answer"]}])
        CHATS.labels("done").inc()
        return response


@app.get("/threads/{thread_id}")
async def thread_details(thread_id: str, claims=Depends(current_claims)):
    async with open_thread(claims["sub"], thread_id) as thread:
        row = await thread.load()
    if row is None:
        raise HTTPException(404, "thread not found")
    messages = row["messages"]
    return {"thread_id": thread_id, "messages": len(messages), "checkpoint_id": row["checkpoint_id"],
            "last": messages[-10:]}


@app.get("/sandbox/probe")
async def sandbox_probe(_claims=Depends(current_claims)):
    base = os.getenv("SANDBOX_URL", "http://sandbox-runner:8080").rstrip("/")
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.get(f"{base}/probe", headers={
            "Authorization": f"Bearer {os.environ['SANDBOX_TOKEN']}"})
        response.raise_for_status()
        return response.json()
