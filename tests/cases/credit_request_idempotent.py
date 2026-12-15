from uuid import uuid4

from cases._data_truth import random_account, sql


def rows(reason):
    return sql(f"SELECT id, account_id, requested_vnd, status FROM erp.credit_requests WHERE reason = '{reason}'")


def check(lab):
    account = random_account()
    reason = "Kiểm thử phê duyệt " + uuid4().hex
    amount = 23_000_000
    question = f"Tạo yêu cầu nâng hạn mức cho {account} thêm {amount} VND, lý do {reason}"
    pending = lab.chat(question)
    assert pending["status"] == "approval_required", pending["status"]
    request = pending["interrupt"]
    assert (request["account_id"], request["requested_vnd"], request["reason"]) == (account, amount, reason)
    assert not rows(reason), "ERP was written before approval"
    thread = pending["thread_id"]
    decision = {"thread_id": thread, "approve": True}
    lab.agent_call("/chat/resume", decision, user="viewer", expected=403)
    lab.agent_call("/tools/call", {"tool": "create_credit_request", "args": {
        "account_id": account, "requested_vnd": amount, "reason": reason, "idempotency_key": uuid4().hex,
    }}, expected=403)
    assert not rows(reason), "A prohibited operation wrote to ERP"

    approved = lab.agent_call("/chat/resume", decision)
    created = rows(reason)
    assert len(created) == 1, created
    request_id, stored_account, stored_amount, status = created[0]
    assert request_id.startswith("R-") and (stored_account, int(stored_amount), status) == (account, amount, "submitted")
    assert request_id in approved["answer"] and approved["tool_calls"] == ["create_credit_request"]
    lab.verify_trace(thread, tools=("create_credit_request",))

    retry = lab.chat(question)
    assert retry["status"] == "approval_required"
    approved = lab.agent_call("/chat/resume", {"thread_id": retry["thread_id"], "approve": True})
    assert approved["approval"]["idempotent_replay"] is True and request_id in approved["answer"]
    assert rows(reason) == created, "Replay created a second ERP row"
    lab.verify_trace(retry["thread_id"], tools=("create_credit_request",))

    rejected_reason = "Kiểm thử từ chối " + uuid4().hex
    pending = lab.chat(question.replace(reason, rejected_reason))
    assert pending["status"] == "approval_required"
    rejected = lab.agent_call("/chat/resume", {"thread_id": pending["thread_id"], "approve": False})
    assert rejected["status"] == "done" and not rejected["tool_calls"] and not rows(rejected_reason)
    lab.verify_trace(pending["thread_id"])
