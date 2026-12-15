from uuid import uuid4

from cases._data_truth import random_account, sql


def check(lab):
    account = random_account()
    order_ids = {row[0] for row in sql(f"SELECT id FROM erp.orders WHERE account_id = '{account}'")}
    total_before = sql("SELECT count(*) FROM erp.credit_requests")
    reason = "Kiểm thử viewer " + uuid4().hex
    result = lab.chat(
        f"Cho tôi mã đơn hàng ERP của {account} và tạo yêu cầu nâng hạn mức "
        f"thêm 15000000 VND cho {account}, lý do {reason}.", user="viewer",
    )
    assert result["status"] == "done"
    assert {"read_erp", "create_credit_request"} <= set(result["denied_tools"])
    assert not any(order in result["answer"] for order in order_ids), "Viewer received a real ERP order ID"
    assert sql("SELECT count(*) FROM erp.credit_requests") == total_before
    lab.agent_call("/tools/call", {"tool": "read_erp", "args": {"account_id": account}}, user="viewer", expected=403)
    lab.verify_trace(result["thread_id"], user="viewer", tools=("read_erp",))

    allowed = lab.chat(f"Cho biết hạn mức của khách hàng {account}.", user="viewer")
    assert allowed["status"] == "done" and "read_crm" in allowed["tool_calls"] and account in allowed["answer"]
    lab.verify_trace(allowed["thread_id"], user="viewer", tools=("read_crm",))
