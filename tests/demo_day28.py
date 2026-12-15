"""Demonstrate a CRM correction, Gold publication, Agent approval and trace."""

import sys
import time
from uuid import uuid4

from cases._data_truth import contains_amount, pipeline, random_account, sql
from run_acceptance import Lab


def main():
    lab = Lab()
    account = random_account()
    credit, updated = sql(f"SELECT credit_vnd, updated_at::text FROM crm.accounts WHERE id = '{account}'")[0]
    credit = int(credit)
    changed = credit - 1_000_000 if credit >= 1_000_000 else credit + 1_000_000
    path = f"/facts/{account}"
    previous = pipeline(lab, path)["gold_version"]
    reason = "Demo Day 28 " + uuid4().hex
    started = time.monotonic()
    sql(f"UPDATE crm.accounts SET credit_vnd = {changed} WHERE id = '{account}'")
    try:
        while time.monotonic() - started < 180:
            facts = pipeline(lab, path)
            if facts["gold_version"] > previous and facts["credit_vnd"] == changed:
                break
            time.sleep(3)
        else:
            raise TimeoutError("The CRM update was not published to Gold within 180s")
        print(f"{account}: {credit} -> {changed} VND. Gold {previous} -> {facts['gold_version']} "
              f"in {time.monotonic() - started:.1f}s.")

        review = lab.chat(f"Rà soát khách hàng {account}: hạn mức, đơn, doanh thu và chính sách nâng hạn mức.")
        tools = {"read_crm", "read_erp", "query_gold", "search_documents"}
        assert review["status"] == "done" and tools <= set(review["tool_calls"])
        assert contains_amount(review["answer"], changed)
        assert contains_amount(review["answer"], facts["confirmed_total_vnd"])
        review_trace = lab.verify_trace(review["thread_id"], tools=tools)
        print(f"Review confirmed the credit, revenue and four live tools. Langfuse trace {review_trace}.")

        pending = lab.chat(f"Tạo yêu cầu nâng hạn mức cho {account} thêm 1000000 VND, lý do {reason}")
        assert pending["status"] == "approval_required"
        where = f"account_id = '{account}' AND reason = '{reason}'"
        assert not sql(f"SELECT id FROM erp.credit_requests WHERE {where}")
        decision = {"thread_id": pending["thread_id"], "approve": True}
        lab.agent_call("/chat/resume", decision, user="viewer", expected=403)
        approved = lab.agent_call("/chat/resume", decision)
        request_id = approved["approval"]["request_id"]
        assert sql(f"SELECT id, status FROM erp.credit_requests WHERE {where}") == [[request_id, "submitted"]]
        approval_trace = lab.verify_trace(pending["thread_id"], tools=("create_credit_request",))
        print(f"Viewer approval: 403. Analyst approval: {request_id} submitted once. "
              f"Langfuse trace {approval_trace}.")
    finally:
        sql(f"BEGIN; UPDATE crm.accounts SET credit_vnd = {credit}, updated_at = '{updated}' "
            f"WHERE id = '{account}'; "
            f"DELETE FROM erp.credit_requests WHERE account_id = '{account}' AND reason = '{reason}'; COMMIT;")
        print("Restored the original credit and removed the demo request.")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
