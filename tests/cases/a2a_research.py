import re

from cases._data_truth import contains_amount, search, sql


def check(lab):
    base = lab.env.get("ACCEPTANCE_A2A_URL", "http://127.0.0.1:28111").rstrip("/")
    assert lab.request(base + "/.well-known/agent-card.json").get("skills")
    lab.request(base + "/", {"jsonrpc": "2.0", "id": 1, "method": "message/send"}, expected=401)
    query = "trần hạn mức tín dụng theo phân khúc"
    documents = search(lab, query, ["viewer"], limit=5)
    thresholds = re.compile(r"Phân khúc (sme|mid|enterprise): tối đa ([\d.]+) VND", re.I)
    source = next(doc for doc in documents if len(thresholds.findall(doc["content"])) == 3)
    before = sql("SELECT count(*) FROM erp.credit_requests")
    result = lab.chat("Nhờ research agent tìm trần hạn mức tín dụng theo phân khúc và trích nguồn.")
    assert result["status"] == "done" and "ask_research_agent" in result["tool_calls"]
    assert "create_credit_request" not in result["tool_calls"] and sql("SELECT count(*) FROM erp.credit_requests") == before
    assert source["doc_id"] in result["answer"], "Missing authoritative policy citation"
    for segment, amount in thresholds.findall(source["content"]):
        assert segment.lower() in result["answer"].lower()
        assert contains_amount(result["answer"], int(amount.replace(".", ""))), f"Wrong limit for {segment}"
    lab.verify_trace(result["thread_id"], tools=("ask_research_agent",))
