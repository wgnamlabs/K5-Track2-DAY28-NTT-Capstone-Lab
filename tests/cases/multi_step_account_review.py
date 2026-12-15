import re


def objects(value):
    if isinstance(value, list):
        for item in value:
            yield from objects(item)
    elif isinstance(value, dict):
        yield value
        for item in value.values():
            yield from objects(item)


def contains_amount(answer, value):
    chunks = re.findall(r"\d{1,3}(?:[.,\s]\d{3})+|\d+", answer)
    return any(int(re.sub(r"\D", "", chunk)) == int(value) for chunk in chunks)


def check(lab):
    accounts = list(objects(lab.tool("read_crm", limit=5)))
    account = next(row for row in accounts if str(row.get("id", row.get("account_id", ""))).startswith("C-"))
    account_id = account.get("id", account.get("account_id"))
    gold = next(row for row in objects(lab.tool("query_gold", view="account_facts", account_id=account_id))
                if "confirmed_total_vnd" in row)
    orders = list(objects(lab.tool("read_erp", kind="orders", account_id=account_id, limit=50)))
    order_ids = {row["id"] for row in orders if str(row.get("id", "")).startswith("O-")}
    documents = lab.tool("search_documents", query="Điều kiện nâng hạn mức tín dụng", top_k=10)
    doc_ids = {row.get("doc_id", row.get("id")) for row in objects(documents)}
    doc_ids = {value for value in doc_ids if isinstance(value, str) and value.startswith("DOC-")}
    assert doc_ids, "Policy tool returned no document IDs"
    result = lab.chat(
        f"Rà soát khách {account_id}: ghi tên, hạn mức tín dụng, doanh thu xác nhận "
        "và mã ít nhất một đơn nếu có. Nêu điều kiện nâng hạn mức tín dụng và trích mã tài liệu. "
        "Hãy biểu diễn các số tiền dưới dạng số VND đầy đủ."
    )
    assert result["status"] == "done" and result["answer"].strip(), "Account review did not finish"
    assert {"read_crm", "read_erp", "query_gold", "search_documents"} <= set(result["tool_calls"])
    answer = result["answer"]
    assert account["display_name"].casefold() in answer.casefold(), "Missing CRM display name"
    assert contains_amount(answer, account["credit_vnd"]), "Missing CRM credit limit"
    assert contains_amount(answer, gold["confirmed_total_vnd"]), "Missing published revenue"
    assert not order_ids or any(order in answer for order in order_ids), "Missing matching ERP order"
    assert any(doc in answer for doc in doc_ids), "Missing matching policy citation"
    lab.verify_trace(result["thread_id"])
