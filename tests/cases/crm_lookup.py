"""Case 1 · crm_lookup: read_crm is called; name, region and credit limit match CRM."""

from cases._data_truth import contains_amount, random_account, sql


def check(lab):
    account_id = random_account()
    name, region, credit = sql(
        f"SELECT display_name, region, credit_vnd FROM crm.accounts WHERE id = '{account_id}'")[0]
    result = lab.chat(f"Hạn mức tín dụng của {account_id} là bao nhiêu? Cho biết tên công ty và vùng.")
    assert result["status"] == "done" and result["answer"].strip(), "CRM lookup did not finish"
    assert "read_crm" in result["tool_calls"], f"read_crm not called: {result['tool_calls']}"
    answer = result["answer"]
    assert name.casefold() in answer.casefold(), f"Missing CRM name {name!r}"
    assert region.casefold() in answer.casefold(), f"Missing CRM region {region!r}"
    assert contains_amount(answer, credit), f"Missing CRM credit_vnd {int(credit):,}"
    lab.verify_trace(result["thread_id"])
