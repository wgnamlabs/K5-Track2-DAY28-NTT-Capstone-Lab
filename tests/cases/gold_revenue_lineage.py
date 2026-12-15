"""Case 2 · gold_revenue_lineage: query_gold + get_lineage; revenue and gold_version match Gold."""

import re

from cases._data_truth import contains_amount, pipeline, random_account, sql


def check(lab):
    account_id = random_account()
    gold = pipeline(lab, f"/facts/{account_id}")
    version, total = gold["gold_version"], gold["confirmed_total_vnd"]
    # Side checks: serving and the source agree with the published Gold version.
    served = sql(f"SELECT gold_version, confirmed_total_vnd FROM serving.account_features "
                 f"WHERE account_id = '{account_id}'")
    assert served and [int(value) for value in served[0]] == [version, total], \
        f"serving.account_features {served} differs from Gold v{version} {total}"
    source = int(sql(f"SELECT coalesce(sum(amount_vnd), 0) FROM erp.orders WHERE account_id = '{account_id}' "
                     "AND status IN ('confirmed', 'paid')")[0][0])
    assert source == total, f"Source SQL total {source} differs from Gold {total}: publication is stale"

    result = lab.chat(f"Doanh thu xác nhận của {account_id} là bao nhiêu và dữ liệu lấy từ phiên bản Gold nào? "
                      "Hãy ghi số tiền dưới dạng số VND đầy đủ.")
    assert result["status"] == "done" and result["answer"].strip(), "Revenue question did not finish"
    for tool in ("query_gold", "get_lineage"):
        assert tool in result["tool_calls"], f"{tool} not called: {result['tool_calls']}"
    answer = result["answer"]
    assert contains_amount(answer, total), f"Missing confirmed_total_vnd {total:,}"
    assert re.search(rf"(?<!\d){version}(?!\d)", answer), f"Missing gold_version {version}"
    lab.verify_trace(result["thread_id"])
