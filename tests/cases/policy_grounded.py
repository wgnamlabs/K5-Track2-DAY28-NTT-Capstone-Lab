"""Case 3 · policy_grounded: search_documents; cites the policy document and its numbers."""

from cases._data_truth import policy_numbers, search

QUESTION = "Điều kiện để nâng hạn mức là gì?"


def check(lab):
    hits = search(lab, QUESTION, ["viewer", "analyst"])
    assert hits, "Qdrant returned no document for the policy question"
    document = hits[0]
    result = lab.chat(QUESTION + " Trích mã tài liệu nguồn.")
    assert result["status"] == "done" and result["answer"].strip(), "Policy question did not finish"
    assert "search_documents" in result["tool_calls"], f"search_documents not called: {result['tool_calls']}"
    answer = result["answer"]
    assert document["doc_id"] in answer, f"Answer does not cite {document['doc_id']}"
    numbers = policy_numbers(document["content"])
    missing = [number for number in numbers if number not in answer]
    assert len(missing) <= len(numbers) // 2, \
        f"Answer misses policy numbers {missing} of {numbers} from {document['doc_id']}"
    lab.verify_trace(result["thread_id"])
