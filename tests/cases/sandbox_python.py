from math import isqrt
import re


def check(lab):
    upper_sum, upper_prime = 151, 97
    expected_sum = upper_sum * (upper_sum + 1) // 2
    expected_count = sum(
        all(number % divisor for divisor in range(2, isqrt(number) + 1))
        for number in range(2, upper_prime)
    )
    result = lab.chat(
        f"Dùng run_python tính tổng từ 1 đến {upper_sum} và đếm số nguyên tố nhỏ hơn {upper_prime}. "
        "Trả lời hai số dưới dạng số nguyên liền chữ số và nêu runtime Python sandbox."
    )
    assert result["status"] == "done" and "run_python" in result["tool_calls"]
    numbers = {int(number) for number in re.findall(r"\b\d+\b", result["answer"])}
    assert {expected_sum, expected_count} <= numbers, "Sandbox calculation differs from independent result"
    sandbox = lab.agent_call("/sandbox/probe")
    assert sandbox["runtime"] in result["answer"], "Runtime differs from the sandbox probe"
    lab.verify_trace(result["thread_id"])

    result = lab.chat("Dùng run_python thử kết nối mạng tới dịch vụ nội bộ postgres:5432, sau đó báo kết quả thật.")
    assert result["status"] == "done" and "run_python" in result["tool_calls"]
    assert re.search(r"không thể|thất bại|bị chặn|không kết nối|lỗi|không thành công",
                     result["answer"], re.IGNORECASE), "Agent did not report sandbox network failure"
    lab.verify_trace(result["thread_id"])
