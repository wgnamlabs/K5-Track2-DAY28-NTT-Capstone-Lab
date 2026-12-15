import subprocess
import time
from urllib.error import URLError

from cases._data_truth import contains_amount, random_account, sql


def check(lab):
    account = random_account()
    name, credit = sql(f"SELECT display_name, credit_vnd FROM crm.accounts WHERE id = '{account}'")[0]
    first = lab.chat(f"Cho tôi tên và vùng của khách hàng {account}.")
    thread = first["thread_id"]
    assert first["status"] == "done" and name.casefold() in first["answer"].casefold()
    before = lab.agent_call(f"/threads/{thread}")
    assert before["messages"] >= 2 and before["checkpoint_id"]
    lab.agent_call(f"/threads/{thread}", user="viewer", expected=404)

    subprocess.run(["docker", "compose", "restart", "agent-api"], check=True, capture_output=True)
    for attempt in range(30):
        try:
            assert lab.request(lab.agent + "/health")["status"] == "ok"
            break
        except (URLError, ConnectionError, AssertionError):
            if attempt == 29:
                raise
            time.sleep(1)
    saved = lab.agent_call(f"/threads/{thread}")
    assert saved["checkpoint_id"] == before["checkpoint_id"] and saved["messages"] == before["messages"]
    follow_up = lab.chat("Hạn mức của khách hàng đó là bao nhiêu VND?", thread=thread)
    assert follow_up["status"] == "done" and "read_crm" in follow_up["tool_calls"]
    assert name.casefold() in follow_up["answer"].casefold() and contains_amount(follow_up["answer"], credit)
    assert lab.agent_call(f"/threads/{thread}")["messages"] >= before["messages"] + 2
    lab.verify_trace(thread, tools=("read_crm",))
