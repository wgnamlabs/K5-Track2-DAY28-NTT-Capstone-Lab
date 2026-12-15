import os

import httpx

from observability import llm_headers, step


async def complete(messages, tools=None):
    base = os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/")
    payload = {"model": "llm", "messages": messages, "temperature": 0, "max_tokens": 850}
    if tools:
        payload.update(tools=tools, tool_choice="auto")
    if os.getenv("LOCAL_OLLAMA") == "1":
        payload["reasoning_effort"] = "none"
    with step("LiteLLM llm"):
        key = os.environ["LITELLM_API_KEY"]
        async with httpx.AsyncClient(timeout=70) as client:
            response = await client.post(f"{base}/v1/chat/completions", json=payload, headers=llm_headers(key))
            response.raise_for_status()
            return response.json()["choices"][0]["message"]
