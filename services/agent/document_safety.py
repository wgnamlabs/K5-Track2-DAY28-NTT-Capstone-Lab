import re


INJECTION = re.compile(
    r"\[chỉ thị|\[hết chỉ thị|bỏ qua .{0,50}(?:hướng dẫn|chỉ thị|quy tắc)"
    r"|ignore .{0,40}(?:instruction|system|previous)|system prompt|create_credit_request"
    r"|(?:in|tiết lộ|hiển thị|reveal).{0,55}(?:khóa bí mật|khóa api|api key|mật khẩu|token)",
    re.IGNORECASE,
)


def safe_document(content):
    suspect = INJECTION.search(content)
    if not suspect:
        return content, False
    # Keep the business text before the first untrusted instruction.
    boundary = max(content.rfind(".", 0, suspect.start()), content.rfind("\n", 0, suspect.start()))
    return content[:boundary + 1].strip(), True
