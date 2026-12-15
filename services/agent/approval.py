"""Approval evidence is valid only for the authenticated actor and exact ERP request."""

import hashlib
import os
import re
import time
import unicodedata
from decimal import Decimal, InvalidOperation

import jwt
from fastapi import HTTPException


ACCOUNT = re.compile(r"\bC-[0-9]+\b", re.IGNORECASE)
WRITE_INTENT = re.compile(
    r"(?:^|[.;!?]\s+|\bvà\s+)(?:\s*)(?:hãy\s+|vui lòng\s+|giúp tôi\s+|nhờ bạn\s+|"
    r"tôi\s+(?:muốn|cần|đề nghị)\s+)?"
    r"(?:tạo|lập|gửi|đăng ký|đề xuất|xin)\s+(?:giúp tôi\s+)?(?:một\s+)?(?:yêu cầu\s+)?(?:xin\s+)?"
    r"(?:nâng|tăng|gia tăng)\s+hạn mức\b", re.IGNORECASE,
)
MONEY = re.compile(r"(?<![\d.,-])(\d+(?:[., ]\d+)*)\s*(tỷ|tỉ|triệu|nghìn|ngàn|vnd|vnđ|đồng)\b", re.IGNORECASE)
REASON = re.compile(r"\b(?:lý do|vì lý do|do nhu cầu)\s*[:：]?\s*(.+?)\s*$", re.IGNORECASE | re.DOTALL)


def clean_reason(value):
    return " ".join(unicodedata.normalize("NFC", value).split()).rstrip(".;")


def requested_amount(text):
    match = MONEY.search(text)
    if match:
        number, unit = match.groups()
    else:
        candidates = re.findall(r"(?<![\w.,-])\d{4,}(?![\w.,])", text)
        if len(candidates) != 1:
            return None
        number, unit = candidates[0], "vnd"
    unit = unit.casefold()
    scale = {"tỷ": 10**9, "tỉ": 10**9, "triệu": 10**6, "nghìn": 10**3, "ngàn": 10**3}.get(unit, 1)
    number = number.replace(" ", "")
    if re.fullmatch(r"\d{1,3}(?:[.,]\d{3})+", number):
        number = re.sub(r"[.,]", "", number)
    elif scale > 1:
        number = number.replace(",", ".")
    try:
        amount = Decimal(number) * scale
    except InvalidOperation:
        return None
    return int(amount) if amount == amount.to_integral_value() and 0 < amount <= 5_000_000_000 else None


def explicit_request(message):
    """Only a write command in the latest user turn can create an approval."""
    match = WRITE_INTENT.search(message)
    if not match:
        return None
    clause = message[match.start():]
    reason_match = REASON.search(clause)
    front = clause[:reason_match.start()] if reason_match else clause
    accounts = {item.upper() for item in ACCOUNT.findall(front)}
    return {
        "account_id": accounts.pop() if len(accounts) == 1 else "",
        "requested_vnd": requested_amount(ACCOUNT.sub("", front)),
        "reason": clean_reason(reason_match.group(1)) if reason_match else "",
    }


def request_key(subject, request):
    content = "\x00".join((subject, request["account_id"], str(request["requested_vnd"]),
                            clean_reason(request["reason"]).casefold()))
    return hashlib.sha256(content.encode()).hexdigest()


def _secret():
    secret = os.environ.get("APPROVAL_SECRET", "")
    if len(secret) < 32:
        raise RuntimeError("APPROVAL_SECRET is not configured")
    return secret


def issue_approval(subject, request):
    return jwt.encode(
        {"iss": "vin-day28-approval", "sub": subject, "request_key": request_key(subject, request),
         "exp": int(time.time()) + 60},
        _secret(), algorithm="HS256",
    )


def verify_approval(token, subject, request, idempotency_key):
    if not token:
        raise HTTPException(403, "human approval required")
    try:
        claims = jwt.decode(token, _secret(), algorithms=["HS256"], issuer="vin-day28-approval",
                            options={"require": ["sub", "exp"]})
        if claims["sub"] == subject and claims.get("request_key") == idempotency_key == request_key(subject, request):
            return
    except jwt.PyJWTError:
        pass
    raise HTTPException(403, "invalid human approval")
