"""Stable contract fixtures used until the Data branch provides real tables."""

CRM_ACCOUNTS = [
    {"id": "C-1001", "display_name": "Công ty Minh An", "region": "north", "segment": "sme",
     "status": "active", "credit_vnd": 120_000_000},
    {"id": "C-1002", "display_name": "Thiết bị Đông Nam", "region": "south", "segment": "enterprise",
     "status": "active", "credit_vnd": 4_000_000_000},
]

ERP_ORDERS = [
    {"id": "O-7001", "account_id": "C-1001", "amount_vnd": 125_000_000, "status": "paid"},
]
ERP_CREDIT_REQUESTS: list[dict] = []


def call_fixture_tool(tool: str, args: dict | None = None) -> dict:
    args = args or {}
    if tool == "describe_dataset":
        return {"datasets": ["crm.accounts", "erp.orders"], "source": "fixture"}
    if tool == "read_crm":
        rows = CRM_ACCOUNTS
        account_id = args.get("account_id")
        if account_id:
            rows = [row for row in rows if row["id"] == account_id]
        limit = max(1, min(int(args.get("limit", 50)), 200))
        return {"rows": rows[:limit], "count": min(len(rows), limit), "source": "fixture"}
    if tool == "read_erp":
        kind = args.get("kind", "orders")
        rows = {"orders": ERP_ORDERS, "credit_requests": ERP_CREDIT_REQUESTS}.get(kind)
        if rows is None:
            raise ValueError("kind must be orders or credit_requests")
        account_id = args.get("account_id")
        if account_id:
            rows = [row for row in rows if row["account_id"] == account_id]
        limit = max(1, min(int(args.get("limit", 50)), 200))
        return {"rows": rows[:limit], "count": min(len(rows), limit), "source": "fixture"}
    raise KeyError(tool)
