"""CP3 self-checks from guides/PHASES.md against the running stack.

    python tests/data/check_cp3.py [--only update,contract,delete,replay,search,lineage] [--no-restore]

1. update   : change credit_vnd -> gold_version increases and GET /facts/<id> changes
2. contract : credit_vnd over the segment ceiling -> contract_check failed, silver_to_gold
              upstream_failed, Gold unchanged, quarantine grows; fix -> Gold published again
3. delete   : a new account appears in Gold, then disappears after DELETE
4. replay   : bronze twice -> no new rows; gold again -> same version
5. search   : "Ai được phê duyệt hạn mức tín dụng?" finds the approval policy; role filter works
6. lineage  : publish COMPLETE events carry rowCount and gold_version

Accounts are chosen at random from Postgres. Only the touched credit values
are restored unless --no-restore is given.
"""

import argparse
import base64
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from data import CEILING_VND, MILLION, psql  # noqa: E402
from lab import ROOT, read_env  # noqa: E402

ENV = read_env(ROOT / ".env")
PIPELINE = "http://127.0.0.1:28116"
AIRFLOW = "http://127.0.0.1:28102/api/v1"
QDRANT = "http://127.0.0.1:28107"
LITELLM = "http://127.0.0.1:28108"
FRESHNESS_TIMEOUT = 240
FAILURES = []
ORIGINAL_CREDITS = {}


def http(method, url, body=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    request = Request(url, data=data, method=method, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urlopen(request, timeout=120) as response:
            return response.status, json.loads(response.read() or b"null")
    except HTTPError as error:
        payload = error.read()
        try:
            return error.code, json.loads(payload)
        except ValueError:
            return error.code, payload.decode("utf-8", "replace")


def pipeline(path, method="GET", body=None, expect=(200, 404, 422)):
    status, payload = http(method, PIPELINE + path, body, {"Authorization": f"Bearer {ENV['PIPELINE_TOKEN']}"})
    if status not in expect:
        raise RuntimeError(f"pipeline {method} {path}: HTTP {status} {str(payload)[:300]}")
    return status, payload


def airflow(path):
    token = base64.b64encode(f"admin:{ENV['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    status, body = http("GET", AIRFLOW + path, headers={"Authorization": f"Basic {token}"})
    if status != 200:
        raise RuntimeError(f"Airflow {path}: HTTP {status} {body}")
    return body


def wait(predicate, what, timeout=FRESHNESS_TIMEOUT):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        value = predicate()
        if value:
            return value, time.monotonic() - started
        time.sleep(3)
    raise TimeoutError(f"timed out after {timeout}s waiting for {what}")


def check(condition, message):
    print(f"    [{'ok' if condition else 'FAIL'}] {message}")
    if not condition:
        FAILURES.append(message)


def gold_version():
    status, body = pipeline("/publication")
    return body["gold_version"] if status == 200 else None


def facts(account_id):
    return pipeline(f"/facts/{account_id}")


def random_account():
    rows = psql(query="SELECT id, segment, credit_vnd FROM crm.accounts WHERE status = 'active'").split()
    account_id, segment, credit = random.choice(rows).split("|")
    return account_id, segment, int(credit)


def set_credit(account_id, value):
    if account_id not in ORIGINAL_CREDITS:
        original = psql(query=f"SELECT credit_vnd, updated_at::text FROM crm.accounts "
                              f"WHERE id = '{account_id}'").strip().split("|")
        ORIGINAL_CREDITS[account_id] = int(original[0]), original[1]
    psql(query=f"UPDATE crm.accounts SET credit_vnd = {value} WHERE id = '{account_id}'")


def wait_published(account_id, credit, after_version):
    def published():
        status, body = facts(account_id)
        return body if status == 200 and body["credit_vnd"] == credit and body["gold_version"] > after_version else None
    return wait(published, f"{account_id} credit_vnd={credit} in a Gold version > {after_version}")


def utc(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


def task_states(run_id):
    body = airflow(f"/dags/day28_lakehouse/dagRuns/{run_id}/taskInstances")
    return {task["task_id"]: task["state"] for task in body["task_instances"]}


def check_update():
    print("1. update -> new gold_version and /facts change")
    account_id, segment, credit = random_account()
    new_credit = credit - 10 * MILLION if credit >= 20 * MILLION else credit + 10 * MILLION
    before = gold_version() or 0
    set_credit(account_id, new_credit)
    body, seconds = wait_published(account_id, new_credit, before)
    check(True, f"{account_id} credit_vnd {credit} -> {new_credit}: gold_version {before} -> {body['gold_version']} "
                f"in {seconds:.0f}s")
    served_version, served_credit = psql(query=f"SELECT gold_version, credit_vnd FROM serving.account_features "
                                               f"WHERE account_id = '{account_id}'").strip().split("|")
    check(int(served_version) == body["gold_version"] and int(served_credit) == new_credit,
          f"serving.account_features has gold_version {served_version}, credit_vnd {served_credit}")


def check_contract():
    print("2. contract -> DAG red at contract_check, Gold unchanged, quarantine; fix -> published")
    account_id, segment, credit = random_account()
    ceiling = CEILING_VND[segment]
    before_version = gold_version()
    _, quarantine_before = pipeline("/tables")
    quarantine_rows = quarantine_before["tables"]["quarantine/contract"].get("rows", 0)
    changed_at = datetime.now(timezone.utc)
    set_credit(account_id, ceiling + MILLION)
    print(f"    {account_id} ({segment}) credit_vnd -> {ceiling + MILLION} (ceiling {ceiling})")

    def failed_run():
        runs = airflow("/dags/day28_lakehouse/dagRuns?order_by=-start_date&limit=10")["dag_runs"]
        for run in runs:
            if run["state"] == "failed" and utc(run["start_date"]) and utc(run["start_date"]) >= changed_at:
                return run
        return None
    run, seconds = wait(failed_run, "a failed day28_lakehouse run")
    states = task_states(run["dag_run_id"])
    check(states.get("contract_check") == "failed", f"run {run['dag_run_id']}: contract_check = {states.get('contract_check')}")
    check(states.get("silver_to_gold") == "upstream_failed", f"silver_to_gold = {states.get('silver_to_gold')}")
    check(states.get("publish") == "upstream_failed", f"publish = {states.get('publish')}")
    check(gold_version() == before_version, f"gold_version still {before_version}")
    status, body = facts(account_id)
    check(status == 200 and body["credit_vnd"] == credit, f"/facts/{account_id} still credit_vnd {credit}")
    _, reports = pipeline("/contracts/latest")
    failed = [item["check"] for item in reports["contract"]["failed"]]
    check("accounts_credit_within_segment_ceiling" in failed, f"contract report failed checks: {failed}")
    _, after = pipeline("/tables")
    check(after["tables"]["quarantine/contract"].get("rows", 0) > quarantine_rows,
          f"quarantine/contract rows {quarantine_rows} -> {after['tables']['quarantine/contract'].get('rows')}")
    fixed = ceiling - MILLION if ceiling - MILLION != credit else ceiling - 2 * MILLION
    set_credit(account_id, fixed)
    body, seconds = wait_published(account_id, fixed, before_version)
    check(True, f"fixed credit_vnd -> {fixed}: Gold published again as version {body['gold_version']} in {seconds:.0f}s")
    latest = airflow("/dags/day28_lakehouse/dagRuns?order_by=-start_date&limit=5")["dag_runs"]
    succeeded = [run for run in latest if run["state"] == "success" and utc(run["start_date"]) >= changed_at]
    check(bool(succeeded), "a later day28_lakehouse run succeeded")


def check_delete():
    print("3. add then delete an account -> appears in, then disappears from Gold")
    next_number = int(psql(query="SELECT max(substr(id, 3)::bigint) + 1 FROM crm.accounts").strip())
    next_order = int(psql(query="SELECT max(substr(id, 3)::bigint) + 1 FROM erp.orders").strip())
    account_id, order_id = f"C-{next_number}", f"O-{next_order}"
    before = gold_version()
    psql(script=f"""BEGIN;
INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd)
VALUES ('{account_id}', 'Công ty TNHH Kiểm thử CDC', 'Đà Nẵng', 'sme', 'active', 100000000);
INSERT INTO erp.orders (id, account_id, amount_vnd, status) VALUES ('{order_id}', '{account_id}', 7000000, 'paid');
COMMIT;""")
    def present():
        status, body = facts(account_id)
        return body if status == 200 else None
    try:
        body, seconds = wait(present, f"{account_id} in Gold")
        check(body["confirmed_orders"] == 1 and body["confirmed_total_vnd"] == 7 * MILLION,
              f"{account_id} in Gold v{body['gold_version']} after {seconds:.0f}s: confirmed_orders=1, total=7000000")
    finally:
        psql(script=f"BEGIN; DELETE FROM erp.orders WHERE id = '{order_id}'; "
                    f"DELETE FROM crm.accounts WHERE id = '{account_id}'; COMMIT;")
    _, seconds = wait(lambda: facts(account_id)[0] == 404, f"{account_id} removed from Gold")
    check(True, f"{account_id} deleted -> /facts 404 at gold_version {gold_version()} after {seconds:.0f}s")
    check(gold_version() > before, "gold_version increased")


def check_replay():
    print("4. replay -> bronze appends nothing, Gold keeps its version")
    wait(lambda: not pipeline("/steps/bronze", "POST", {"airflow_run_id": "cp3-check-settle"})[1].get("changed"),
         "an idle pipeline (everything published)")
    rows_before = pipeline("/tables")[1]["tables"]["bronze/cdc"]["rows"]
    version_before = gold_version()
    results = [pipeline("/steps/bronze", "POST", {"airflow_run_id": f"cp3-replay-{n}"})[1] for n in (1, 2)]
    rows_after = pipeline("/tables")[1]["tables"]["bronze/cdc"]["rows"]
    check(all(r["rows"] == 0 and r["changed"] is False for r in results),
          f"bronze twice: rows={[r['rows'] for r in results]}, changed={[r['changed'] for r in results]}")
    check(rows_before == rows_after, f"bronze/cdc rows {rows_before} -> {rows_after}")
    status, body = pipeline("/steps/gold", "POST", {"airflow_run_id": "cp3-replay-gold"})
    check(status == 200 and body["changed"] is False and body["gold_version"] == version_before,
          f"gold again: changed={body.get('changed')}, gold_version {version_before} -> {body.get('gold_version')}")


def embed(text):
    status, body = http("POST", LITELLM + "/v1/embeddings", {"model": "embed", "input": [text]},
                        {"Authorization": f"Bearer {ENV['LITELLM_MASTER_KEY']}"})
    if status != 200:
        raise RuntimeError(f"LiteLLM embed: HTTP {status} {body}")
    return body["data"][0]["embedding"]


def search(text, roles, limit=3):
    # Points are chunks; group by doc_id in the query so each document appears once.
    body = {"vector": embed(text), "limit": limit, "group_by": "doc_id", "group_size": 1,
            "with_payload": ["doc_id", "title", "min_role"],
            "filter": {"must": [{"key": "min_role", "match": {"any": roles}}]}}
    status, result = http("POST", QDRANT + "/collections/docs/points/search/groups", body,
                          {"api-key": ENV["QDRANT_API_KEY"]})
    if status != 200:
        raise RuntimeError(f"Qdrant search: HTTP {status} {result}")
    hits = [group["hits"][0] for group in result["result"]["groups"]]
    return [(hit["payload"]["doc_id"], round(hit["score"], 3), hit["payload"]["min_role"]) for hit in hits]


def sources_by_title():
    documents = []
    for path in sorted((ROOT / "data" / "documents").glob("*.json")):
        content = json.loads(path.read_text(encoding="utf-8"))
        documents.extend(content if isinstance(content, list) else [content])
    return documents


def check_search():
    print("5. semantic search over Qdrant docs (embed via LiteLLM), role filter in the query")
    _, tables = pipeline("/tables")
    documents = tables.get("documents") or {}
    check(documents.get("documents", 0) >= 40,
          f"collection docs: {documents.get('documents')} documents in {documents.get('points')} chunks")
    hits = search("Ai được phê duyệt hạn mức tín dụng?", ["viewer"])
    print(f"    viewer: {hits}")
    check(hits and hits[0][0].startswith("DOC-CREDIT"), f"top hit {hits[0][0] if hits else None} is a credit policy")
    approval = next((doc for doc in sources_by_title() if "phê duyệt" in doc["title"].casefold()
                     and doc["category"] == "credit"), None)
    if approval:
        check(bool(hits) and hits[0][0] == approval["id"],
              f"top hit is the approval policy {approval['id']} ({approval['title']})")
    restricted = next(doc for doc in sources_by_title() if doc["min_role"] == "analyst")
    viewer_hits = search(restricted["title"], ["viewer"], limit=10)
    analyst_hits = search(restricted["title"], ["viewer", "analyst"], limit=3)
    check(restricted["id"] not in [hit[0] for hit in viewer_hits], f"viewer cannot find {restricted['id']} (min_role analyst)")
    check(restricted["id"] in [hit[0] for hit in analyst_hits], f"analyst finds {restricted['id']}: {analyst_hits}")


def check_lineage():
    print("6. lineage")
    _, body = pipeline("/lineage/events?limit=60")
    publishes = [event for event in body["events"] if event["job"]["name"] == "pipeline.publish"
                 and event["eventType"] == "COMPLETE"]
    check(bool(publishes), f"{len(body['events'])} recent events, {len(publishes)} publish COMPLETE")
    if publishes:
        output = publishes[0]["outputs"][0]
        check(output["facets"]["outputStatistics"]["rowCount"] > 0
              and publishes[0]["run"]["facets"]["day28"].get("gold_version") is not None,
              f"publish COMPLETE: rowCount={output['facets']['outputStatistics']['rowCount']}, "
              f"gold_version={publishes[0]['run']['facets']['day28'].get('gold_version')}")
    failed = [event for event in body["events"] if event["eventType"] == "FAIL"]
    print(f"    recent FAIL events: {len(failed)}")


CHECKS = {"update": check_update, "contract": check_contract, "delete": check_delete,
          "replay": check_replay, "search": check_search, "lineage": check_lineage}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", default=",".join(CHECKS))
    parser.add_argument("--no-restore", action="store_true")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    try:
        wait(lambda: gold_version() is not None, "a first Gold publication")
        for name in args.only.split(","):
            try:
                CHECKS[name]()
            except Exception as error:  # report and continue with the next check
                check(False, f"{name}: {type(error).__name__}: {error}")
    finally:
        if not args.no_restore and ORIGINAL_CREDITS:
            statements = [
                f"UPDATE crm.accounts SET credit_vnd = {credit}, updated_at = '{updated}' WHERE id = '{account}';"
                for account, (credit, updated) in ORIGINAL_CREDITS.items()
            ]
            psql(script="\n".join(["BEGIN;", *statements, "COMMIT;"]))
            print(f"Restored {len(ORIGINAL_CREDITS)} account credit values.")
    print(f"\nCP3 checks: {len(FAILURES)} failed" + ("" if not FAILURES else ": " + "; ".join(FAILURES)))
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
