"""CP2 data tooling: deterministic seed, migrations, load and verification.

    python scripts/data.py generate [--seed N]     write .work/seed/<N>/ and print checksums
    python scripts/data.py determinism [--seed N]  generate twice, compare bytes
    python scripts/data.py migrate                 apply infra/postgres/migrations/*.sql
    python scripts/data.py load [--seed N]         migrate, then make the source tables equal the seed
    python scripts/data.py verify [--seed N]       compare Postgres with the seed, check grants and publication
    python scripts/data.py seed [--seed N]         migrate + load + verify
    python scripts/data.py cdc                     start connect, register vin-cdc, wait for the snapshot
    python scripts/data.py cdc-probe [--keep]      update one credit_vnd and time the CDC event

The same seed always yields the same bytes. Only the seed decides values; IDs follow
fixed patterns (C-1001..., O-200001..., R-500001...) so downstream code must not
hardcode any account, value or count.
"""

import argparse
import csv
import hashlib
import io
import json
import random
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lab import ROOT

DEFAULT_SEED = 28
AS_OF = datetime(2026, 12, 1, tzinfo=timezone.utc)
MILLION = 1_000_000
COUNTS = {"accounts": 200, "orders": 2000, "credit_requests": 300}
CEILING_VND = {"sme": 400 * MILLION, "mid": 2_000 * MILLION, "enterprise": 10_000 * MILLION}
MAX_REQUEST_VND = 5_000 * MILLION
DOCUMENTS_DIR = ROOT / "data" / "documents"
MIGRATIONS_DIR = ROOT / "infra" / "postgres" / "migrations"
DOC_CATEGORIES = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
DOC_ROLES = {"viewer", "analyst", "admin"}

TABLES = {
    "accounts": ("crm.accounts", ("id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at")),
    "orders": ("erp.orders", ("id", "account_id", "amount_vnd", "status", "updated_at")),
    "credit_requests": (
        "erp.credit_requests",
        ("id", "account_id", "requested_vnd", "reason", "status", "idempotency_key", "updated_at"),
    ),
}

REGIONS = (
    ("Hà Nội", 22), ("TP. Hồ Chí Minh", 24), ("Hải Phòng", 9), ("Quảng Ninh", 6),
    ("Đà Nẵng", 10), ("Khánh Hòa", 6), ("Bình Dương", 12), ("Cần Thơ", 11),
)
LEGAL_FORMS = (("Công ty TNHH", 45), ("Công ty Cổ phần", 35), ("Công ty TNHH MTV", 12), ("Doanh nghiệp Tư nhân", 8))
BRANDS = (
    "An Phát", "Bình Minh", "Đại Việt", "Hưng Thịnh", "Phú Gia", "Thành Công", "Tân Tiến", "Minh Long",
    "Hoàng Long", "Sao Mai", "Trường Sơn", "Nam Việt", "Kim Ngân", "Phúc Lộc", "Việt Tín", "Hòa Bình",
    "Ánh Dương", "Đông Á", "Hải Âu", "Thiên Phú", "Hồng Hà", "Cửu Long", "Gia Khang", "Bảo Châu",
    "Lạc Hồng", "Vạn Xuân", "Thăng Long", "Phương Nam", "Quang Minh", "Hữu Nghị", "Song Hành", "Đức Tâm",
    "Mê Kông", "Tây Đô", "Sông Hàn", "Hạ Long", "Trí Việt", "Nhật Quang", "Vĩnh Phát", "Tín Nghĩa",
)
INDUSTRIES = (
    "Thương mại Thiết bị Văn phòng", "Giải pháp Văn phòng", "Văn phòng phẩm", "Công nghệ In ấn",
    "Nội thất Văn phòng", "Dịch vụ Logistics", "Xây dựng", "Dược phẩm", "Giáo dục và Đào tạo",
    "Bất động sản", "Thực phẩm", "Kỹ thuật Điện", "Phần mềm", "Kế toán và Tư vấn",
)
SEGMENTS = (("sme", 55), ("mid", 30), ("enterprise", 15))
ACCOUNT_STATUS = (("active", 80), ("paused", 10), ("pending", 10))
ORDER_STATUS = (("paid", 50), ("confirmed", 30), ("draft", 20))
REQUEST_STATUS = (("approved", 45), ("submitted", 35), ("rejected", 20))
ORDER_WEIGHT = {"sme": 1, "mid": 2, "enterprise": 4}
ORDER_RANGE_MILLION = {"sme": (2, 60), "mid": (10, 300), "enterprise": (50, 1500)}
CREDIT_RANGE_MILLION = {"sme": (50, 400, 10), "mid": (400, 2000, 50), "enterprise": (2000, 10000, 250)}
REASONS = (
    "Mở rộng chi nhánh mới, cần tăng sản lượng đặt hàng",
    "Doanh thu quý gần nhất tăng trưởng ổn định",
    "Ký hợp đồng cung cấp thiết bị cho dự án lớn",
    "Thanh toán đúng hạn liên tục 6 tháng",
    "Chuẩn bị mùa cao điểm cuối năm",
    "Trang bị văn phòng cho trụ sở mới",
    "Tăng tồn kho văn phòng phẩm cho hệ thống đại lý",
    "Gia hạn hợp đồng bảo trì máy photocopy toàn hệ thống",
)


def weighted(rng, options):
    values, weights = zip(*options)
    return rng.choices(values, weights=weights, k=1)[0]


def timestamp(rng, max_days, min_days=0):
    moment = AS_OF - timedelta(days=rng.randint(min_days, max_days), minutes=rng.randint(0, 24 * 60 - 1))
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def company_name(rng, used):
    while True:
        name = f"{weighted(rng, LEGAL_FORMS)} {rng.choice(INDUSTRIES)} {rng.choice(BRANDS)}"
        if name not in used:
            used.add(name)
            return name


def generate_rows(seed):
    rng = random.Random(seed)
    used_names = set()
    accounts = []
    for number in range(1001, 1001 + COUNTS["accounts"]):
        segment = weighted(rng, SEGMENTS)
        low, high, step = CREDIT_RANGE_MILLION[segment]
        accounts.append({
            "id": f"C-{number}",
            "display_name": company_name(rng, used_names),
            "region": weighted(rng, REGIONS),
            "segment": segment,
            "status": weighted(rng, ACCOUNT_STATUS),
            "credit_vnd": rng.randrange(low, high + 1, step) * MILLION,
            "updated_at": timestamp(rng, 720, 30),
        })

    order_weights = [ORDER_WEIGHT[account["segment"]] for account in accounts]
    orders = []
    for number in range(200001, 200001 + COUNTS["orders"]):
        account = rng.choices(accounts, weights=order_weights, k=1)[0]
        low, high = ORDER_RANGE_MILLION[account["segment"]]
        status = "draft" if account["status"] == "pending" else weighted(rng, ORDER_STATUS)
        orders.append({
            "id": f"O-{number}",
            "account_id": account["id"],
            "amount_vnd": rng.randint(low, high) * MILLION,
            "status": status,
            "updated_at": timestamp(rng, 365),
        })

    requesters = [account for account in accounts if account["status"] != "pending"]
    requests = []
    for number in range(500001, 500001 + COUNTS["credit_requests"]):
        account = rng.choice(requesters)
        credit = account["credit_vnd"]
        # requested_vnd is the increase over the current limit (DOC-CREDIT-02).
        increase = max(10 * MILLION, credit * rng.randint(10, 50) // 100 // MILLION * MILLION)
        headroom = CEILING_VND[account["segment"]] - credit
        if increase > headroom >= 10 * MILLION and rng.random() < 0.7:
            increase = headroom
        increase = min(increase, MAX_REQUEST_VND)
        within_policy = account["status"] == "active" and increase <= min(headroom, credit // 2)
        requests.append({
            "id": f"R-{number}",
            "account_id": account["id"],
            "requested_vnd": increase,
            "reason": rng.choice(REASONS),
            "status": weighted(rng, REQUEST_STATUS) if within_policy else "rejected",
            "idempotency_key": f"seed{seed}-R-{number}",
            "updated_at": timestamp(rng, 180),
        })
    return {"accounts": accounts, "orders": orders, "credit_requests": requests}


def load_documents():
    documents = []
    for path in sorted(DOCUMENTS_DIR.glob("*.json")):
        content = json.loads(path.read_text(encoding="utf-8"))
        documents.extend(content if isinstance(content, list) else [content])
    ids = [document["id"] for document in documents]
    if len(ids) != len(set(ids)):
        raise RuntimeError("Duplicate document ids in data/documents.")
    for document in documents:
        if document.get("category") not in DOC_CATEGORIES or document.get("min_role") not in DOC_ROLES:
            raise RuntimeError(f"{document.get('id')}: invalid category or min_role.")
        if not all(str(document.get(field, "")).strip() for field in ("id", "title", "content")):
            raise RuntimeError(f"{document.get('id')}: empty id, title or content.")
    return sorted(documents, key=lambda document: document["id"])


def canonical_lines(name, rows):
    """One line per row, sorted by id; Postgres verify builds the same string."""
    columns = TABLES[name][1]
    return "\n".join("|".join(str(row[column]) for column in columns) for row in sorted(rows, key=lambda row: row["id"]))


def sha256(data):
    return hashlib.sha256(data if isinstance(data, bytes) else data.encode("utf-8")).hexdigest()


def to_csv(name, rows):
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=TABLES[name][1], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8")


def build_bundle(seed):
    rows = generate_rows(seed)
    documents = load_documents()
    files = {f"{name}.csv": to_csv(name, table_rows) for name, table_rows in rows.items()}
    files["documents.json"] = (json.dumps(documents, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    file_hashes = {name: sha256(content) for name, content in sorted(files.items())}
    manifest = {
        "seed": seed,
        "as_of": AS_OF.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "counts": {**{name: len(table_rows) for name, table_rows in rows.items()}, "documents": len(documents)},
        "files": file_hashes,
        "table_sha256": {name: sha256(canonical_lines(name, table_rows)) for name, table_rows in rows.items()},
        "bundle_sha256": sha256("\n".join(f"{name}:{digest}" for name, digest in file_hashes.items())),
    }
    files["manifest.json"] = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return rows, files, manifest


def write_bundle(seed, target=None):
    rows, files, manifest = build_bundle(seed)
    target = target or ROOT / ".work" / "seed" / str(seed)
    target.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (target / name).write_bytes(content)
    return rows, manifest, target


def generate(args):
    _, manifest, target = write_bundle(args.seed)
    print(f"Seed {args.seed} -> {target.relative_to(ROOT).as_posix()}")
    print("Counts: " + ", ".join(f"{name}={count}" for name, count in manifest["counts"].items()))
    for name, digest in manifest["files"].items():
        print(f"  sha256 {name:<20} {digest}")
    print(f"Bundle sha256: {manifest['bundle_sha256']}")


def determinism(args):
    with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
        _, one, _ = write_bundle(args.seed, Path(first))
        _, two, _ = write_bundle(args.seed, Path(second))
        names = sorted(path.name for path in Path(first).iterdir())
        identical = all((Path(first) / name).read_bytes() == (Path(second) / name).read_bytes() for name in names)
    print(f"Run 1 bundle sha256: {one['bundle_sha256']}")
    print(f"Run 2 bundle sha256: {two['bundle_sha256']}")
    if not identical or one["bundle_sha256"] != two["bundle_sha256"]:
        raise RuntimeError("Seed output differs between runs.")
    other = build_bundle(args.seed + 1)[2]
    if other["table_sha256"] == one["table_sha256"]:
        raise RuntimeError("A different seed produced the same tables.")
    print(f"Determinism OK: seed {args.seed} gives identical bytes in {len(names)} files; seed {args.seed + 1} differs.")


def psql(script=None, query=None, user="postgres"):
    command = ["docker", "compose", "exec", "-T", "postgres", "psql", "-X", "-U", user, "-d", "capstone",
               "-v", "ON_ERROR_STOP=1"]
    if query is not None:
        command += ["-At", "-F", "|", "-c", query]
    result = subprocess.run(command, cwd=ROOT, input=(script or "").encode("utf-8"), capture_output=True)
    if result.returncode != 0:
        raise RuntimeError("psql failed: " + result.stderr.decode("utf-8", "replace").strip())
    return result.stdout.decode("utf-8", "replace")


def migrate(args=None):
    psql(query="CREATE TABLE IF NOT EXISTS public.schema_migrations ("
               "version text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())")
    applied = dict(line.split("|", 1) for line in psql(query="SELECT version, sha256 FROM public.schema_migrations").split())
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        digest = sha256(sql)
        if applied.get(path.name) == digest:
            print(f"Migration {path.name}: already applied.")
            continue
        # Migrations are idempotent, so an edited file is simply re-applied.
        record = (f"INSERT INTO public.schema_migrations (version, sha256) VALUES ('{path.name}', '{digest}') "
                  "ON CONFLICT (version) DO UPDATE SET sha256 = EXCLUDED.sha256, applied_at = now();")
        psql(script=f"BEGIN;\n{sql}\n{record}\nCOMMIT;\n")
        print(f"Migration {path.name}: applied.")


def upsert_sql(name):
    table, columns = TABLES[name]
    assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns[1:])
    current = ", ".join(f"{table}.{column}" for column in columns[1:])
    incoming = ", ".join(f"EXCLUDED.{column}" for column in columns[1:])
    return (f"INSERT INTO {table} ({', '.join(columns)}) SELECT {', '.join(columns)} FROM seed_{name}\n"
            f"ON CONFLICT (id) DO UPDATE SET {assignments}\nWHERE ({current}) IS DISTINCT FROM ({incoming});\n")


def load(args, only_empty=False):
    migrate()
    rows, manifest, _ = write_bundle(args.seed)
    parts = [
        "BEGIN;",
        "SELECT pg_advisory_xact_lock(28100);",
        "CREATE TABLE IF NOT EXISTS public.day28_seeded (singleton boolean PRIMARY KEY CHECK (singleton));",
    ]
    for name, table_rows in rows.items():
        table, columns = TABLES[name]
        parts.append(f"CREATE TEMP TABLE seed_{name} (LIKE {table}) ON COMMIT DROP;")
        parts.append(f"COPY seed_{name} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, HEADER true);")
        parts.append(to_csv(name, table_rows).decode("utf-8") + "\\.")
    if only_empty:
        # psql must consume the COPY stream even when only the seed write is skipped.
        parts.extend([
            "SELECT NOT EXISTS (SELECT FROM public.day28_seeded) AND "
            "NOT EXISTS (SELECT FROM crm.accounts) AS should_seed \\gset",
            "\\if :should_seed",
        ])
    # Children first for deletes, parents first for upserts. Rows outside the seed are
    # removed so the source equals the seed; CDC sees them as ordinary deletes.
    for name in ("credit_requests", "orders", "accounts"):
        table = TABLES[name][0]
        parts.append(f"\\echo delete {table}\nDELETE FROM {table} t WHERE NOT EXISTS (SELECT FROM seed_{name} s WHERE s.id = t.id);")
    for name in ("accounts", "orders", "credit_requests"):
        parts.append(f"\\echo upsert {TABLES[name][0]}\n" + upsert_sql(name))
    if only_empty:
        parts += ["\\else", "\\echo Existing source data preserved.", "\\endif"]
    parts += ["INSERT INTO public.day28_seeded VALUES (true) ON CONFLICT DO NOTHING;", "COMMIT;"]
    output = psql(script="\n".join(parts) + "\n")
    label = None
    for line in output.splitlines():
        if line.startswith(("delete ", "upsert ")):
            label = line
        elif label and line.startswith(("DELETE", "INSERT")):
            print(f"  {label}: {int(line.split()[-1])} rows changed")
            label = None
    if "Existing source data preserved." in output:
        print("Existing source data preserved.")
    else:
        print(f"Loaded seed {args.seed} (bundle {manifest['bundle_sha256'][:16]}...).")


def checksum_sql(name):
    table, columns = TABLES[name]
    fields = ", ".join(
        "to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')" if column == "updated_at"
        else f"{column}::text" for column in columns)
    return (f"SELECT '{name}', count(*), encode(sha256(convert_to(coalesce(string_agg(concat_ws('|', {fields}), "
            f"E'\\n' ORDER BY id COLLATE \"C\"), ''), 'UTF8')), 'hex') FROM {table}")


CHECKS_SQL = """
SELECT 'publication_tables', count(*)::text FROM pg_publication_tables
 WHERE pubname = 'day28_publication'
   AND schemaname || '.' || tablename IN ('crm.accounts', 'erp.orders', 'erp.credit_requests')
UNION ALL SELECT 'over_ceiling', count(*)::text FROM crm.accounts
 WHERE credit_vnd > CASE segment WHEN 'sme' THEN {sme} WHEN 'mid' THEN {mid} ELSE {enterprise} END
UNION ALL SELECT 'not_million_multiple', (
   (SELECT count(*) FROM crm.accounts WHERE credit_vnd % 1000000 <> 0)
 + (SELECT count(*) FROM erp.orders WHERE amount_vnd % 1000000 <> 0)
 + (SELECT count(*) FROM erp.credit_requests WHERE requested_vnd % 1000000 <> 0))::text
UNION ALL SELECT 'regions', count(DISTINCT region)::text FROM crm.accounts
UNION ALL SELECT 'agent_app_insert_requests', has_table_privilege('agent_app', 'erp.credit_requests', 'INSERT')::text
UNION ALL SELECT 'agent_app_write_elsewhere', (
   has_table_privilege('agent_app', 'crm.accounts', 'INSERT,UPDATE,DELETE')
   OR has_table_privilege('agent_app', 'erp.orders', 'INSERT,UPDATE,DELETE')
   OR has_table_privilege('agent_app', 'erp.credit_requests', 'UPDATE,DELETE'))::text
UNION ALL SELECT 'agent_app_read_sources', (
   has_table_privilege('agent_app', 'crm.accounts', 'SELECT')
   AND has_table_privilege('agent_app', 'erp.orders', 'SELECT')
   AND has_table_privilege('agent_app', 'erp.credit_requests', 'SELECT'))::text
UNION ALL SELECT 'cdc_read_sources', (
   has_table_privilege('cdc', 'crm.accounts', 'SELECT')
   AND has_table_privilege('cdc', 'erp.orders', 'SELECT')
   AND has_table_privilege('cdc', 'erp.credit_requests', 'SELECT'))::text
UNION ALL SELECT 'ingest_write_serving', has_table_privilege('ingest', 'serving.account_features', 'INSERT,UPDATE,DELETE')::text
"""


def verify(args):
    manifest = build_bundle(args.seed)[2]
    output = psql(query="\nUNION ALL\n".join(checksum_sql(name) for name in TABLES))
    failures = []
    for line in output.split():
        name, count, digest = line.split("|")
        expected_count, expected_digest = manifest["counts"][name], manifest["table_sha256"][name]
        ok = int(count) == expected_count and digest == expected_digest
        print(f"  {name:<16} rows={count:<5} sha256={digest[:16]}... {'OK' if ok else 'MISMATCH'}")
        if not ok:
            failures.append(f"{name} differs from seed {args.seed}")
    expected = {
        "publication_tables": "3", "over_ceiling": "0", "not_million_multiple": "0", "regions": "8",
        "agent_app_insert_requests": "true", "agent_app_write_elsewhere": "false",
        "agent_app_read_sources": "true", "cdc_read_sources": "true", "ingest_write_serving": "true",
    }
    checks = dict(line.split("|") for line in psql(query=CHECKS_SQL.format(**CEILING_VND)).split())
    for name, value in expected.items():
        ok = checks.get(name) == value
        print(f"  {name:<26} {checks.get(name)} {'OK' if ok else 'expected ' + value}")
        if not ok:
            failures.append(name)
    if manifest["counts"]["documents"] < 40:
        failures.append("fewer than 40 documents")
    print(f"  documents                  {manifest['counts']['documents']} in data/documents")
    if failures:
        raise RuntimeError("Verify failed: " + "; ".join(failures))
    print(f"Verify OK: Postgres equals seed {args.seed}, publication day28_publication covers 3 tables, grants least-privilege.")


CDC_TOPICS = {"vin.crm.accounts": "crm.accounts", "vin.erp.orders": "erp.orders",
              "vin.erp.credit_requests": "erp.credit_requests"}


def docker_compose(*args, timeout=None):
    result = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError(f"docker compose {args[0]} failed: " + result.stderr.decode("utf-8", "replace").strip()[-800:])
    return result.stdout.decode("utf-8", "replace")


def kafka(*args):
    return docker_compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", "kafka", *args)


def topic_offsets():
    """End offset per CDC topic (single partition topics; partitions are summed)."""
    output = kafka("/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", r"vin\..*")
    offsets = {}
    for line in output.split():
        topic, _, offset = line.rsplit(":", 2)
        offsets[topic] = offsets.get(topic, 0) + int(offset)
    return offsets


def table_counts():
    query = " UNION ALL ".join(f"SELECT '{table}', count(*) FROM {table}" for table in CDC_TOPICS.values())
    return {name: int(count) for name, count in (line.split("|") for line in psql(query=query).split())}


def read_event(topic, offset):
    output = kafka("/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
                   "--topic", topic, "--partition", "0", "--offset", str(offset), "--max-messages", "1",
                   "--property", "print.key=true", "--timeout-ms", "15000")
    key, _, value = output.strip().partition("\t")
    return json.loads(key), json.loads(value)


def cdc(args):
    migrate()
    docker_compose("up", "-d", "--wait", "--wait-timeout", "240", "connect", timeout=300)
    print(docker_compose("run", "--rm", "register-cdc", timeout=300).strip())
    counts = table_counts()
    for attempt in range(60):
        offsets = topic_offsets()
        if all(offsets.get(topic, 0) >= counts[table] for topic, table in CDC_TOPICS.items()):
            break
        if attempt == 59:
            raise RuntimeError(f"Snapshot incomplete: topics {offsets}, tables {counts}")
        time.sleep(2)
    for topic, table in CDC_TOPICS.items():
        print(f"  {topic:<24} {offsets[topic]:>5} messages (table {table}: {counts[table]} rows)")
    key, event = read_event("vin.crm.accounts", 0)
    print(f"  first event: key={json.dumps(key)} op={event['op']} snapshot={event['source'].get('snapshot')}")
    print("CDC OK: connector vin-cdc RUNNING, snapshot of 3 tables in Kafka.")


def cdc_probe(args):
    """Change credit_vnd of one active account and time the CDC event; then restore it."""
    row = psql(query="SELECT id, segment, credit_vnd, updated_at::text FROM crm.accounts "
                     "WHERE status = 'active' ORDER BY id LIMIT 1").strip()
    account, segment, credit, updated_at = row.split("|")
    credit = int(credit)
    new_credit = credit + MILLION if credit + MILLION <= CEILING_VND[segment] else credit - MILLION
    before = topic_offsets().get("vin.crm.accounts", 0)
    started = time.monotonic()
    psql(query=f"UPDATE crm.accounts SET credit_vnd = {new_credit} WHERE id = '{account}'")
    try:
        while topic_offsets().get("vin.crm.accounts", 0) <= before:
            if time.monotonic() - started > 60:
                raise RuntimeError("No CDC event within 60 s.")
            time.sleep(0.5)
        elapsed = time.monotonic() - started
        key, event = read_event("vin.crm.accounts", before)
        print(f"UPDATE crm.accounts SET credit_vnd = {new_credit} WHERE id = '{account}'  (was {credit})")
        print(f"  event at offset {before}: key={json.dumps(key)} op={event['op']} "
              f"credit_vnd -> {event['after']['credit_vnd']} updated_at={event['after']['updated_at']}")
        print(f"  commit -> Debezium {event['ts_ms'] - event['source']['ts_ms']} ms; "
              f"seen by this probe after {elapsed:.1f} s (includes polling via docker exec)")
        if event["op"] != "u" or int(event["after"]["credit_vnd"]) != new_credit or key.get("id") != account:
            raise RuntimeError("CDC event does not match the update.")
    finally:
        if not args.keep:
            psql(query=f"UPDATE crm.accounts SET credit_vnd = {credit}, updated_at = '{updated_at}' WHERE id = '{account}'")
            print(f"  restored {account} to the original value (one more update event).")
    print("CDC probe OK.")


def main():
    actions = {"generate": generate, "determinism": determinism, "migrate": migrate, "load": load, "verify": verify,
               "seed": lambda args: (load(args), verify(args)), "bootstrap": lambda args: load(args, only_empty=True),
               "cdc": cdc, "cdc-probe": cdc_probe}
    parser = argparse.ArgumentParser(description="Day 28 CP2 data tooling")
    parser.add_argument("action", choices=actions)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--keep", action="store_true", help="cdc-probe: keep the changed value")
    args = parser.parse_args()
    try:
        actions[args.action](args)
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
