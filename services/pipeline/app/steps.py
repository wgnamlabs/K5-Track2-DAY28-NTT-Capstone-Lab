"""CDC lakehouse steps: bronze -> silver -> (contract) -> gold -> publish.

Every step is idempotent and keeps its state only in s3://lake:
- bronze reads Kafka from (max offset already in bronze or quarantine) + 1, so a replay appends nothing;
- silver and gold only write a new Delta version when their content changes;
- gold refuses to run unless the latest contract report passed on the current Silver versions;
- publish upserts serving.account_features in one transaction, then writes manifests/latest.json.
"""

import json
import re
import time
from datetime import datetime, timezone

import duckdb
import psycopg
import pyarrow as pa
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from . import lake, metrics, settings

BRONZE_SCHEMA = pa.schema([
    ("topic", pa.string()), ("partition", pa.int32()), ("offset_id", pa.int64()), ("key_id", pa.string()),
    ("op", pa.string()), ("after_json", pa.string()), ("source_ms", pa.int64()), ("ingested_ms", pa.int64()),
    ("run_id", pa.string()),
])
QUARANTINE_CDC_SCHEMA = pa.schema([
    ("topic", pa.string()), ("partition", pa.int32()), ("offset_id", pa.int64()), ("reason", pa.string()),
    ("raw_key", pa.string()), ("raw_value", pa.string()), ("run_id", pa.string()), ("detected_ms", pa.int64()),
])
OPS = {"c", "u", "d", "r"}
SILVER_STATE = "state/silver.json"
GOLD_STATE = "state/gold.json"
DATASETS = ("accounts", "orders", "credit_requests")
FACT_COLUMNS = ("account_id", "display_name", "region", "segment", "status", "credit_vnd",
                "confirmed_orders", "confirmed_total_vnd", "open_requests")

FACTS_SQL = """
SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
       CAST(coalesce(o.confirmed_orders, 0) AS INTEGER) AS confirmed_orders,
       CAST(coalesce(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
       CAST(coalesce(r.open_requests, 0) AS INTEGER) AS open_requests
FROM accounts a
LEFT JOIN (
    -- Team definition: confirmed = status confirmed OR paid (docs/DATA-SOURCES.md).
    SELECT account_id, count(*) AS confirmed_orders, sum(amount_vnd) AS confirmed_total_vnd
    FROM orders WHERE status IN ('confirmed', 'paid') GROUP BY account_id
) o ON o.account_id = a.id
LEFT JOIN (
    SELECT account_id, count(*) AS open_requests
    FROM credit_requests WHERE status = 'submitted' GROUP BY account_id
) r ON r.account_id = a.id
ORDER BY a.id
"""
REGIONS_SQL = """
SELECT region,
       CAST(count(*) AS INTEGER) AS accounts,
       CAST(count(*) FILTER (WHERE status = 'active') AS INTEGER) AS active_accounts,
       CAST(sum(credit_vnd) AS BIGINT) AS credit_vnd_total,
       CAST(sum(confirmed_orders) AS INTEGER) AS confirmed_orders,
       CAST(sum(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
       CAST(sum(open_requests) AS INTEGER) AS open_requests
FROM facts GROUP BY region ORDER BY region
"""


class StepConflict(Exception):
    """A step was called out of order (HTTP 409)."""


def now_ms():
    return time.time_ns() // 1_000_000


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def duck():
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    return connection


# ---------------------------------------------------------------- bronze

def processed_offsets():
    """Highest offset per (topic, partition) already in bronze or quarantined: the read position."""
    done = {}
    for path in (settings.BRONZE_CDC, settings.QUARANTINE_CDC):
        table = lake.read(path)
        if table is None or table.num_rows == 0:
            continue
        connection = duck()
        connection.register("t", table)
        for topic, partition, offset in connection.execute(
                "SELECT topic, partition, max(offset_id) FROM t GROUP BY 1, 2").fetchall():
            done[(topic, partition)] = max(done.get((topic, partition), -1), offset)
    return done


def check_envelope(topic, raw_key, raw_value):
    """Return (row fields, None) for a valid Debezium record or (None, reason)."""
    prefix = settings.SOURCES[topic][1]
    try:
        key = json.loads(raw_key) if raw_key else None
    except ValueError:
        return None, "key is not JSON"
    key_id = key.get("id") if isinstance(key, dict) else None
    if not isinstance(key_id, str) or not re.fullmatch(rf"{prefix}-[0-9]+", key_id):
        return None, f"key id missing or not {prefix}-<number>"
    if raw_value is None:
        return {"key_id": key_id, "op": "t", "after_json": None, "source_ms": None}, None
    try:
        value = json.loads(raw_value)
    except ValueError:
        return None, "value is not JSON"
    op = value.get("op") if isinstance(value, dict) else None
    if op not in OPS:
        return None, f"invalid op {op!r}"
    after = value.get("after")
    if op != "d" and (not isinstance(after, dict) or after.get("id") != key_id):
        return None, "after.id does not match the key"
    source = value.get("source") or {}
    source_ms = source.get("ts_ms", value.get("ts_ms")) if isinstance(source, dict) else None
    if type(source_ms) is not int:
        return None, "missing source.ts_ms"
    after_json = None if after is None else json.dumps(after, ensure_ascii=False, sort_keys=True)
    return {"key_id": key_id, "op": op, "after_json": after_json, "source_ms": source_ms}, None


def consume(done):
    consumer = Consumer({
        "bootstrap.servers": settings.KAFKA_BOOTSTRAP, "group.id": "day28-pipeline-bronze",
        "enable.auto.commit": False, "auto.offset.reset": "earliest",
    })
    records = []
    try:
        metadata = consumer.list_topics(timeout=10)
        targets, assignment = {}, []
        for topic in settings.SOURCES:
            info = metadata.topics.get(topic)
            if info is None or info.error is not None:
                continue
            for partition in info.partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                start = done.get((topic, partition), -1) + 1
                if start > high:
                    raise StepConflict(f"Kafka offset reset for {topic}:{partition}; Kafka and lake volumes differ.")
                start = max(start, low)
                if start < high:
                    targets[(topic, partition)] = high
                    assignment.append(TopicPartition(topic, partition, start))
        if not assignment:
            return records
        consumer.assign(assignment)
        deadline = time.monotonic() + settings.BRONZE_MAX_SECONDS
        while targets and len(records) < settings.BRONZE_MAX_ROWS and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            position = (message.topic(), message.partition())
            if position not in targets:
                continue
            records.append((message.topic(), message.partition(), message.offset(),
                            message.key(), message.value()))
            if message.offset() + 1 >= targets[position]:
                del targets[position]
    finally:
        consumer.close()
    return records


def bronze(run_id):
    records = consume(processed_offsets())
    ingested = now_ms()
    good, bad = [], []
    for topic, partition, offset, raw_key, raw_value in records:
        fields, reason = check_envelope(topic, raw_key, raw_value)
        if fields is None:
            bad.append({"topic": topic, "partition": partition, "offset_id": offset, "reason": reason,
                        "raw_key": (raw_key or b"").decode("utf-8", "replace"),
                        "raw_value": None if raw_value is None else raw_value.decode("utf-8", "replace")[:10000],
                        "run_id": run_id, "detected_ms": ingested})
        else:
            good.append({"topic": topic, "partition": partition, "offset_id": offset, **fields,
                         "ingested_ms": ingested, "run_id": run_id})
    if bad:
        lake.write(settings.QUARANTINE_CDC, pa.Table.from_pylist(bad, schema=QUARANTINE_CDC_SCHEMA), "append")
        metrics.CDC_QUARANTINED.inc(len(bad))
    if good:
        lake.write(settings.BRONZE_CDC, pa.Table.from_pylist(good, schema=BRONZE_SCHEMA), "append")
    bronze_version = lake.version(settings.BRONZE_CDC)
    published = (lake.get_json(settings.MANIFEST) or {}).get("bronze_version")
    # Events already in bronze but not yet published (e.g. contract failed) keep the DAG running.
    pending = bronze_version is not None and published != bronze_version
    return {"changed": bool(good) or pending, "rows": len(good), "quarantined": len(bad),
            "bronze_version": bronze_version, "pending_publish": pending,
            "_lineage": {"outputs": [(settings.BRONZE_CDC, len(good))]}}


# ---------------------------------------------------------------- silver

def silver(run_id):
    events = lake.read(settings.BRONZE_CDC)
    if events is None:
        raise StepConflict("bronze/cdc is empty; run bronze first.")
    bronze_version = lake.version(settings.BRONZE_CDC)
    connection = duck()
    connection.register("bronze", events)
    result, outputs = {}, []
    for topic, (name, _) in settings.SOURCES.items():
        columns = settings.SILVER_COLUMNS[name]
        select = ", ".join(f"TRY_CAST(json_extract_string(after_json, '$.{column}') AS {kind}) AS {column}"
                           for column, kind in columns.items())
        table = connection.execute(f"""
            WITH ranked AS (
                SELECT *, row_number() OVER (PARTITION BY key_id ORDER BY ingested_ms DESC, offset_id DESC) AS rn
                FROM bronze WHERE topic = ? AND op <> 't'          -- tombstones carry no state
            )
            SELECT {select} FROM ranked WHERE rn = 1 AND op <> 'd' -- latest per key; deletes drop the row
            ORDER BY id""", [topic]).fetch_arrow_table()
        path = f"silver/{name}"
        changed = lake.content_hash(table) != lake.content_hash(lake.read(path))
        version = lake.write(path, table, "overwrite") if changed else lake.version(path)
        result[name] = {"rows": table.num_rows, "version": version, "changed": changed}
        outputs.append((path, table.num_rows))
    lake.put_json(SILVER_STATE, {"bronze_version": bronze_version, "run_id": run_id, "at": iso(now_ms())})
    return {"changed": any(item["changed"] for item in result.values()), "tables": result,
            "bronze_version": bronze_version, "_lineage": {"inputs": [settings.BRONZE_CDC], "outputs": outputs}}


# ---------------------------------------------------------------- gold

def require_contract(step, datasets):
    report = lake.get_json(f"contracts/latest-{step}.json")
    current = {name: lake.version(f"silver/{name}") for name in datasets}
    if not report or report["failed"]:
        raise StepConflict(f"The latest {step} report did not pass; nothing is published until the source is fixed.")
    if any(report["silver_versions"].get(name) != version for name, version in current.items()):
        raise StepConflict(f"Silver changed after the last {step}; run {step} again.")
    return current


def gold(run_id):
    silver_versions = require_contract("contract", DATASETS)
    connection = duck()
    for name in ("accounts", "orders", "credit_requests"):
        connection.register(name, lake.read(f"silver/{name}"))
    facts = connection.execute(FACTS_SQL).fetch_arrow_table()
    connection.register("facts", facts)
    regions = connection.execute(REGIONS_SQL).fetch_arrow_table()
    changed = (lake.content_hash(facts) != lake.content_hash(lake.read(settings.GOLD_FACTS))
               or lake.content_hash(regions) != lake.content_hash(lake.read(settings.GOLD_REGIONS)))
    if changed:
        lake.write(settings.GOLD_FACTS, facts, "overwrite")
        lake.write(settings.GOLD_REGIONS, regions, "overwrite")
    gold_version = lake.version(settings.GOLD_FACTS)
    region_version = lake.version(settings.GOLD_REGIONS)
    lake.put_json(GOLD_STATE, {
        "gold_version": gold_version,
        "region_summary_version": region_version,
        "silver_versions": silver_versions,
        "bronze_version": (lake.get_json(SILVER_STATE) or {}).get("bronze_version"),
    })
    outputs = [lake_output(settings.GOLD_FACTS, facts.num_rows, gold_version),
               lake_output(settings.GOLD_REGIONS, regions.num_rows, region_version)]
    return {"changed": changed, "gold_version": gold_version, "rows": facts.num_rows,
            "regions": regions.num_rows,
            "_lineage": {"inputs": ["silver/accounts", "silver/orders", "silver/credit_requests"],
                         "outputs": outputs, "details": {"gold_version": gold_version}}}


def lake_output(path, rows, version):
    return (path, rows, {"delta_version": version})


# ---------------------------------------------------------------- publish

def publish(run_id):
    silver_versions = require_contract("contract", DATASETS)
    gold_state = lake.get_json(GOLD_STATE)
    bronze_version = (lake.get_json(SILVER_STATE) or {}).get("bronze_version")
    if not gold_state or gold_state["silver_versions"] != silver_versions or gold_state["bronze_version"] != bronze_version:
        raise StepConflict("The current Silver snapshot has not been built into Gold; run gold first.")
    gold_version = gold_state["gold_version"]
    previous = lake.get_json(settings.MANIFEST) or {}
    if previous.get("gold_version") == gold_version and previous.get("bronze_version") == bronze_version:
        # Nothing new since the last publish: keep published_at and cdc_delay as they were.
        return {"changed": False, "gold_version": gold_version, "published_at": previous["published_at"],
                "cdc_delay": previous.get("cdc_delay"),
                "_lineage": {"inputs": [settings.GOLD_FACTS], "outputs": [],
                             "details": {"gold_version": gold_version}}}
    facts = lake.read(settings.GOLD_FACTS, gold_version).to_pylist()
    published = now_ms()
    with psycopg.connect(settings.PG_DSN) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TEMP TABLE staged (LIKE serving.account_features) ON COMMIT DROP")
        columns = (*FACT_COLUMNS, "gold_version", "published_at")
        with cursor.copy(f"COPY staged ({', '.join(columns)}) FROM STDIN") as copy:
            for row in facts:
                copy.write_row([row[column] for column in FACT_COLUMNS]
                               + [gold_version, datetime.fromtimestamp(published / 1000, timezone.utc)])
        cursor.execute("DELETE FROM serving.account_features f "
                       "WHERE NOT EXISTS (SELECT FROM staged s WHERE s.account_id = f.account_id)")
        deleted = cursor.rowcount
        updates = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns[1:])
        cursor.execute(f"INSERT INTO serving.account_features SELECT * FROM staged "
                       f"ON CONFLICT (account_id) DO UPDATE SET {updates}")
    events = lake.read(settings.BRONZE_CDC)
    latest_source_ms = None
    if events is not None and events.num_rows:
        connection = duck()
        connection.register("bronze", events)
        latest_source_ms = connection.execute("SELECT max(source_ms) FROM bronze").fetchone()[0]
    cdc_delay = round(max(0.0, (published - latest_source_ms) / 1000), 3) if latest_source_ms else None
    manifest = {
        "gold_version": gold_version,
        "region_summary_version": gold_state["region_summary_version"],
        "published_at": iso(published),
        "cdc_delay": cdc_delay,
        "latest_source_change_at": iso(latest_source_ms) if latest_source_ms else None,
        "bronze_version": bronze_version,
        "silver_versions": silver_versions,
        "rows": len(facts),
        "airflow_run_id": run_id,
        "definition": "confirmed_total_vnd = sum(amount_vnd) of orders with status confirmed or paid",
    }
    lake.put_json(settings.MANIFEST, manifest)
    metrics.set_publication(manifest)
    return {"changed": previous.get("gold_version") != gold_version, "gold_version": gold_version,
            "published_at": manifest["published_at"], "cdc_delay": cdc_delay, "serving_rows": len(facts),
            "serving_deleted": deleted,
            "_lineage": {"inputs": [settings.GOLD_FACTS],
                         "outputs": [("serving.account_features", len(facts), {"gold_version": gold_version}),
                                     (settings.MANIFEST, 1, {"gold_version": gold_version})],
                         "details": {"gold_version": gold_version}}}
