"""Policy documents: files -> bronze/documents -> silver/documents -> contract -> Qdrant `docs`."""

import hashlib
import json
import re
from pathlib import Path

import httpx
import pyarrow as pa

from . import lake, settings
from .steps import StepConflict, iso, now_ms, require_contract

BRONZE_SCHEMA = pa.schema([
    ("doc_id", pa.string()), ("revision", pa.string()), ("op", pa.string()), ("doc_json", pa.string()),
    ("seq", pa.int32()), ("ingested_ms", pa.int64()), ("run_id", pa.string()),
])
SILVER_SCHEMA = pa.schema([
    ("id", pa.string()), ("title", pa.string()), ("category", pa.string()), ("min_role", pa.string()),
    ("content", pa.string()), ("revision", pa.string()),
])
COLLECTION = "docs"
STATE = "state/documents-silver.json"
BATCH = 16
# The model was trained on 128-token inputs; ~350-character chunks (title prepended) put the
# right policy first for 8/8 test questions versus 6/8 when embedding whole documents.
CHUNK_CHARS = 350


def source_documents():
    documents = {}
    for path in sorted(Path(settings.DOCUMENTS_DIR).glob("*.json")):
        content = json.loads(path.read_text(encoding="utf-8"))
        for document in content if isinstance(content, list) else [content]:
            if isinstance(document, dict):
                documents[str(document.get("id") or f"<no id in {path.name}>")] = document
    return documents


def revision(document):
    canonical = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def bronze_state():
    """Latest (op, revision, doc_json) per doc_id from the append-only bronze table."""
    table = lake.read(settings.BRONZE_DOCUMENTS)
    state = {}
    if table is not None:
        for row in sorted(table.to_pylist(), key=lambda row: (row["ingested_ms"], row["seq"])):
            state[row["doc_id"]] = row
    return state


def qdrant(method, path, **kwargs):
    response = httpx.request(method, f"{settings.QDRANT_URL}{path}", headers={"api-key": settings.QDRANT_API_KEY},
                             timeout=60, **kwargs)
    if response.status_code == 404 and method == "GET":
        return None
    response.raise_for_status()
    return response.json()


def qdrant_points():
    """doc_id -> (point ids, revision) for the chunks currently in the collection."""
    if qdrant("GET", f"/collections/{COLLECTION}") is None:
        return None
    points, offset = {}, None
    while True:
        body = {"limit": 256, "with_payload": ["doc_id", "revision", "embedding_revision"], "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        result = qdrant("POST", f"/collections/{COLLECTION}/points/scroll", json=body)["result"]
        for point in result["points"]:
            payload = point["payload"]
            ids, revisions = points.setdefault(payload.get("doc_id"), ([], set()))
            ids.append(point["id"])
            revisions.add((payload.get("revision"), payload.get("embedding_revision")))
        offset = result.get("next_page_offset")
        if offset is None:
            return points


def docs_bronze(run_id):
    documents = source_documents()
    state = bronze_state()
    ingested, rows = now_ms(), []
    for doc_id, document in sorted(documents.items()):
        latest = state.get(doc_id)
        digest = revision(document)
        if latest is None or latest["op"] == "delete" or latest["revision"] != digest:
            rows.append({"doc_id": doc_id, "revision": digest, "op": "upsert",
                         "doc_json": json.dumps(document, ensure_ascii=False, sort_keys=True)})
    for doc_id, latest in sorted(state.items()):
        if latest["op"] == "upsert" and doc_id not in documents:
            rows.append({"doc_id": doc_id, "revision": latest["revision"], "op": "delete", "doc_json": None})
    for seq, row in enumerate(rows):
        row.update(seq=seq, ingested_ms=ingested, run_id=run_id)
    if rows:
        lake.write(settings.BRONZE_DOCUMENTS, pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA), "append")
    bronze_version = lake.version(settings.BRONZE_DOCUMENTS)
    embedded = lake.get_json(settings.DOCS_MANIFEST) or {}
    points = qdrant_points()
    live = sum(1 for row in bronze_state().values() if row["op"] == "upsert")
    # Not yet embedded, or Qdrant lost its points (fresh volume): keep the DAG going.
    pending = bronze_version is not None and (embedded.get("bronze_version") != bronze_version
                                              or embedded.get("embedding_revision") != settings.EMBED_REVISION
                                              or points is None or len(points) != live)
    return {"changed": bool(rows) or pending, "rows": len(rows), "documents": len(documents),
            "bronze_version": bronze_version, "pending_embed": pending,
            "_lineage": {"outputs": [(settings.BRONZE_DOCUMENTS, len(rows))]}}


def docs_silver(run_id):
    state = bronze_state()
    if not state:
        raise StepConflict("bronze/documents is empty; run docs_bronze first.")
    rows = []
    for doc_id, latest in sorted(state.items()):
        if latest["op"] != "upsert":
            continue
        document = json.loads(latest["doc_json"])
        rows.append({"id": document.get("id"), "title": document.get("title"), "category": document.get("category"),
                     "min_role": document.get("min_role"), "content": document.get("content"),
                     "revision": latest["revision"]})
    table = pa.Table.from_pylist(rows, schema=SILVER_SCHEMA)
    changed = lake.content_hash(table) != lake.content_hash(lake.read(settings.SILVER_DOCUMENTS))
    version = lake.write(settings.SILVER_DOCUMENTS, table, "overwrite") if changed else lake.version(settings.SILVER_DOCUMENTS)
    lake.put_json(STATE, {"bronze_version": lake.version(settings.BRONZE_DOCUMENTS), "run_id": run_id})
    return {"changed": changed, "rows": len(rows), "version": version,
            "_lineage": {"inputs": [settings.BRONZE_DOCUMENTS], "outputs": [(settings.SILVER_DOCUMENTS, len(rows))]}}


def embed(texts):
    headers = {"Authorization": f"Bearer {settings.LITELLM_API_KEY}"}
    vectors = []
    for start in range(0, len(texts), BATCH):
        response = httpx.post(f"{settings.LITELLM_URL}/v1/embeddings", headers=headers, timeout=120,
                              json={"model": settings.EMBED_MODEL, "input": texts[start:start + BATCH]})
        response.raise_for_status()
        data = sorted(response.json()["data"], key=lambda item: item["index"])
        if len(data) != len(texts[start:start + BATCH]):
            raise RuntimeError("Embedding server returned a different number of vectors than requested")
        for item in data:
            if len(item["embedding"]) != settings.EMBED_DIM:
                raise RuntimeError(f"embed returned {len(item['embedding'])} dimensions, expected {settings.EMBED_DIM}")
            vectors.append(item["embedding"])
    return vectors


def point_id(doc_id, chunk):
    """Deterministic unsigned 60-bit id from the document id and chunk index."""
    return int(hashlib.sha256(f"{doc_id}#{chunk}".encode("utf-8")).hexdigest()[:15], 16)


def chunks(document):
    """Sentence-aligned pieces of about CHUNK_CHARS, each prefixed with the title."""
    pieces, current = [], ""
    for sentence in re.split(r"(?<=[.;:])\s+", document["content"].strip()):
        if current and len(current) + len(sentence) > CHUNK_CHARS:
            pieces.append(current)
            current = sentence
        else:
            current = f"{current} {sentence}".strip()
    pieces.append(current)
    return [f"{document['title']}. {piece}" for piece in pieces]


def ensure_collection():
    if qdrant("GET", f"/collections/{COLLECTION}") is None:
        qdrant("PUT", f"/collections/{COLLECTION}", json={"vectors": {"size": settings.EMBED_DIM, "distance": "Cosine"}})
    for field in ("doc_id", "category", "min_role"):
        qdrant("PUT", f"/collections/{COLLECTION}/index?wait=true", json={"field_name": field, "field_schema": "keyword"})


def docs_embed(run_id):
    require_contract("docs_contract", ("documents",))
    documents = lake.read(settings.SILVER_DOCUMENTS).to_pylist()
    ensure_collection()
    existing = qdrant_points() or {}
    # Re-embed when the revision changed or the chunking differs (e.g. points from an older layout).
    stale, current_ids = [], set()
    for document in documents:
        expected = {point_id(document["id"], index) for index in range(len(chunks(document)))}
        current_ids.update(expected)
        ids, revisions = existing.get(document["id"], ([], set()))
        if set(ids) != expected or revisions != {(document["revision"], settings.EMBED_REVISION)}:
            stale.append(document)
    removed = [pid for pids, _ in existing.values() for pid in pids if pid not in current_ids]
    if stale:
        pieces = [(document, index, text) for document in stale for index, text in enumerate(chunks(document))]
        vectors = embed([text for _, _, text in pieces])
        points = [{"id": point_id(document["id"], index), "vector": vector,
                   "payload": {"doc_id": document["id"], "chunk": index, "chunk_text": text,
                               "embedding_revision": settings.EMBED_REVISION,
                               **{key: document[key] for key in
                                  ("title", "category", "min_role", "content", "revision")}}}
                  for (document, index, text), vector in zip(pieces, vectors)]
        for start in range(0, len(points), 64):
            qdrant("PUT", f"/collections/{COLLECTION}/points?wait=true", json={"points": points[start:start + 64]})
    if removed:
        qdrant("POST", f"/collections/{COLLECTION}/points/delete?wait=true", json={"points": removed})
    count = qdrant("POST", f"/collections/{COLLECTION}/points/count", json={"exact": True})["result"]["count"]
    manifest = {"collection": COLLECTION, "points": count, "documents": len(documents),
                "embedded": len(stale), "deleted_points": len(removed), "chunk_chars": CHUNK_CHARS,
                "embedding_revision": settings.EMBED_REVISION,
                "silver_version": lake.version(settings.SILVER_DOCUMENTS),
                "bronze_version": (lake.get_json(STATE) or {}).get("bronze_version"),
                "embedded_at": iso(now_ms()), "airflow_run_id": run_id}
    lake.put_json(settings.DOCS_MANIFEST, manifest)
    return {"changed": bool(stale or removed), "points": count, "documents": len(documents),
            "embedded": len(stale), "deleted_points": len(removed),
            "_lineage": {"inputs": [settings.SILVER_DOCUMENTS], "outputs": [("qdrant://docs", count)]}}
