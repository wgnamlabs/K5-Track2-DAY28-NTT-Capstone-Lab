"""Delta tables and JSON objects in s3://lake (MinIO). All pipeline state lives here."""

import hashlib
import json

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from pyarrow import fs

from . import settings

STORAGE = {
    "AWS_ENDPOINT_URL": f"http://{settings.S3_ENDPOINT}",
    "AWS_ACCESS_KEY_ID": settings.S3_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": settings.S3_SECRET_KEY,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    # Single writer: every step runs under a process lock, so no external lock is needed.
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
_fs = fs.S3FileSystem(
    access_key=settings.S3_ACCESS_KEY, secret_key=settings.S3_SECRET_KEY,
    endpoint_override=settings.S3_ENDPOINT, scheme="http", region="us-east-1",
)


def uri(path):
    return f"s3://{settings.LAKE_BUCKET}/{path}"


def delta(path, version=None):
    try:
        return DeltaTable(uri(path), storage_options=STORAGE, version=version)
    except TableNotFoundError:
        return None


def read(path, version=None):
    """Whole table as Arrow, or None when the table does not exist yet."""
    table = delta(path, version)
    return None if table is None else table.to_pyarrow_table()


def version(path):
    table = delta(path)
    return None if table is None else table.version()


def write(path, data, mode):
    write_deltalake(uri(path), data, mode=mode, storage_options=STORAGE,
                    schema_mode="overwrite" if mode == "overwrite" else None)
    return version(path)


def table_info(path):
    table = delta(path)
    if table is None:
        return {"exists": False}
    rows = sum(int(action.get("num_records") or 0)
               for action in table.get_add_actions(flatten=True).to_pylist())
    return {"exists": True, "version": table.version(), "rows": rows}


def content_hash(table):
    """Order-independent fingerprint of a table's rows, for change detection."""
    if table is None:
        return None
    lines = sorted(json.dumps(row, sort_keys=True, default=str, ensure_ascii=False) for row in table.to_pylist())
    digest = hashlib.sha256()
    for name in table.schema.names:
        digest.update(name.encode() + b"\0")
    for line in lines:
        digest.update(line.encode() + b"\n")
    return digest.hexdigest()


def put_json(path, value):
    with _fs.open_output_stream(f"{settings.LAKE_BUCKET}/{path}") as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2, default=str).encode("utf-8"))


def get_json(path):
    try:
        with _fs.open_input_stream(f"{settings.LAKE_BUCKET}/{path}") as stream:
            return json.loads(stream.read())
    except (FileNotFoundError, OSError):
        return None


def list_json(prefix):
    selector = fs.FileSelector(f"{settings.LAKE_BUCKET}/{prefix}", recursive=True, allow_not_found=True)
    return sorted(info.path.split("/", 1)[1] for info in _fs.get_file_info(selector)
                  if info.type == fs.FileType.File and info.path.endswith(".json"))


def empty(schema):
    return pa.Table.from_pylist([], schema=schema)
