import os

PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "minio:9000")
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
PG_DSN = (
    f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=capstone "
    f"user=ingest password={os.environ['INGEST_DB_PASSWORD']} connect_timeout=10"
)
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", "")
EMBED_MODEL = os.environ.get("EMBED_MODEL", "embed")
EMBED_REVISION = os.environ.get("EMBED_REVISION", "minilm-fp32")
EMBED_DIM = 384
DOCUMENTS_DIR = os.environ.get("DOCUMENTS_DIR", "/data/documents")
CONTRACT_FILE = os.environ.get("CONTRACT_FILE", "/data/contracts/silver.yaml")
BRONZE_MAX_SECONDS = float(os.environ.get("BRONZE_MAX_SECONDS", "30"))
BRONZE_MAX_ROWS = 10_000

# Source topic -> (Silver table, id prefix). Debezium topic = vin.<schema>.<table>.
SOURCES = {
    "vin.crm.accounts": ("accounts", "C"),
    "vin.erp.orders": ("orders", "O"),
    "vin.erp.credit_requests": ("credit_requests", "R"),
}

# Typed Silver columns parsed from Debezium after_json.
SILVER_COLUMNS = {
    "accounts": {
        "id": "VARCHAR", "display_name": "VARCHAR", "region": "VARCHAR", "segment": "VARCHAR",
        "status": "VARCHAR", "credit_vnd": "BIGINT", "updated_at": "TIMESTAMPTZ",
    },
    "orders": {
        "id": "VARCHAR", "account_id": "VARCHAR", "amount_vnd": "BIGINT", "status": "VARCHAR",
        "updated_at": "TIMESTAMPTZ",
    },
    "credit_requests": {
        "id": "VARCHAR", "account_id": "VARCHAR", "requested_vnd": "BIGINT", "reason": "VARCHAR",
        "status": "VARCHAR", "idempotency_key": "VARCHAR", "updated_at": "TIMESTAMPTZ",
    },
}

# Delta tables and the JSON prefixes under s3://lake.
BRONZE_CDC = "bronze/cdc"
BRONZE_DOCUMENTS = "bronze/documents"
QUARANTINE_CDC = "quarantine/cdc"
QUARANTINE_CONTRACT = "quarantine/contract"
SILVER_DOCUMENTS = "silver/documents"
GOLD_FACTS = "gold/account_facts"
GOLD_REGIONS = "gold/region_summary"
MANIFEST = "manifests/latest.json"
DOCS_MANIFEST = "manifests/documents.json"
DELTA_TABLES = (
    BRONZE_CDC, BRONZE_DOCUMENTS, "silver/accounts", "silver/orders", "silver/credit_requests",
    SILVER_DOCUMENTS, GOLD_FACTS, GOLD_REGIONS, QUARANTINE_CDC, QUARANTINE_CONTRACT,
)
