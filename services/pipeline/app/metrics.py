from datetime import datetime

from prometheus_client import Counter, Gauge, Histogram

STEPS = Counter("day28_pipeline_steps_total", "Pipeline step runs", ["step", "outcome"])
STEP_SECONDS = Histogram("day28_pipeline_step_seconds", "Pipeline step duration", ["step"],
                         buckets=(0.5, 1, 2, 5, 10, 20, 30, 60, 120))
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Published Gold version (gold/account_facts)")
PUBLISHED_SECONDS = Gauge("day28_pipeline_published_seconds", "Unix time of the last publish")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Seconds from the latest source change to its publish")
CONTRACT_FAILURES = Counter("day28_pipeline_contract_failures_total", "Failed contract checks", ["check"])
CDC_QUARANTINED = Counter("day28_pipeline_cdc_quarantined_total", "CDC records rejected by the envelope check")
BRONZE_ROWS = Counter("day28_pipeline_bronze_rows_total", "Rows appended to bronze/cdc")


def set_publication(manifest):
    if not manifest:
        return
    GOLD_VERSION.set(manifest["gold_version"])
    PUBLISHED_SECONDS.set(datetime.fromisoformat(manifest["published_at"].replace("Z", "+00:00")).timestamp())
    if manifest.get("cdc_delay") is not None:
        CDC_DELAY.set(manifest["cdc_delay"])
