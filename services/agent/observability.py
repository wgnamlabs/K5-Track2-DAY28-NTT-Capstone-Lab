"""Export metadata-only chat and tool spans to the lab's Langfuse project."""

import base64
import os
from contextlib import contextmanager
from contextvars import ContextVar

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor


turn = ContextVar("current_turn", default=None)
tracer = None


def setup_tracing():
    global tracer
    host = os.getenv("LANGFUSE_HOST")
    public = os.getenv("LANGFUSE_PUBLIC_KEY")
    secret = os.getenv("LANGFUSE_SECRET_KEY")
    if not (host and public and secret):
        return None
    provider = TracerProvider(resource=Resource.create({"service.name": "agent-api"}))
    basic = base64.b64encode(f"{public}:{secret}".encode()).decode()
    exporter = OTLPSpanExporter(
        endpoint=host.rstrip("/") + "/api/public/otel/v1/traces",
        headers={"Authorization": f"Basic {basic}"},
        timeout=5,
    )
    provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=500))
    tracer = provider.get_tracer("day28.agent")
    return provider


@contextmanager
def step(name, observation_type="span"):
    if tracer is None:
        yield None
        return
    attributes = {"langfuse.observation.type": observation_type}
    if turn.get():
        attributes.update(turn.get())
    with tracer.start_as_current_span(
        name, attributes=attributes, record_exception=False, set_status_on_exception=False,
    ) as span:
        yield span


@contextmanager
def chat_trace(subject, thread_id, resumed=False):
    context = turn.set({
        "langfuse.trace.name": "agent-chat",
        "langfuse.user.id": subject,
        "langfuse.session.id": f"{subject}:{thread_id}",
        "day28.resumed": resumed,
    })
    try:
        with step("agent-chat", "chain") as span:
            yield span
    finally:
        turn.reset(context)


def llm_headers(key):
    headers = {"Authorization": f"Bearer {key}"}
    inject(headers)
    return headers
