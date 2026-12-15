"""OpenTelemetry setup plus helpers to carry trace context through Kafka headers.

The producer injects a W3C `traceparent` header into every Kafka message and
the worker extracts it, so a single trace in Jaeger shows a post from the
moment it was produced to the moment its decision was written to ClickHouse.
"""

from __future__ import annotations

import os

from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor


def init_tracing(service_name: str) -> None:
    """Export spans over OTLP/HTTP when OTEL_EXPORTER_OTLP_ENDPOINT is set; otherwise tracing is a no-op."""
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        # No collector configured (e.g. unit tests): the OpenTelemetry API stays a
        # cheap no-op, so the same code runs with or without tracing.
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    # service.name is how Jaeger groups spans ("post-producer", "moderation-worker").
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    # BatchSpanProcessor exports spans in the background, so tracing never slows the hot path.
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{endpoint.rstrip('/')}/v1/traces")))
    trace.set_tracer_provider(provider)


def inject_headers() -> list[tuple[str, bytes]]:
    """Write the current trace context (e.g. a `traceparent` header) into Kafka header format."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return [(k, v.encode()) for k, v in carrier.items()]


def extract_context(headers: list[tuple[str, bytes]] | None):
    """Read trace context back out of Kafka headers (the inverse of inject_headers)."""
    carrier = {k: v.decode() for k, v in (headers or []) if v is not None}
    return propagate.extract(carrier)
