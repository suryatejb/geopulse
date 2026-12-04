import logging
import os

from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace.propagation.tracecontext import (
    TraceContextTextMapPropagator,
)
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

HTTP_REQUESTS = Counter(
    "geopulse_http_requests",
    "HTTP requests served by the GeoPulse API.",
    ("method", "route", "status_code"),
)
HTTP_REQUEST_DURATION = Histogram(
    "geopulse_http_request_duration_seconds",
    "HTTP request duration in seconds.",
    ("method", "route"),
)

_tracing_configured = False
logger = logging.getLogger(__name__)


def configure_tracing() -> None:
    global _tracing_configured
    if _tracing_configured:
        return

    resource = Resource.create(
        {"service.name": os.getenv("OTEL_SERVICE_NAME", "geopulse")}
    )
    provider = TracerProvider(resource=resource)
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if endpoint:
        provider.add_span_processor(
            BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint))
        )
    trace.set_tracer_provider(provider)
    propagate.set_global_textmap(TraceContextTextMapPropagator())
    _tracing_configured = True


def get_tracer(name: str) -> trace.Tracer:
    configure_tracing()
    return trace.get_tracer(name)


def flush_tracing() -> None:
    provider = trace.get_tracer_provider()
    if not provider.force_flush(timeout_millis=5000):
        logger.warning("OpenTelemetry spans did not flush before shutdown")


def kafka_trace_headers() -> list[tuple[str, bytes]]:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return [(key, value.encode("ascii")) for key, value in carrier.items()]


def extract_kafka_trace_context(
    headers: list[tuple[str, bytes | None]],
) -> Context:
    carrier = {
        key: value.decode("ascii", errors="ignore")
        for key, value in headers
        if key in {"traceparent", "tracestate"} and value is not None
    }
    return propagate.extract(carrier)


def prometheus_metrics() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
