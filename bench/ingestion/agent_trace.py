"""Deterministic agent traces with growing model inputs and verifiable usage totals."""
from base64 import b64encode
import json

from bench.ingestion.chunk_ingest import build_span, payload_text


def build_trace(series: int, steps: int, growth_bytes: int):
    """Return a root followed by one model call and one tool call per step."""
    from mlflow.entities import Span, SpanType
    from mlflow.tracing.constant import SpanAttributeKey as Key

    if not 0 <= series < 2**48 or steps < 1 or growth_bytes < 0:
        raise ValueError("Expected a 48-bit series ID, positive steps and nonnegative input growth")
    base = build_span(series, 0, None).to_dict()
    start = base["start_time_unix_nano"]
    tick = 1_000_000

    def make_span(index, kind, attributes):
        return Span.from_dict({
            **base,
            "span_id": b64encode((index + 1).to_bytes(8, "big")).decode("ascii"),
            "parent_span_id": base["span_id"] if index else None,
            "name": kind.lower(),
            "start_time_unix_nano": start + index * tick,
            "end_time_unix_nano": start + (index + 1 if index else 2 * steps + 2) * tick,
            "attributes": {**base["attributes"], Key.SPAN_TYPE: json.dumps(kind), **attributes},
        })

    spans = [make_span(0, SpanType.AGENT, {})]
    conversation = ""
    for step in range(1, steps + 1):
        conversation += payload_text(0, step, growth_bytes) or ""
        # Binary fractions keep the cost identical across batch and reduction orders.
        usage = {"input_tokens": 16 * step, "output_tokens": 4, "total_tokens": 16 * step + 4}
        cost = {"input_cost": step / 1024, "output_cost": 1 / 4096, "total_cost": (4 * step + 1) / 4096}
        spans.append(make_span(2 * step - 1, SpanType.LLM, {
            Key.INPUTS: json.dumps(conversation),
            Key.CHAT_USAGE: json.dumps(usage),
            Key.LLM_COST: json.dumps(cost),
        }))
        spans.append(make_span(2 * step, SpanType.TOOL, {}))
    return spans


def verify_totals(store, trace_id: str, steps: int) -> dict:
    """Check the committed trace header after the first `steps` model calls."""
    return _checked_totals(store.get_trace_info(trace_id), trace_id, steps)


def expected_totals(steps: int) -> dict:
    series_sum = steps * (steps + 1) // 2
    usage = {"input_tokens": 16 * series_sum, "output_tokens": 4 * steps,
             "total_tokens": 16 * series_sum + 4 * steps} if steps else None
    cost = {"input_cost": series_sum / 1024, "output_cost": steps / 4096,
            "total_cost": (4 * series_sum + steps) / 4096} if steps else None
    return {"token_usage": usage, "cost": cost}


def _checked_totals(info, trace_id: str, steps: int) -> dict:
    totals = {"token_usage": info.token_usage, "cost": info.cost}
    if info.trace_id != trace_id or totals != expected_totals(steps):
        raise RuntimeError(f"Unexpected totals for {trace_id} after {steps} calls: {info.token_usage}, {info.cost}")
    return totals


def verify_trace(store, spans) -> dict:
    """Compare every committed span with the original, independent of read order."""
    trace_id = spans[0].trace_id
    trace = store.get_trace(trace_id)
    actual = {s.span_id: s for s in trace.data.spans}
    if len(actual) != len(spans) or len(actual) != len(trace.data.spans):
        raise RuntimeError(f"Trace or span count differs for {trace_id}")
    for span in spans:
        stored = actual.pop(span.span_id, None)
        if stored is None or stored.to_dict() != span.to_dict():
            raise RuntimeError(f"Span readback differs for {trace_id}, span {span.span_id}")
    return {"spans_read_back": len(spans), **_checked_totals(trace.info, trace_id, len(spans) // 2)}
