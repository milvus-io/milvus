"""Correlate the original T14 vector operator and segment cancellation evidence."""

import json
import re


def native_vector_cancel_evidence(lines, trace_id, segment_id):
    """Require the actual vector operator cancellation plus its segment failure.

    Driver distinguishes cancellation from ordinary operator failure. Match its
    exported error status for either FutureCancellation or kernel interruption.
    """
    related = [line for line in lines if trace_id in line]
    segment_failed = any(
        "segments/segment.go:" in line and '["Search failed"]' in line and f"[segmentID={segment_id}]" in line
        for line in related
    )
    operator_canceled = False
    for line in related:
        start = line.find('{"Name":')
        if start < 0:
            continue
        try:
            span = json.loads(line[start:])
        except json.JSONDecodeError:
            continue  # A partially flushed exporter line is retried later.
        if span.get("SpanContext", {}).get("TraceID") != trace_id:
            continue
        if not span.get("Name", "").endswith(("/SearchOnView", "/SearchOnViewStream", "/Search")):
            continue
        status = span.get("Status", {})
        description = status.get("Description", "")
        future_canceled = "Operator::GetOutput cancelled" in description and "segcoreCode=2038" in description
        # Knowhere brute-force interruption is a separate native error path;
        # Driver preserves it as "failed", rather than FutureCancellation.
        kernel_canceled = (
            "Operator::GetOutput failed" in description
            and "Brute force search fail:" in description
            and re.search(r"cancel(?:l)?ed by the caller", description)
            and "SearchBruteForce.cpp" in description
        )
        operator_canceled |= (
            status.get("Code") == "Error"
            and "Operator:PhyVectorSearchNode" in description
            and bool(future_canceled or kernel_canceled)
        )

    return related if segment_failed and operator_canceled else None
