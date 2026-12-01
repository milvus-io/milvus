"""T14 natural execution log evidence migrated from the Jenkins suite."""

import json
import os
import re
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from milvus_client.running_requests_helpers import search_for_management
from milvus_client.running_requests_l3.running_requests_smoke_evidence import (
    live_server_logs,
    native_canceled_segments,
    segment_identity,
    segment_log_source,
)

QUERY_TIMEOUT = 90
WAIT_SECONDS = 30


def search(client, collection, vectors):
    return search_for_management(client, collection, vectors, "")


def assert_all_proxies_answered(result, proxy_ids):
    nodes = result.node_results
    assert len(nodes) == len(proxy_ids), nodes
    assert {node.node_id for node in nodes} == proxy_ids, nodes
    assert all(node.answered and not node.unimplemented for node in nodes), nodes


def list_complete(client, proxy_ids, **filters):
    result = client.list_running_requests(timeout=10, **filters)
    assert_all_proxies_answered(result, proxy_ids)
    assert result.complete, result
    return result.requests


class ObservationWindowError(AssertionError):
    """The workload did not produce the required overlap."""


def wait_for_records(list_requests, keys, key_for, futures=(), *, exact=False, timeout=WAIT_SECONDS):
    """Require all expected records to coexist in the same complete snapshot."""
    deadline = time.monotonic() + timeout
    observed = set()
    while time.monotonic() < deadline:
        records = list_requests()
        matches = [record for record in records if key_for(record) in keys]
        counts = Counter(key_for(record) for record in matches)
        observed.update(counts)
        assert all(count == 1 for count in counts.values()), matches
        if counts.keys() == keys:
            if exact:
                assert len(records) == len(matches), f"Unexpected registry entries: {records}"
            return {key_for(record): record for record in matches}
        for future in futures:
            if future.done():
                future.result()
                raise ObservationWindowError(
                    f"Query finished before the required List snapshot: expected={keys}, observed={observed}"
                )
        time.sleep(0.02)
    raise ObservationWindowError(f"List window expired: expected={keys}, observed={observed}")


def check_record(record, proxy_id, user, collection):
    assert record.proxy_id == proxy_id, record
    assert record.user == user and record.collection_name == collection, record
    assert record.db_name == "default", record
    assert record.cancellable is True, record
    assert isinstance(record.request_id, str) and record.request_id, record


def cancel_exact(client, proxy_ids, ids, reason, *, not_found=()):
    result = client.cancel_requests([*ids, *not_found], reason=reason, timeout=10)
    assert_all_proxies_answered(result, proxy_ids)
    assert Counter(row.request_id for row in result.canceled) == Counter(ids), result
    assert Counter(result.not_found) == Counter(not_found), result
    assert not result.undetermined, result


def assert_canceled(future, reason):
    from pymilvus.exceptions import MilvusException

    with pytest.raises(MilvusException) as caught:
        future.result(timeout=QUERY_TIMEOUT)
    assert caught.value.code == 3002, caught.value
    assert reason in caught.value.message, caught.value


def assert_unregistered(list_requests, ids):
    remaining = {record.request_id for record in list_requests()}
    assert not remaining.intersection(ids), remaining


def check_compute_cancellation_log_evidence(deployment, workload, *, operator=None):
    """Smoke only: correlate segment start and cancellation-related failure.

    Does not establish task-level physical exit or a same-node cancel latency.
    """
    uris, _, user, connect = deployment
    proxy_a, proxy_b = uris
    app, _, collection, vectors = workload
    operator = connect(proxy_b) if operator is None else operator
    kube = [
        "kubectl",
        "--kubeconfig",
        os.getenv(
            "MILVUS_T14_KUBECONFIG",
            os.getenv("MILVUS_L1_KUBECONFIG", str(Path.home() / ".milvus-cell/kubeconfig")),
        ),
        "-n",
        os.getenv("MILVUS_T14_NAMESPACE", os.getenv("MILVUS_L1_NAMESPACE", "requests-l0-1112")),
    ]
    release = os.getenv("MILVUS_L1_RELEASE", "requests-l0")
    since = (datetime.now(UTC) - timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def log_pods(container):
        selector = os.getenv(f"MILVUS_T14_{container.upper()}_SELECTOR")
        command = kube + ["get", "pods", "-o", "json"]
        if selector:
            command += ["-l", selector]
        result = subprocess.check_output(
            command,
            text=True,
            timeout=30,
        )
        pods = [
            pod["metadata"]["name"]
            for pod in json.loads(result)["items"]
            if not pod["metadata"].get("deletionTimestamp")
            and (
                selector
                or pod["metadata"].get("labels", {}).get("app.kubernetes.io/instance") == release
                or pod["metadata"]["name"].startswith(f"{release}-milvus-{container}-")
            )
            and any(
                item["type"] == "Ready" and item["status"] == "True" for item in pod["status"].get("conditions", [])
            )
            and any(item["name"] == container for item in pod["spec"]["containers"])
        ]
        assert pods, f"No Ready {container} log sources for release {release!r}, selector {selector!r}"
        return pods

    local_sources = {
        "proxy": [os.getenv("RR_LOCAL_T04_PROXY_A"), os.getenv("RR_LOCAL_PROXY_B")],
        "querynode": [os.getenv("RR_LOCAL_QUERYNODE")],
    }
    local = any(container for group in local_sources.values() for container in group)
    if local:
        assert all(container for group in local_sources.values() for container in group)
    sources = (
        local_sources
        if local
        else {
            "proxy": log_pods("proxy"),
            "querynode": log_pods("querynode"),
        }
    )

    with live_server_logs(sources, local=local, kube=kube, since=since) as logs:

        def timestamp(line):
            match = re.search(r"\[(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d+ [+-]\d{2}:\d{2})\]", line)
            assert match, line
            return datetime.strptime(match[1], "%Y/%m/%d %H:%M:%S.%f %z")

        def records():
            return list_complete(operator, set(uris), collection_name=collection, user=user)

        # Check log access before starting a request.
        logs("proxy")
        logs("querynode")
        # Connect and warm the management channel before the compute window.
        assert not records(), "Unexpected active search before T14 target"

        def save_trace(trace_id):
            directory = os.getenv("RR_ARTIFACTS")
            if directory:
                target = Path(directory) / f"t14-{trace_id}.json"
                target.write_text(
                    json.dumps(
                        {component: [line for line in logs(component) if trace_id in line] for component in sources},
                        ensure_ascii=False,
                        indent=2,
                    )
                )

        reason = f"T14-compute-log-{uuid4().hex}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            attempts = []
            for attempt in range(5):
                future = pool.submit(search, app, collection, vectors)
                target = wait_for_records(records, {"Running"}, lambda row: row.state, [future], exact=True)["Running"]
                check_record(target, proxy_a, user, collection)
                assert target.trace_id
                trace = f"[traceID={target.trace_id}]"
                # Registration precedes QueryNode execution; startup/queue delay is
                # not evidence that this request lacks a cancellable compute stage.
                deadline = monotonic() + QUERY_TIMEOUT
                while monotonic() < deadline and not future.done():
                    markers = [line for line in logs("querynode") if trace in line]
                    active = set()
                    for line in markers:
                        identity = segment_identity(line)
                        if identity is None:
                            continue
                        key = (segment_log_source(line), *identity)
                        if '["search segment..."]' in line:
                            active.add(key)
                        elif any(
                            f'["{event}"]' in line
                            for event in (
                                "search segment done",
                                "search filter only segment done",
                                "Search failed",
                            )
                        ):
                            active.discard(key)
                    if active and not future.done():
                        break
                    sleep(0.05)
                else:
                    # Observe the original outcome; execution errors are never retried.
                    future.result(timeout=QUERY_TIMEOUT)
                    assert_unregistered(records, {target.request_id})
                    save_trace(target.trace_id)
                    attempts.append(target.request_id)
                    print(f"T14 window missed attempt={attempt + 1} request_id={target.request_id}")
                    continue
                break
            else:
                pytest.fail(f"OBSERVATION_WINDOW: no live segment window in {len(attempts)} attempts: {attempts}")
            cancel_exact(operator, set(uris), [target.request_id], reason)
            assert_canceled(future, reason)
        assert_unregistered(records, {target.request_id})
        audits = [
            line
            for line in logs("proxy")
            if trace in line
            and reason in line
            and '["request canceled by operator"]' in line
            and f"[requestID={target.request_id}]" in line
            # The forwarding Proxy also audits this cancellation with servedByProxyID.
            and "[servedByProxyID=" not in line
        ]
        assert len(audits) == 1, f"Expected one Proxy cancellation audit for {target.request_id}, got {len(audits)}"
        audit = audits[0]
        canceled_at = timestamp(audit)
        deadline = monotonic() + 15
        unqualified_failures = []
        while monotonic() < deadline:
            starts = {}
            querynode_logs = logs("querynode")
            native_failures = native_canceled_segments(querynode_logs, target.trace_id)
            spans = []
            for line in querynode_logs:
                _, marker, payload = line.partition('{"Name":')
                if marker and target.trace_id in payload:
                    span_record = json.loads(marker + payload)
                    if span_record["SpanContext"]["TraceID"] == target.trace_id:
                        spans.append(span_record)
            canceled_views = {
                span["SpanContext"]["SpanID"]
                for span in spans
                if span["Name"].endswith(("/SearchOnView", "/SearchOnViewStream"))
                and span["Status"]["Code"] == "Error"
                and re.search(r"cancel(?:l)?ed", span["Status"]["Description"], re.I)
            }
            canceled_children = {
                span["SpanContext"]["SpanID"]
                for span in spans
                if span["Name"] == "schedule" and span["Parent"]["SpanID"] in canceled_views
            }
            for line in querynode_logs:
                if trace not in line or "segments/segment.go:" not in line:
                    continue
                segment = re.search(r"\[segmentID=(\d+)\]", line)
                span = re.search(r"\[spanID=([0-9a-f]+)\]", line)
                if not segment or not span:
                    continue
                key = (segment_log_source(line), segment[1], span[1])
                if '["search segment..."]' in line:
                    starts[key] = timestamp(line)
                cancellation_error = (
                    re.search(
                        r"\[error(?:Verbose)?=.*(?:context canceled|context cancelled|request canceled)",
                        line,
                        re.IGNORECASE,
                    )
                    or span[1] in canceled_children
                    or key in native_failures
                )
                if '["Search failed"]' in line and key in starts and not cancellation_error:
                    unqualified_failures.append(line)
                if (
                    '["Search failed"]' in line
                    and cancellation_error
                    and key in starts
                    and starts[key] < timestamp(line)
                ):
                    # Proxy and QueryNode clocks may differ; this is correlation,
                    # not a proof of cross-node event ordering.
                    save_trace(target.trace_id)
                    print(
                        f"request_id={target.request_id} trace_id={target.trace_id} "
                        f"segment_id={segment[1]} started={starts[key]} "
                        f"proxy_cancel={canceled_at} segment_error={timestamp(line)} "
                        "evidence=log_smoke strict_background_exit=not_verified"
                    )
                    return
            sleep(0.25)
        save_trace(target.trace_id)
        if unqualified_failures:
            pytest.fail(
                f"EVIDENCE_GAP: request {target.request_id} has matching segment failure logs, "
                "but they do not identify cancellation as the cause; backend exit is not verified"
            )
        pytest.fail(
            f"OBSERVATION_WINDOW: no matching segment start and error around Proxy Cancel for {target.request_id}"
        )
