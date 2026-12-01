"""T12: correlate real HybridSearch worker branches and cancellation without a checkpoint."""

import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import TOPK, search_collection
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import AnnSearchRequest, MilvusClient, MilvusException, RRFRanker


def segments(lines, trace, message):
    events = []
    for line in lines:
        if f"[traceID={trace}]" not in line or f'["{message}"]' not in line:
            continue
        segment = re.search(r"\[segmentID=(\d+)\]", line)
        span = re.search(r"\[spanID=([0-9a-f]{16})\]", line)
        if segment and span:
            events.append((segment[1], span[1]))
    return events


def spans(lines, trace):
    result = {}
    for line in lines:
        _, marker, payload = line.partition('{"Name":')
        if marker and trace in payload:
            span = json.loads(marker + payload)
            identity = span["SpanContext"]
            if identity["TraceID"] == trace:
                key = identity["SpanID"]
                assert key not in result or result[key] == span
                result[key] = span
    return result


def verify_branches(query_spans, starts):
    schedules = {key for key, span in query_spans.items() if span["Name"] == "schedule"}
    views = {
        key for key, span in query_spans.items() if span["Name"].endswith(("/SearchOnView", "/SearchOnViewStream"))
    }
    expected = {span for _, span in starts}
    assert schedules == expected and len(expected) == 2
    covered = set()
    for branch in expected:
        cursor = query_spans[branch].get("Parent", {}).get("SpanID")
        visited = {branch}
        owners = []
        while cursor in query_spans:
            assert cursor not in visited, "Invalid span ancestry"
            visited.add(cursor)
            if cursor in views:
                owners.append(cursor)
            cursor = query_spans[cursor].get("Parent", {}).get("SpanID")
        assert owners, branch
        covered.update(owners)
        status = query_spans[owners[0]]["Status"]
        assert status["Code"] == "Error" and re.search(r"cancel(?:l)?ed", status["Description"], re.I), status
    assert views == covered


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("transport", ["python", "go", "rest"])
def test_running_requests_hybrid_search_trace(transport, token, tmp_path):
    plan_path = environ.get("MILVUS_RUNNING_REQUEST_HYBRID_TRACE_PLAN")
    if not plan_path:
        pytest.skip("Requires a sampled trace deployment and two direct Proxy endpoints")
    plan = json.loads(Path(plan_path).read_text())
    app_uri, operator_uri = plan["proxy_uris"]
    assert app_uri != operator_uri
    namespace = plan["namespace"]
    collection = f"running_requests_hybrid_trace_{uuid4().hex}"

    with ExitStack() as stack:
        logs = {}
        for label, container in (("proxy", "proxy"), ("worker", "querynode")):
            config = plan[label]
            path = tmp_path / f"{label}.log"
            logs[label] = path
            output = stack.enter_context(path.open("w"))
            error = stack.enter_context((tmp_path / f"{label}.stderr").open("w"))
            command = [
                "kubectl",
                "-n",
                namespace,
                "logs",
                "--follow",
                "--since=5s",
                config["pod"],
                "-c",
                config.get("container", container),
            ]
            follower = subprocess.Popen(command, stdout=output, stderr=error)

            def stop(process):
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)

            stack.callback(stop, follower)
        app = stack.enter_context(closing(MilvusClient(app_uri, token=token, dedicated=True)))
        operator = stack.enter_context(closing(MilvusClient(operator_uri, token=token, dedicated=True)))
        vectors = stack.enter_context(search_collection(app, collection, rows=80_000))

        def hybrid(client, inputs, trace=None):
            options = {"client_request_id": trace} if trace else {}
            requests = [
                AnnSearchRequest(inputs, "vector", {"metric_type": "L2"}, TOPK, expr=f"id {op} 40000")
                for op in ("<", ">=")
            ]
            return client.hybrid_search(collection, requests, RRFRanker(), limit=TOPK, timeout=90, **options)

        def records():
            if transport == "python":
                reply = operator.list_running_requests(collection_name=collection, timeout=10)
                assert reply.complete and len(reply.node_results) == 2
                return [
                    dict(id=row.request_id, trace=row.trace_id, proxy=row.proxy_id, kind=row.type, tasks=row.task_ids)
                    for row in reply.requests or []
                ]
            reply = management_call(transport, operator_uri, token, "list", collection=collection)
            assert reply["code"] == 0 and len(reply["nodes"]) == 2
            return reply["rows"]

        baseline = hybrid(operator, vectors[:1])
        with ThreadPoolExecutor(2) as pool:
            for _ in range(5):
                trace = uuid4().hex
                reason = f"t12-hybrid-{trace}"
                call = pool.submit(hybrid, app, vectors, trace)
                deadline = monotonic() + 10
                while monotonic() < deadline and not call.done():
                    rows = records()
                    assert len(rows) <= 1
                    worker_lines = logs["worker"].read_text().splitlines()
                    starts = segments(worker_lines, trace, "search segment...")
                    already_finished = any(
                        segments(worker_lines, trace, terminal)
                        for terminal in ("Search failed", "search segment done", "search filter only segment done")
                    )
                    if already_finished:
                        break
                    if rows and len(starts) == 2:
                        row = rows[0]
                        break
                    sleep(0.025)
                else:
                    call.result(timeout=90)
                    continue
                if already_finished or call.done():
                    call.result(timeout=90)
                    continue
                assert row["trace"] == trace and row["kind"] == "HybridSearch"
                assert row["proxy"] == plan["proxy"]["node_id"]
                assert len({segment for segment, _ in starts}) == 1 and len({span for _, span in starts}) == 2
                assert len(row["tasks"]) == 1
                control = pool.submit(hybrid, operator, vectors[:1])
                if transport == "python":
                    reply = operator.cancel_requests([row["id"]], reason=reason, timeout=10)
                    assert len(reply.node_results) == 2 and all(
                        node.answered and not node.unimplemented for node in reply.node_results
                    )
                    canceled = [(item.request_id, item.task_ids) for item in reply.canceled or []]
                    not_found, unknown = reply.not_found, reply.undetermined
                else:
                    reply = management_call(transport, operator_uri, token, "cancel", ids=[row["id"]], reason=reason)
                    assert reply["code"] == 0 and len(reply["nodes"]) == 2
                    canceled = [(item["id"], item["tasks"]) for item in reply["rows"]]
                    not_found, unknown = reply["not_found"], reply["undetermined"]
                assert control.result(timeout=90) == baseline
                assert not unknown
                if not_found == [row["id"]] and not canceled:
                    call.result(timeout=90)
                    continue
                assert not not_found and canceled == [(row["id"], row["tasks"])]
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                assert not records()
                break
            else:
                pytest.fail("No HybridSearch was captured while both QueryNode branches were active")

        deadline = monotonic() + 20
        while monotonic() < deadline:
            proxy_lines = logs["proxy"].read_text().splitlines()
            worker_lines = logs["worker"].read_text().splitlines()
            audits = [
                line
                for line in proxy_lines
                if '"request canceled by operator"' in line
                and f"[requestID={row['id']}]" in line
                and f"[traceID={trace}]" in line
                and reason in line
                and "[servedByProxyID=" not in line
            ]
            assert len(audits) <= 1
            proxy_spans, worker_spans = spans(proxy_lines, trace), spans(worker_lines, trace)
            failures = segments(worker_lines, trace, "Search failed")
            if (
                audits
                and set(starts) <= set(failures)
                and any(span["Name"] == "SearchTask" for span in proxy_spans.values())
                and {item[1] for item in starts} <= worker_spans.keys()
                and any(
                    span["Name"].endswith(("/SearchOnView", "/SearchOnViewStream")) for span in worker_spans.values()
                )
            ):
                break
            sleep(0.25)
        else:
            pytest.fail(f"Missing cancellation trace evidence for request {row['id']} trace {trace}")
        assert sorted(segments(worker_lines, trace, "search segment...")) == sorted(starts)
        assert sorted(failures) == sorted(starts)
        assert not segments(worker_lines, trace, "search segment done")
        assert sum(span["Name"] == "SearchTask" for span in proxy_spans.values()) == 1
        assert not any(span["Name"] in {"Proxy-Search-PostExecute", "RetrieveTask"} for span in proxy_spans.values())
        verify_branches(worker_spans, starts)
