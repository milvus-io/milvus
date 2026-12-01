"""Verify the socket peer and per-Proxy counter independently of List/Cancel."""
import ipaddress
import json
import math
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from os import environ
from pathlib import Path
from time import monotonic, sleep, time
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import TOPK, search_collection, search_for_management
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import AnnSearchRequest, MilvusClient, MilvusException, RRFRanker


@pytest.fixture
def observability_plan():
    filename = environ.get("MILVUS_RUNNING_REQUEST_OBSERVABILITY_PLAN")
    if not filename:
        pytest.skip("Requires a dedicated two-Proxy deployment and observation plan")
    assert not environ.get("PYTEST_XDIST_WORKER"), "Run observation checks serially"
    plan = json.loads(Path(filename).read_text())
    assert plan["disposable_cluster"] is True
    assert len(set(plan["proxy_uris"])) == len(set(plan["proxy_pods"])) == 2
    return plan


def proxy_exec(plan, pod, *args):
    command = ["kubectl", "-n", plan["namespace"], "exec", pod, "-c", "proxy", "--", *args]
    return subprocess.run(command, check=True, capture_output=True, text=True, timeout=10).stdout


def peers(plan):
    result = set()
    for line in proxy_exec(plan, plan["proxy_pods"][0], "cat", "/proc/net/tcp", "/proc/net/tcp6").splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[3] != "01" or int(fields[1].split(":")[-1], 16) != 19530:
            continue
        host, port = fields[2].split(":")
        raw = bytes.fromhex(host)
        address = ipaddress.ip_address(b"".join(raw[i:i + 4][::-1] for i in range(0, len(raw), 4)))
        result.add((str(getattr(address, "ipv4_mapped", None) or address), int(port, 16)))
    return result


def counters(plan):
    values = {}
    for pod in plan["proxy_pods"]:
        raw = proxy_exec(plan, pod, "curl", "-fsS", "--max-time", "5", "http://127.0.0.1:9091/metrics")
        for line in raw.splitlines():
            if line.startswith("milvus_proxy_request_canceled_total{"):
                labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
                key = (int(labels["node_id"]), labels["query_type"])
                assert key not in values
                values[key] = float(line.rsplit(" ", 1)[1])
    return values


def verify_first_scrape(config, observed_at, expected_deltas, before):
    window = float(config["window_seconds"])
    assert window > 0
    url = config["url"].rstrip("/") + "/api/v1/query"
    deadline = observed_at + window

    def series(selector, lookback):
        response = requests.get(url, params={"query": f"{selector}[{lookback}s]"}, timeout=5)
        response.raise_for_status()
        result = response.json()
        assert result["status"] == "success", result
        entries = result["data"]["result"]
        assert len(entries) <= 1, f"Ambiguous Prometheus selector {selector}"
        return {float(ts): float(value) for ts, value in entries[0]["values"]} if entries else {}

    for (node, kind), increment in expected_deltas.items():
        instance = json.dumps(config["instances"][str(node)])
        job = json.dumps(config["job"])
        labels = f"job={job},instance={instance}"
        counter = f'milvus_proxy_request_canceled_total{{{labels},node_id="{node}",query_type={json.dumps(kind)}}}'
        while True:
            lookback = max(10, math.ceil(time() - observed_at + window + 15))
            up = series(f"up{{{labels}}}", lookback)
            first = min((ts for ts, value in up.items() if observed_at < ts <= deadline and value == 1), default=None)
            if first is not None:
                assert series(counter, lookback).get(first) == before.get((node, kind), 0) + increment
                break
            assert time() < deadline, f"No successful Prometheus scrape for node {node} in {window}s"
            sleep(0.5)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("transport", ["python", "go", "rest"])
@pytest.mark.parametrize("kind", ["peer", "HybridSearch", "Query", "batch"])
def test_running_request_transport_observability(kind, transport, observability_plan, token):
    plan = observability_plan
    target_uri, operator_uri = plan["proxy_uris"]
    collection = f"running_requests_observe_{uuid4().hex}"
    reason = f"observe-{uuid4().hex}"

    def connect(uri):
        return closing(MilvusClient(uri, token=token, dedicated=True,
                                    grpc_options={"grpc.use_local_subchannel_pool": 1}))

    with ExitStack() as stack:
        setup = stack.enter_context(connect(target_uri))
        operator = stack.enter_context(connect(operator_uri))
        vectors = stack.enter_context(search_collection(setup, collection))
        initial_peers = peers(plan) if kind == "peer" else None
        app = stack.enter_context(connect(target_uri))

        def manage(action, ids=(), user="", restricted=None):
            if transport != "python":
                return management_call(transport, operator_uri, restricted or token, action,
                                       collection=collection, user=user, ids=ids, reason=reason)
            sdk = operator if restricted is None else MilvusClient(operator_uri, token=restricted, dedicated=True)
            try:
                if action == "list":
                    result = sdk.list_running_requests(collection_name=collection, timeout=10)
                    rows, not_found, unknown = result.requests, [], []
                else:
                    result = sdk.cancel_requests(list(ids), user=user, reason=reason, timeout=10)
                    rows, not_found, unknown = result.canceled, result.not_found, result.undetermined
                assert len(result.node_results) == 2 and all(
                    node.answered and not node.unimplemented for node in result.node_results)
                return dict(code=0, rows=[dict(id=row.request_id, expr=row.expr, kind=row.type,
                            proxy=row.proxy_id, address=row.client_addr, user=row.user) for row in rows or []],
                            nodes={node.node_id for node in result.node_results},
                            not_found=not_found or [], undetermined=unknown or [])
            except MilvusException as error:
                if restricted is None:
                    raise
                return {"code": error.code}
            finally:
                if restricted is not None:
                    sdk.close()

        def expect_delta(expected, *, first_scrape=False):
            after = counters(plan)
            observed_at = time()
            actual = {key: after.get(key, 0) - before.get(key, 0) for key in before.keys() | after.keys()}
            assert {key: value for key, value in actual.items() if value} == expected
            if first_scrape and plan.get("prometheus"):
                verify_first_scrape(plan["prometheus"], observed_at, expected, before)

        if kind == "peer":
            deadline = monotonic() + 5
            while monotonic() < deadline:
                added = peers(plan) - initial_peers
                if added:
                    break
                sleep(0.05)
            assert len(added) == 1, added
        else:
            before = counters(plan)

        def invoke(expr):
            if kind == "Query":
                return app.query(collection, filter=expr, output_fields=["id", "vector"], limit=16384, timeout=90)
            if kind == "HybridSearch":
                ann = AnnSearchRequest(vectors[:8192], "vector", {"metric_type": "L2"}, TOPK, expr=expr)
                return app.hybrid_search(collection, [ann, ann], RRFRanker(), limit=TOPK, timeout=90)
            return search_for_management(app, collection, vectors, expr)

        if kind == "batch":
            unknown = f"unknown_{uuid4().hex}"
            assert manage("cancel", [unknown])["not_found"] == [unknown]
            expect_delta({})
            user = f"rr_restricted_{uuid4().hex[:12]}"
            password = f"Qa7{uuid4().hex[:12]}"
            setup.create_user(user, password, timeout=10)
            stack.callback(setup.drop_user, user, timeout=10)

        expressions = [f"id >= -{int(uuid4().hex[:7], 16)}" for _ in range(2 if kind == "batch" else 1)]
        expected_kind = "Search" if kind in ("peer", "batch") else kind
        for attempt in range(5):
            with ThreadPoolExecutor(len(expressions)) as pool:
                calls = [pool.submit(invoke, expr) for expr in expressions]
                deadline = monotonic() + 15
                while monotonic() < deadline and not any(call.done() for call in calls):
                    snapshot = manage("list")
                    assert snapshot["code"] == 0 and len(snapshot["nodes"]) == 2
                    rows = [row for row in snapshot["rows"] if row["kind"] == expected_kind and
                            any(expr in (row["expr"] or "") for expr in expressions)]
                    if len(rows) == len(calls):
                        break
                    sleep(0.01)
                else:
                    for call in calls:
                        call.result(timeout=90)
                    continue
                ids = [row["id"] for row in rows]
                assert len(set(ids)) == len(calls)
                assert len({row["proxy"] for row in rows}) == 1
                if kind == "peer":
                    host, port = rows[0]["address"].rsplit(":", 1)
                    assert (host.strip("[]"), int(port)) in added
                if kind == "batch":
                    denied = manage("cancel", ids, user=rows[0]["user"], restricted=f"{user}:{password}")
                    assert denied["code"] == 1401
                    expect_delta({})
                result = manage("cancel", ids)
                assert len(result["nodes"]) == 2 and not result["undetermined"]
                if kind != "batch" and not result["rows"] and result["not_found"] == ids:
                    calls[0].result(timeout=90)
                    continue
                assert not result["not_found"] and {row["id"] for row in result["rows"]} == set(ids)
                for call in calls:
                    with pytest.raises(MilvusException) as caught:
                        call.result(timeout=90)
                    assert caught.value.code == 3002 and reason in caught.value.message
                if kind != "peer":
                    expected = {(rows[0]["proxy"], expected_kind): len(ids)}
                    expect_delta(expected, first_scrape=True)
                if kind == "batch":
                    assert sorted(manage("cancel", ids)["not_found"]) == sorted(ids)
                    expect_delta(expected)
                return
        pytest.fail(f"No live {kind} request could be canceled in five attempts")
