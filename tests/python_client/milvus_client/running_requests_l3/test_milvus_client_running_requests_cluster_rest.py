"""REST List and Cancel through the existing dual-Proxy Nightly deployment."""

from concurrent.futures import ThreadPoolExecutor
from os import environ
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import DIM, TOPK, search_collection
from milvus_client.running_requests_l3.test_milvus_client_running_requests_cluster import (
    running_request_proxy_clients as running_request_proxy_clients,
)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize(
    ("kind", "batch"),
    [("Search", False), ("Query", False), ("HybridSearch", False), ("Search", True)],
    ids=["search", "query", "hybrid", "search-batch"],
)
def test_rest_cross_proxy_list_and_cancel(kind, batch, running_request_proxy_clients, token):
    app, _, _ = running_request_proxy_clients
    addresses = environ["MILVUS_RUNNING_REQUEST_PROXY_URIS"].split()
    name = f"running_requests_rest_cluster_{uuid4().hex}"
    reason = f"rest-cross-proxy-{uuid4().hex}"
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    filters = {"collectionName": name, "dbName": "default"}
    targets = {"id >= -1": 0, "id >= -2": 1} if batch else {"id >= -1": 0}
    controls = {"id >= -3": 0, "id >= -4": 1} if batch else {}
    jobs = targets | controls

    def post(proxy, path, payload, timeout=10):
        response = requests.post(
            f"{addresses[proxy].rstrip('/')}/v2/vectordb/{path}",
            headers=headers,
            json=payload,
            timeout=timeout,
        )
        response.raise_for_status()
        return response.json()

    def manage(action, payload):
        body = post(1, f"requests/running/{action}", payload)
        assert body["code"] == 0, body
        data = body["data"]
        nodes = data["nodeResults"]
        assert len(nodes) == 2 and all(node["code"] == 0 and not node["unimplemented"] for node in nodes), nodes
        assert len({node["nodeId"] for node in nodes}) == 2, nodes
        return data

    def query(proxy, expr, vectors, *, small=False):
        if kind == "Query":
            return post(
                proxy,
                "entities/query",
                {**filters, "filter": expr, "outputFields": ["id", "vector"], "limit": 1 if small else 16384},
                timeout=90,
            )
        ann = {"annsField": "vector", "data": vectors, "filter": expr, "limit": TOPK}
        if kind == "HybridSearch":
            return post(
                proxy,
                "entities/hybrid_search",
                {**filters, "search": [ann, ann], "rerank": {"strategy": "rrf", "params": {"k": 60}}, "limit": TOPK},
                timeout=90,
            )
        return post(proxy, "entities/search", {**filters, **ann}, timeout=90)

    with search_collection(app, name) as vectors:
        inputs = vectors[:8192].astype("float64").round(6).tolist()
        if batch:
            baseline = query(0, "id >= 0", inputs)
            assert baseline["code"] == 0 and baseline["topks"] == [TOPK] * len(inputs), baseline
            assert len(baseline["data"]) == len(inputs) * TOPK
            expected_ids = [row["id"] for row in baseline["data"]]
            expected_scores = pytest.approx([row["distance"] for row in baseline["data"]])
        start = Barrier(len(jobs), timeout=10)

        def invoke(expr, proxy):
            start.wait()
            return query(proxy, expr, inputs)

        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            calls = {expr: pool.submit(invoke, expr, proxy) for expr, proxy in jobs.items()}
            deadline = monotonic() + 30
            while monotonic() < deadline:
                listed = manage("list", filters)
                matches = [row for row in listed["requests"] or [] if row["expr"] in jobs]
                if {row["expr"] for row in matches} == jobs.keys():
                    assert len(matches) == len(jobs), matches
                    rows = {row["expr"]: row for row in matches}
                    break
                for expr, call in calls.items():
                    if call.done():
                        pytest.fail(f"REST {kind} {expr} completed before List captured all requests: {call.result()}")
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture all requests within 30 seconds")

            node_ids = {node["nodeId"] for node in listed["nodeResults"]}
            proxy_a = rows["id >= -1"]["proxyId"]
            assert proxy_a in node_ids
            if batch:
                proxy_b = rows["id >= -2"]["proxyId"]
                assert {proxy_a, proxy_b} == node_ids
                assert rows["id >= -3"]["proxyId"] == proxy_a and rows["id >= -4"]["proxyId"] == proxy_b
            for row in rows.values():
                assert row["type"] == kind and row["cancellable"] and row["collectionName"] == name, row
                if kind != "Query":
                    assert row["nq"] == len(inputs) * (2 if kind == "HybridSearch" else 1)
                    assert row["topk"] == TOPK
            ids = {row["requestId"] for row in rows.values()}
            assert len(ids) == len(jobs)
            assert not any(call.done() for call in calls.values()), "All REST calls must be live when sending Cancel"

            target_ids = {rows[expr]["requestId"] for expr in targets}
            canceled = manage("cancel", {"requestIds": sorted(target_ids), "reason": reason})
            assert len(canceled["canceled"]) == len(target_ids), canceled
            assert {row["requestId"] for row in canceled["canceled"]} == target_ids, canceled
            assert canceled["notFound"] == canceled["undetermined"] == [], canceled
            assert {node["nodeId"] for node in canceled["nodeResults"]} == node_ids
            if controls:
                active = manage("list", filters)["requests"] or []
                active_ids = {row["requestId"] for row in active}
                control_ids = {rows[expr]["requestId"] for expr in controls}
                assert control_ids <= active_ids, "Control searches must remain visible after batch Cancel"
            for expr in targets:
                outcome = calls[expr].result(timeout=95)
                assert outcome["code"] == 3002 and reason in outcome["message"], outcome
            for expr in controls:
                outcome = calls[expr].result(timeout=95)
                assert outcome["code"] == 0 and outcome["topks"] == baseline["topks"], outcome
                assert [row["id"] for row in outcome["data"]] == expected_ids
                assert [row["distance"] for row in outcome["data"]] == expected_scores

        remaining = manage("list", filters)["requests"] or []
        assert ids.isdisjoint(row["requestId"] for row in remaining)
        for expr, proxy in targets.items():
            response = query(proxy, expr, inputs[:1], small=True)
            assert response["code"] == 0, response
            assert len(response["data"]) == (1 if kind == "Query" else TOPK), response
            if kind == "Query":
                assert len(response["data"][0]["vector"]) == DIM
