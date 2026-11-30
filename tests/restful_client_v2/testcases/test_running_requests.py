"""Single-Proxy List/Cancel REST contracts and the Search cancellation lifecycle."""

import json
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests
from utils.constant import CaseLabel

NQ = 16_384
TOPK = 10


@pytest.fixture
def rest(endpoint, token):
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(path, payload, timeout=10):
        response = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
            data=json.dumps(payload, separators=(",", ":")),
            headers={"Content-Type": "application/json", **headers},
            timeout=timeout,
        )
        assert response.status_code == 200, response.text
        return response.json()

    return post


def successful(post, path, payload, timeout=10):
    body = post(path, payload, timeout)
    assert body["code"] == 0, body
    return body["data"]


def single_node_id(data):
    nodes = data["nodeResults"]
    if len(nodes) > 1:
        pytest.skip("Requires a single Proxy")
    assert len(nodes) == 1, data
    node = nodes[0]
    assert node["code"] == 0 and node["message"] == "", node
    assert node["unimplemented"] is False, node
    assert type(node["nodeId"]) is int and node["nodeId"] > 0, node
    return node["nodeId"]


@pytest.mark.tags(CaseLabel.L0)
def test_list_empty_result_and_cancel_unknown_id(rest):
    missing = f"unknown_{uuid4().hex}"
    listed = successful(rest, "requests/running/list", {"collectionName": missing})
    assert listed["requests"] == [], listed
    node_id = single_node_id(listed)
    canceled = successful(rest, "requests/running/cancel", {"requestIds": [missing]})
    assert single_node_id(canceled) == node_id
    assert canceled["notFound"] == [missing], canceled
    assert canceled["canceled"] == canceled["undetermined"] == [], canceled


@pytest.mark.tags(CaseLabel.L0)
@pytest.mark.parametrize(
    ("method", "payload", "code"),
    [
        pytest.param("list", {"collectionName": {}}, 1801, id="list-collection-type"),
        pytest.param("list", {"minElapsedMs": "1"}, 1801, id="list-elapsed-type"),
        pytest.param("cancel", {}, 1802, id="cancel-missing-ids"),
        pytest.param("cancel", {"requestIds": []}, 1101, id="cancel-empty-ids"),
        pytest.param("cancel", {"requestIds": [123]}, 1801, id="cancel-id-type"),
    ],
)
def test_list_cancel_invalid_input(rest, method, payload, code):
    assert rest(f"requests/running/{method}", payload)["code"] == code


@pytest.fixture
def rest_search_workload(rest, request):
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collectionName": collection}
    node_id = single_node_id(successful(rest, "requests/running/list", filters))
    successful(
        rest,
        "collections/create",
        {
            "collectionName": collection,
            "consistencyLevel": "Strong",
            "schema": {
                "autoId": False,
                "enableDynamicField": False,
                "fields": [
                    {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "128"}},
                ],
            },
            "indexParams": [
                {"fieldName": "vector", "indexName": "vector_index", "indexType": "FLAT", "metricType": "L2"},
            ],
        },
        timeout=120,
    )
    request.addfinalizer(lambda: successful(rest, "collections/drop", filters, timeout=60))
    generator = np.random.default_rng(1113)
    for start in range(0, 100_000, 5000):
        vectors = generator.random((5000, 128), dtype=np.float32).tolist()
        inserted = successful(
            rest,
            "entities/insert",
            {**filters, "data": [{"id": start + i, "vector": v} for i, v in enumerate(vectors)]},
            timeout=60,
        )
        assert inserted["insertCount"] == 5000, inserted
    successful(rest, "collections/flush", filters, timeout=120)
    successful(rest, "collections/load", filters, timeout=120)
    deadline = monotonic() + 120
    while successful(rest, "collections/get_load_state", filters)["loadState"] != "LoadStateLoaded":
        assert monotonic() < deadline, "Collection did not load"
        sleep(0.5)

    vectors = generator.random((NQ, 128), dtype=np.float32).astype("float64").round(6).tolist()
    return filters, node_id, vectors


@pytest.mark.tags(CaseLabel.L0)
def test_rest_search_cancel_lifecycle(rest, rest_search_workload):
    filters, node_id, vectors = rest_search_workload
    collection = filters["collectionName"]
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"rest-cancel-{uuid4().hex}"

    def search(data):
        return rest(
            "entities/search",
            {**filters, "data": data, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search, vectors)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr]
            if matches:
                assert len(matches) == 1, matches
                row = matches[0]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")
        request_id = row["requestId"]
        assert isinstance(request_id, str) and request_id, row
        assert row["type"] == "Search" and row["collectionName"] == collection, row
        assert row["proxyId"] == node_id and row["dbName"] == "default" and row["cancellable"], row
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(canceled) == node_id
        assert [item["requestId"] for item in canceled["canceled"]] == [request_id], canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    remaining = records()
    assert all(item["requestId"] != request_id for item in remaining), remaining
    control = search(vectors[:1])
    assert control["code"] == 0 and len(control["data"]) == TOPK, control
    assert row["nq"] == NQ and row["topk"] == TOPK, row



@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("invalid_first", [False, True], ids=["valid-first", "invalid-first"])
def test_rest_malformed_cancel_batch_preserves_live_request(rest, rest_search_workload, invalid_first):
    filters, node_id, vectors = rest_search_workload
    expr = "id >= 0"

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest, "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr]
            if matches:
                assert len(matches) == 1, matches
                request_id = matches[0]["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")

        ids = [123, request_id] if invalid_first else [request_id, 123]
        rejected = rest("requests/running/cancel", {"requestIds": ids})
        assert rejected["code"] == 1801, rejected
        assert any(row["requestId"] == request_id for row in records())
        assert not call.done(), "Search completed during malformed batch validation"

        canceled = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
        assert single_node_id(canceled) == node_id
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        assert call.result(timeout=95)["code"] == 3002
    assert all(row["requestId"] != request_id for row in records())


@pytest.mark.tags(CaseLabel.L1)
def test_rest_list_live_request_snapshot_and_elapsed_filter(rest, rest_search_workload):
    filters, node_id, vectors = rest_search_workload
    expr = "id >= 0"

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest, "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr and row["elapsedMs"] > 0]
            if matches:
                assert len(matches) == 1, matches
                first = matches[0]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Search with positive elapsed time")

        request_id = first["requestId"]
        assert isinstance(request_id, str) and request_id and first["proxyId"] == node_id
        assert first["collectionName"] == filters["collectionName"] and first["type"] == "Search"
        assert first["nq"] == NQ and first["topk"] == TOPK and first["cancellable"] is True
        for field in ("startTimeMs", "queuedMs", "elapsedMs"):
            assert type(first[field]) is int and first[field] >= 0, first
        assert first["startTimeMs"] > 0
        matches = records(dbName=first["dbName"], user=first["user"], minElapsedMs=first["elapsedMs"])
        assert len(matches) == 1 and matches[0]["requestId"] == request_id, matches
        assert matches[0]["startTimeMs"] == first["startTimeMs"]
        assert matches[0]["elapsedMs"] >= first["elapsedMs"]
        assert records(minElapsedMs=120_000) == []
        assert not call.done(), "Search completed during the snapshot checks"
        result = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
        assert [row["requestId"] for row in result["canceled"]] == [request_id], result
        assert call.result(timeout=95)["code"] == 3002
    assert all(row["requestId"] != request_id for row in records())


@pytest.mark.tags(CaseLabel.L1)
def test_rest_optional_list_and_cancel_fields(rest, rest_search_workload):
    filters, node_id, vectors = rest_search_workload
    expr = "id >= 0"

    def records(payload):
        result = successful(rest, "requests/running/list", payload)
        assert single_node_id(result) == node_id
        return result["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest, "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records(filters)
            if rows:
                assert len(rows) == 1 and rows[0]["expr"] == expr, rows
                request_id = rows[0]["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture the live Search")

        for defaults in (
            {"dbName": "", "user": "", "minElapsedMs": 0},
            {"dbName": None, "user": None, "minElapsedMs": None},
        ):
            rows = records({**filters, **defaults})
            assert [row["requestId"] for row in rows] == [request_id], rows
        assert not call.done(), "Search completed while applying optional List fields"
        canceled = successful(rest, "requests/running/cancel", {
            "requestIds": [request_id], "reason": None, "user": None,
        })
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        response = call.result(timeout=95)
        assert response["code"] == 3002 and "request canceled" in response["message"], response
    assert not records(filters)
