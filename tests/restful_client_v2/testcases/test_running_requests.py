"""Single-Proxy Search cancellation and REST input validation."""

from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import pytest
from utils.constant import CaseLabel
from utils.running_request_helpers import NQ, TOPK, single_node_id, successful
from utils.running_request_helpers import rest as rest
from utils.running_request_helpers import rest_search_workload as rest_search_workload


@pytest.mark.tags(CaseLabel.L1)
def test_list_empty_result_and_cancel_unknown_id(rest):
    missing = f"unknown_{uuid4().hex}"
    listed = successful(rest, "requests/running/list", {"collectionName": missing})
    assert listed["requests"] == [], listed
    node_id = single_node_id(listed)
    canceled = successful(rest, "requests/running/cancel", {"requestIds": [missing]})
    assert single_node_id(canceled) == node_id
    assert canceled["notFound"] == [missing], canceled
    assert canceled["canceled"] == canceled["undetermined"] == [], canceled


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    ("method", "payload", "code"),
    [
        pytest.param("list", {"collectionName": {}}, 1801, id="list-collection-type"),
        pytest.param("list", {"minElapsedMs": "1"}, 1801, id="list-elapsed-type"),
        pytest.param("cancel", {}, 1802, id="cancel-missing-ids"),
        pytest.param("cancel", {"requestIds": []}, 1101, id="cancel-empty-ids"),
        pytest.param("cancel", {"requestIds": [123]}, 1801, id="cancel-id-type"),
        pytest.param("cancel", {"requestIds": None}, 1802, id="cancel-null-ids"),
        pytest.param("cancel", {"requestIds": "id"}, 1801, id="cancel-non-array-ids"),
        pytest.param("cancel", {"requestIds": ["unknown"], "reason": 123}, 1801, id="cancel-numeric-reason"),
        pytest.param("cancel", {"requestIds": ["unknown"], "user": {}}, 1801, id="cancel-object-user"),
    ],
)
def test_list_cancel_invalid_input(rest, method, payload, code):
    assert rest(f"requests/running/{method}", payload)["code"] == code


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
            rest,
            "entities/search",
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
@pytest.mark.parametrize(
    "payload",
    [{"dbName": 1}, {"user": 1}],
    ids=["database-type", "user-type"],
)
def test_rest_list_rejects_additional_invalid_filter_types(rest, payload):
    assert rest("requests/running/list", payload)["code"] == 1801
