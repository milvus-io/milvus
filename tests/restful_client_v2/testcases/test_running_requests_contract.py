"""List snapshot and optional field contracts for running requests."""

from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep

import pytest
from utils.constant import CaseLabel
from utils.running_request_helpers import NQ, TOPK, single_node_id, successful
from utils.running_request_helpers import rest as rest
from utils.running_request_helpers import rest_search_workload as rest_search_workload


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
            rest,
            "entities/search",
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
            rest,
            "entities/search",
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
        canceled = successful(
            rest,
            "requests/running/cancel",
            {
                "requestIds": [request_id],
                "reason": None,
                "user": None,
            },
        )
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        response = call.result(timeout=95)
        assert response["code"] == 3002 and "request canceled" in response["message"], response
    assert not records(filters)
