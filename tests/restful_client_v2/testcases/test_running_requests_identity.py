"""REST request ID round trips and task ID serialization."""

import re
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import pytest
from pymilvus import MilvusClient
from utils.constant import CaseLabel
from utils.running_request_helpers import NQ, TOPK, single_node_id, successful
from utils.running_request_helpers import rest as rest
from utils.running_request_helpers import rest_search_workload as rest_search_workload


@pytest.mark.tags(CaseLabel.L1)
def test_rest_exact_running_id_and_task_id_wire_types(rest, rest_search_workload, endpoint, token):
    filters, node_id, vectors = rest_search_workload
    expr = "id >= 0"
    reason = f"rest-id-{uuid4().hex}\n第二行取消原因"

    def records(*, allow_int64=False):
        body = rest("requests/running/list", filters, allow_int64=allow_int64)
        assert body["code"] == 0, body
        data = body["data"]
        assert single_node_id(data) == node_id
        return data["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records()
            if rows and rows[0]["taskIds"]:
                assert len(rows) == 1, rows
                snapshot = rows[0]
                break
            if call.done():
                pytest.fail(f"Search completed before a task appeared in List: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture an in-flight Search with a task ID")

        request_id = snapshot["requestId"]
        assert isinstance(request_id, str) and request_id
        assert snapshot["expr"] == expr and snapshot["type"] == "Search"
        assert snapshot["proxyId"] == node_id and snapshot["dbName"] == "default"
        assert snapshot["collectionName"] == filters["collectionName"]
        assert snapshot["nq"] == NQ and snapshot["topk"] == TOPK and snapshot["cancellable"]
        assert all(isinstance(value, str) and re.fullmatch(r"[1-9][0-9]*", value) for value in snapshot["taskIds"]), (
            snapshot
        )
        numeric = records(allow_int64=True)
        assert len(numeric) == 1 and numeric[0]["requestId"] == request_id, numeric
        assert all(type(value) is int and value > 0 for value in numeric[0]["taskIds"])
        assert {int(value) for value in snapshot["taskIds"]} <= set(numeric[0]["taskIds"])

        assert any(int(value) > 2**53 for value in snapshot["taskIds"]), snapshot
        sdk = MilvusClient(uri=endpoint, token=token, dedicated=True)
        try:
            sdk_result = sdk.list_running_requests(collection_name=filters["collectionName"], timeout=10)
            assert sdk_result.complete, sdk_result
            (sdk_row,) = [row for row in sdk_result.requests if row.request_id == request_id]
            for field, expected in (
                ("proxyId", sdk_row.proxy_id),
                ("dbName", sdk_row.db_name),
                ("collectionName", sdk_row.collection_name),
                ("user", sdk_row.user),
                ("expr", sdk_row.expr),
                ("traceId", sdk_row.trace_id),
                ("startTimeMs", sdk_row.start_time_ms),
                ("nq", sdk_row.nq),
                ("topk", sdk_row.topk),
            ):
                assert snapshot[field] == numeric[0][field] == expected, (field, snapshot, numeric)
            assert all(type(value) is int and value > 0 for value in sdk_row.task_ids)
            assert set(numeric[0]["taskIds"]) <= set(sdk_row.task_ids)
        finally:
            sdk.close()

        nonmatching = {f"unknown_{uuid4().hex}", str(uuid4().int), request_id.upper(), f"{request_id}-typo"}
        nonmatching.discard(
            request_id
        )  # A request ID containing digits only in its varying fields may have no case variant.
        missed = successful(rest, "requests/running/cancel", {"requestIds": sorted(nonmatching), "reason": reason})
        assert single_node_id(missed) == node_id
        assert set(missed["notFound"]) == nonmatching and not missed["canceled"] and not missed["undetermined"], missed
        assert any(row["requestId"] == request_id for row in records())

        result = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(result) == node_id
        assert [row["requestId"] for row in result["canceled"]] == [request_id], result
        assert not result["notFound"] and not result["undetermined"], result
        assert all(type(value) is str for value in result["canceled"][0]["taskIds"]), result
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    assert not records()
    repeated = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
    assert repeated["notFound"] == [request_id] and not repeated["canceled"] and not repeated["undetermined"], repeated
