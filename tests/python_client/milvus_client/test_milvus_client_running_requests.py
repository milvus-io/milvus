"""Running-request lifecycle, List filters and Cancel result buckets."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from common.running_requests import (
    NQ,
    TOPK,
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from common.running_requests import (
    management_clients as management_clients,
)
from pymilvus import MilvusException
from pymilvus.exceptions import ParamError


@pytest.fixture
def single_proxy_client(management_clients):
    app, _ = management_clients
    listed = app.list_running_requests(collection_name=f"missing_{uuid4().hex}", timeout=10)
    node_id = single_node_id(listed)
    yield app, node_id


def single_node_id(result):
    nodes = result.node_results
    if len(nodes) > 1:
        pytest.skip("Requires a single Proxy")
    assert result.complete, result
    assert len(nodes) == 1, result
    node = nodes[0]
    assert node.answered and not node.unimplemented, node
    assert type(node.node_id) is int and node.node_id > 0, node
    return node.node_id


@pytest.mark.tags(CaseLabel.L0)
def test_list_and_cancel_search_on_single_proxy(single_proxy_client, management_clients, monkeypatch):
    app, node_id = single_proxy_client
    _, operator = management_clients
    attempts = []
    original_search = app._get_connection()._stub.Search

    def counted_search(*args, **kwargs):
        attempts.append(1)
        return original_search(*args, **kwargs)

    monkeypatch.setattr(app._get_connection()._stub, "Search", counted_search)
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collection_name": collection}

    def records():
        result = operator.list_running_requests(timeout=10, **filters)
        assert single_node_id(result) == node_id
        return result.requests

    with search_collection(app, collection) as vectors:
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        reason = f"single-proxy-{uuid4().hex}"

        def search(data):
            return app.search(
                collection,
                data,
                anns_field="vector",
                filter=expr,
                limit=TOPK,
                search_params={"metric_type": "L2"},
                timeout=90,
            )

        baseline = search(vectors[:1])
        assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
        attempts.clear()
        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search, vectors)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                matches = [row for row in records() if row.expr == expr]
                if matches:
                    assert len(matches) == 1, matches
                    row = matches[0]
                    break
                if call.done():
                    call.result()
                    pytest.fail("Search completed before List captured it")
                sleep(0.02)
            else:
                pytest.fail("List did not capture the Search within 30 seconds")

            assert row.type == "Search" and row.collection_name == collection, row
            assert row.db_name == "default" and row.proxy_id == node_id, row
            assert row.nq == NQ and row.topk == TOPK and row.cancellable, row
            data = row.to_dict()
            assert data["request_id"] == row.request_id
            assert type(data["elapsed_ms"]) is int
            assert isinstance(data["task_ids"], list)
            assert all(type(task) is int for task in data["task_ids"])
            request_id = row.request_id
            assert isinstance(request_id, str) and request_id, row
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert len(canceled.node_results) == 1, canceled
            node = canceled.node_results[0]
            assert node.node_id == node_id and node.answered and not node.unimplemented, node
            assert [item.request_id for item in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message

        assert all(row.request_id != request_id for row in records())
        assert len(attempts) == 1, attempts
        control = search(vectors[:1])
        assert len(control) == len(baseline) == 1
        for actual, expected in zip(control, baseline):
            assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
            assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in expected])


@pytest.mark.tags(CaseLabel.L1)
def test_list_empty_result_and_cancel_unknown_id(single_proxy_client):
    app, node_id = single_proxy_client
    missing = f"unknown_{uuid4().hex}"
    result = app.list_running_requests(collection_name=missing, timeout=10)
    assert single_node_id(result) == node_id
    assert result.requests == [], result
    canceled = app.cancel_requests([missing], timeout=10)
    assert len(canceled.node_results) == 1, canceled
    node = canceled.node_results[0]
    assert node.node_id == node_id and node.answered and not node.unimplemented, node
    assert canceled.not_found == [missing], canceled
    assert not canceled.canceled and not canceled.undetermined, canceled


@pytest.mark.tags(CaseLabel.L1)
def test_cancel_empty_ids_without_rpc(single_proxy_client, monkeypatch):
    app, _ = single_proxy_client
    rpc = Mock(side_effect=AssertionError("Invalid IDs reached CancelRequests RPC"))
    monkeypatch.setattr(app._get_connection()._stub, "CancelRequests", rpc)
    for ids in ([], None):
        with pytest.raises(ParamError) as error:
            app.cancel_requests(ids, timeout=10)
        assert error.value.code == 1, error.value
    rpc.assert_not_called()


@pytest.mark.tags(CaseLabel.L1)
def test_list_filters_on_configured_endpoint(management_clients):
    app, operator = management_clients
    collection = f"running_requests_filters_{uuid4().hex}"
    expr = "id >= 0"

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search_for_management, app, collection, vectors, expr)
        target = wait_for_requests(operator, collection, {expr: call})[expr]
        request_id = target.request_id
        assert target.db_name == "default" and target.collection_name == collection, target
        combined = {
            "db_name": "default",
            "collection_name": collection,
            "user": target.user,
            "min_elapsed_ms": max(1, target.elapsed_ms),
        }
        for filters in (
            {"db_name": "default"},
            {"collection_name": collection},
            {"user": target.user},
            {"min_elapsed_ms": 0},
            combined,
        ):
            records = management_records(operator, **filters)
            assert [row.request_id for row in records].count(request_id) == 1, filters
            if filters is combined:
                observed = next(row for row in records if row.request_id == request_id)
                assert observed.elapsed_ms >= combined["min_elapsed_ms"], observed
        for key, value in {
            "db_name": f"missing_{uuid4().hex}",
            "collection_name": f"missing_{uuid4().hex}",
            "user": f"missing_{uuid4().hex}",
            "min_elapsed_ms": 90_000,
        }.items():
            filters = {**combined, key: value}
            assert all(row.request_id != request_id for row in management_records(operator, **filters)), filters
        assert not call.done(), "Search completed during the filter checks"
        reason = f"filters-{uuid4().hex}"
        canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
        assert [row.request_id for row in canceled.canceled] == [request_id], canceled
        with pytest.raises(MilvusException) as error:
            call.result(timeout=60)
        assert error.value.code == 3002 and reason in error.value.message


@pytest.mark.tags(CaseLabel.L1)
def test_cancel_batch_classifies_live_completed_and_unknown_ids(management_clients):
    app, operator = management_clients
    collection = f"running_requests_batch_{uuid4().hex}"
    completed_expr = "id >= 0"
    live_exprs = ("id >= -1", "id >= -2")
    missing_id = f"unknown_{uuid4().hex}"
    reason = f"batch-{uuid4().hex}"

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=2) as pool:
        baseline = search_for_management(app, collection, vectors[:1], completed_expr)
        assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
        completed_vectors = np.repeat(vectors[:1], 128, axis=0)
        completed = pool.submit(search_for_management, app, collection, completed_vectors, completed_expr)
        completed_id = wait_for_requests(operator, collection, {completed_expr: completed})[completed_expr].request_id
        completed_results = completed.result(timeout=90)
        assert len(completed_results) == len(completed_vectors) == 128
        for hits in completed_results:
            expected = baseline[0]
            assert [hit["id"] for hit in hits] == [hit["id"] for hit in expected]
            assert [hit["distance"] for hit in hits] == pytest.approx([hit["distance"] for hit in expected])
        assert all(row.request_id != completed_id for row in management_records(operator, collection_name=collection))
        start = Barrier(len(live_exprs))

        def live_search(expr):
            start.wait(timeout=10)
            return search_for_management(app, collection, vectors, expr)

        calls = {expr: pool.submit(live_search, expr) for expr in live_exprs}
        live = wait_for_requests(operator, collection, calls)
        live_ids = {row.request_id for row in live.values()}
        assert len(live_ids) == len(live_exprs) and completed_id not in live_ids
        assert not any(call.done() for call in calls.values()), "Search completed before batch Cancel"
        canceled = operator.cancel_requests([completed_id, *sorted(live_ids), missing_id], reason=reason, timeout=10)
        assert len(canceled.canceled) == len(live_ids), canceled
        assert {row.request_id for row in canceled.canceled} == live_ids, canceled
        assert len(canceled.not_found) == 2 and set(canceled.not_found) == {completed_id, missing_id}, canceled
        assert not canceled.undetermined, canceled
        for call in calls.values():
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message
        assert live_ids.isdisjoint(row.request_id for row in management_records(operator, collection_name=collection))
