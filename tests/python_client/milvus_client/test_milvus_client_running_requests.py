"""Single- and cross-Proxy coverage for the running-request Python SDK."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from math import isfinite
from os import environ
from threading import Barrier
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from pymilvus import AnnSearchRequest, DataType, MilvusClient, MilvusException, RRFRanker
from pymilvus.exceptions import ParamError

DIM = 128
ROWS = 100_000
NQ = 16_384
TOPK = 10


@pytest.fixture
def single_proxy_client(host, port, token):
    with ExitStack() as resources:
        app = MilvusClient(uri=f"http://{host}:{port}", token=token, dedicated=True)
        resources.callback(app.close)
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


@contextmanager
def search_collection(app, collection, *, fields=("vector",), index_type="FLAT"):
    with ExitStack() as resources:
        schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        for field in fields:
            schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
        app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=120)
        resources.callback(app.drop_collection, collection, timeout=30)
        generator = np.random.default_rng(1113)
        for start in range(0, ROWS, 5000):
            count = min(5000, ROWS - start)
            columns = [generator.random((count, DIM), dtype=np.float32).tolist() for _ in fields]
            rows = [
                {"id": start + offset, **dict(zip(fields, vectors))}
                for offset, vectors in enumerate(zip(*columns))
            ]
            app.insert(collection, rows, timeout=60)
        app.flush(collection, timeout=120)
        indexes = app.prepare_index_params()
        index_params = {"nlist": 128} if index_type == "IVF_FLAT" else {}
        for field in fields:
            indexes.add_index(field, index_type=index_type, metric_type="L2", params=index_params)
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        yield generator.random((NQ, DIM), dtype=np.float32)


@pytest.mark.tags(CaseLabel.L0)
def test_list_and_cancel_search_on_single_proxy(single_proxy_client):
    app, node_id = single_proxy_client
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collection_name": collection}

    def records():
        result = app.list_running_requests(timeout=10, **filters)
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
            request_id = row.request_id
            assert isinstance(request_id, str) and request_id, row
            canceled = app.cancel_requests([request_id], reason=reason, timeout=10)
            assert len(canceled.node_results) == 1, canceled
            node = canceled.node_results[0]
            assert node.node_id == node_id and node.answered and not node.unimplemented, node
            assert [item.request_id for item in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message

        assert all(row.request_id != request_id for row in records())
        control = search(vectors[:1])
        assert len(control) == 1 and len(control[0]) == TOPK


@pytest.mark.tags(CaseLabel.L0)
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


@pytest.mark.tags(CaseLabel.L0)
def test_cancel_empty_ids_without_rpc(single_proxy_client, monkeypatch):
    app, _ = single_proxy_client
    rpc = Mock(side_effect=AssertionError("Invalid IDs reached CancelRequests RPC"))
    monkeypatch.setattr(app._get_connection()._stub, "CancelRequests", rpc)
    for ids in ([], None):
        with pytest.raises(ParamError) as error:
            app.cancel_requests(ids, timeout=10)
        assert error.value.code == 1, error.value
    rpc.assert_not_called()


@pytest.fixture
def running_request_proxy_clients(token):
    uris = environ.get("MILVUS_RUNNING_REQUEST_PROXY_URIS", "").split()
    if not uris:
        pytest.skip("Requires direct Proxy URIs in MILVUS_RUNNING_REQUEST_PROXY_URIS")
    assert len(uris) == 2 and len(set(uris)) == 2, uris
    with ExitStack() as resources:
        clients = []
        for uri in (uris[0], uris[0], uris[1]):
            client = MilvusClient(
                uri=uri,
                token=token,
                dedicated=True,
                grpc_options={"grpc.use_local_subchannel_pool": 1},
            )
            resources.callback(client.close)
            clients.append(client)
        yield tuple(clients)


@pytest.mark.tags(CaseLabel.ClusterOnly)
def test_list_and_cancel_search_across_proxies(running_request_proxy_clients):
    target_client, control_client, operator = running_request_proxy_clients
    collection = f"running_requests_cross_proxy_{uuid4().hex}"
    reason = f"cross-proxy-{uuid4().hex}"
    target_expr, control_expr = "id >= 0", "id >= -1"

    def answered_nodes(result):
        assert len(result.node_results) == 2, result
        assert all(node.answered and not node.unimplemented for node in result.node_results), result
        nodes = {node.node_id for node in result.node_results}
        assert len(nodes) == 2 and min(nodes) > 0, result
        return nodes

    def list_requests():
        result = operator.list_running_requests(collection_name=collection, timeout=10)
        assert result.complete, result
        return result

    def search(client, vectors, expr):
        return client.search(
            collection,
            vectors,
            anns_field="vector",
            filter=expr,
            limit=TOPK,
            search_params={"metric_type": "L2"},
            timeout=90,
        )

    with search_collection(target_client, collection) as vectors:
        expected = search(control_client, vectors[:1], control_expr)[0]
        assert len(expected) == TOPK
        control_vectors = np.repeat(vectors[:1], NQ, axis=0)
        start = Barrier(2)

        def concurrent_search(client, data, expr):
            start.wait(timeout=10)
            return search(client, data, expr)

        with ThreadPoolExecutor(max_workers=2) as pool:
            target = pool.submit(concurrent_search, target_client, vectors, target_expr)
            control = pool.submit(concurrent_search, control_client, control_vectors, control_expr)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                listed = list_requests()
                nodes = answered_nodes(listed)
                matches = [row for row in listed.requests if row.expr in (target_expr, control_expr)]
                if {row.expr for row in matches} == {target_expr, control_expr}:
                    assert len(matches) == 2, matches
                    break
                if target.done() or control.done():
                    for call in (target, control):
                        if call.done():
                            call.result()
                    pytest.fail("A Search completed before both appeared in the same List response")
                sleep(0.02)
            else:
                pytest.fail("List did not capture both in-flight searches within 30 seconds")

            target_row, control_row = sorted(matches, key=lambda row: row.expr != target_expr)
            assert target_row.proxy_id == control_row.proxy_id and target_row.proxy_id in nodes, matches
            for row in matches:
                assert row.collection_name == collection and row.type == "Search", row
                assert row.nq == NQ and row.topk == TOPK and row.cancellable, row
                assert isinstance(row.request_id, str) and row.request_id, row
            assert target_row.request_id != control_row.request_id
            assert not target.done() and not control.done(), "Both searches must be in flight when sending Cancel"

            canceled = operator.cancel_requests([target_row.request_id], reason=reason, timeout=10)
            assert answered_nodes(canceled) == nodes
            assert [row.request_id for row in canceled.canceled] == [target_row.request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                target.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message
            actual = control.result(timeout=90)
            assert len(actual) == NQ
            expected_ids = [hit["id"] for hit in expected]
            expected_distances = pytest.approx([hit["distance"] for hit in expected])
            for hits in actual:
                assert [hit["id"] for hit in hits] == expected_ids
                assert [hit["distance"] for hit in hits] == expected_distances

        remaining = list_requests()
        assert answered_nodes(remaining) == nodes
        assert all(row.request_id != target_row.request_id for row in remaining.requests)


@pytest.fixture
def management_clients(host, port, token):
    """Use the configured endpoint for both clients, including on Standalone."""
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=f"http://{host}:{port}",
                token=token,
                dedicated=True,
                grpc_options={"grpc.use_local_subchannel_pool": 1},
            )
            resources.callback(client.close)
            clients.append(client)
        yield tuple(clients)


def search_for_management(client, collection, vectors, expr):
    return client.search(
        collection,
        vectors,
        anns_field="vector",
        filter=expr,
        limit=TOPK,
        search_params={"metric_type": "L2"},
        timeout=90,
    )


def management_records(operator, **filters):
    result = operator.list_running_requests(timeout=10, **filters)
    assert result.complete and result.node_results, result
    return result.requests


def wait_for_requests(operator, collection, calls, request_type="Search"):
    deadline = monotonic() + 30
    while monotonic() < deadline:
        matches = [
            row for row in management_records(operator, collection_name=collection)
            if row.type == request_type and row.expr in calls
        ]
        if {row.expr for row in matches} == calls.keys():
            assert len(matches) == len(calls), matches
            return {row.expr: row for row in matches}
        for call in calls.values():
            if call.done():
                call.result()
                pytest.fail(f"{request_type} completed before List captured all expected requests")
        sleep(0.02)
    pytest.fail("List did not capture all expected requests within 30 seconds")


@pytest.mark.tags(CaseLabel.L1)
def test_list_filters_on_configured_endpoint(management_clients):
    app, operator = management_clients
    collection = f"running_requests_filters_{uuid4().hex}"
    expr = "id >= 0"

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search_for_management, app, collection, vectors, expr)
        target = wait_for_requests(operator, collection, {expr: call})[expr]
        request_id = target.request_id
        assert target.db_name == "default" and target.collection_name == collection and target.user, target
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
        completed = pool.submit(search_for_management, app, collection, vectors, completed_expr)
        completed_id = wait_for_requests(operator, collection, {completed_expr: completed})[completed_expr].request_id
        assert len(completed.result(timeout=90)) == NQ
        assert all(
            row.request_id != completed_id for row in management_records(operator, collection_name=collection)
        )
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
        assert live_ids.isdisjoint(
            row.request_id for row in management_records(operator, collection_name=collection)
        )



@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("request_type", ["HybridSearch", "Query", "Search"], ids=["hybrid", "query", "ivf-flat"])
def test_cancel_dql_on_configured_endpoint(management_clients, request_type):
    # T02 covers HybridSearch and Query. T13 covers the IVF_FLAT Search path.
    app, operator = management_clients
    collection = f"running_requests_dql_{uuid4().hex}"
    fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
    index_type = "IVF_FLAT" if request_type == "Search" else "FLAT"
    query_limit = 12_000
    reason = f"dql-{uuid4().hex}"
    target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))
    nq = 2048 if request_type == "HybridSearch" else NQ

    with search_collection(app, collection, fields=fields, index_type=index_type) as vectors:
        def execute(client, expr, data):
            if request_type == "Query":
                return client.query(
                    collection, filter=expr, output_fields=["id", "vector"], limit=query_limit, timeout=90,
                )
            if request_type == "HybridSearch":
                requests = [
                    AnnSearchRequest(
                        data=data, anns_field=field, param={"metric_type": "L2"}, limit=TOPK, expr=expr,
                    )
                    for field in fields
                ]
                return client.hybrid_search(collection, requests, RRFRanker(), limit=TOPK, timeout=90)
            return client.search(
                collection, data, anns_field="vector", filter=expr, limit=TOPK,
                search_params={"metric_type": "L2", "params": {"nprobe": 128}}, timeout=90,
            )

        # Repeating the control vector keeps the workload concurrent while a
        # single-vector call provides an independent baseline for every hit set.
        if request_type != "Query":
            baseline = execute(app, control_expr, vectors[:1])[0]
            assert len(baseline) == TOPK
            expected_ids = [hit["id"] for hit in baseline]
            expected_scores = pytest.approx([hit["distance"] for hit in baseline])
        start = Barrier(2)

        def invoke(expr, data):
            start.wait(timeout=10)
            return execute(app, expr, data)

        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = {
                target_expr: pool.submit(invoke, target_expr, vectors[:nq]),
                control_expr: pool.submit(invoke, control_expr, np.repeat(vectors[:1], nq, axis=0)),
            }
            live = wait_for_requests(operator, collection, calls, request_type)
            target, control = live[target_expr], live[control_expr]
            assert target.request_id != control.request_id
            for row in live.values():
                assert row.cancellable and row.collection_name == collection, row
                if request_type != "Query":
                    assert row.nq == nq * len(fields) and row.topk == TOPK, row
            assert not any(call.done() for call in calls.values()), "Both calls must be in flight before Cancel"

            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [target.request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                calls[target_expr].result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message

            result = calls[control_expr].result(timeout=90)
            if request_type == "Query":
                assert sorted(row["id"] for row in result) == list(range(1, 2 * query_limit, 2))
                assert all(len(row["vector"]) == DIM and all(map(isfinite, row["vector"])) for row in result)
            else:
                assert len(result) == nq
                for hits in result:
                    assert [hit["id"] for hit in hits] == expected_ids
                    assert [hit["distance"] for hit in hits] == expected_scores

        remaining = management_records(operator, collection_name=collection)
        assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining)


@pytest.mark.tags(CaseLabel.RBAC)
def test_running_request_permissions_are_independent_on_configured_endpoint(host, port, token):
    # Use the existing auth-enabled CI lane and its standard test credentials.
    uri = f"http://{host}:{port}"
    suffix = uuid4().hex
    collection = f"running_requests_rbac_{suffix}"
    username, role = f"rr_user_{suffix}", f"rr_role_{suffix}"
    password = f"Rr_{suffix[:12]}!"
    unknown_id = f"unknown_{suffix}"
    with ExitStack() as resources:
        admin = MilvusClient(uri=uri, token=token or "root:Milvus", dedicated=True)
        resources.callback(admin.close)
        admin.create_role(role, timeout=10)
        resources.callback(admin.drop_role, role, timeout=10)
        admin.create_user(username, password, timeout=10)
        resources.callback(admin.drop_user, username, timeout=10)
        admin.grant_role(username, role, timeout=10)
        resources.callback(admin.revoke_role, username, role, timeout=10)
        operator = MilvusClient(uri=uri, token=f"{username}:{password}", dedicated=True)
        resources.callback(operator.close)

        with search_collection(admin, collection) as vectors:
            admin_name = (token or "root:Milvus").split(":", 1)[0]
            with pytest.raises(MilvusException) as denied:
                operator.list_running_requests(collection_name=collection, user=admin_name, timeout=10)
            assert denied.value.code == 1401

            admin.grant_privilege_v2(role, "ListRunningRequests", "*", "*", timeout=10)
            resources.callback(admin.revoke_privilege_v2, role, "ListRunningRequests", "*", "*", timeout=10)
            deadline = monotonic() + 30
            while True:
                try:
                    management_records(operator, collection_name=collection, user=admin_name)
                    break
                except MilvusException as error:
                    assert error.code == 1401 and monotonic() < deadline, error
                    sleep(0.25)

            expr = "id >= 0"
            with ThreadPoolExecutor(max_workers=1) as pool:
                call = pool.submit(search_for_management, admin, collection, vectors, expr)
                row = wait_for_requests(operator, collection, {expr: call})[expr]
                assert row.user == admin_name, row
                masked = operator.cancel_requests([row.request_id, unknown_id], timeout=10)
                assert set(masked.not_found) == {row.request_id, unknown_id}, masked
                assert not masked.canceled and not masked.undetermined, masked
                with pytest.raises(MilvusException) as denied:
                    operator.cancel_requests([row.request_id], user=admin_name, timeout=10)
                assert denied.value.code == 1401
                assert not call.done(), "The admin request must remain active after permission denial"
                canceled = admin.cancel_requests([row.request_id], timeout=10)
                assert [record.request_id for record in canceled.canceled] == [row.request_id], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=60)
                assert error.value.code == 3002
