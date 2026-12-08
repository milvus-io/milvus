"""Standard CI coverage for viewing and canceling running requests."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from threading import Barrier, Event
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import grpc
import numpy as np
import pytest
import requests
from common.common_type import CaseLabel
from common.running_requests import (
    NQ,
    ROWS,
    TOPK,
    assert_running_request_owner_answer,
    dql_rpc_attempts,
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from common.running_requests import (
    check_cancel_external_dql as check_cancel_external_dql,
)
from common.running_requests import (
    check_cancel_iterator_batch_preserves_independent_iterator as check_cancel_iterator_batch_preserves_independent_iterator,
)
from common.running_requests import (
    check_cancel_search_on_evolved_or_mapped_schema as check_cancel_search_on_evolved_or_mapped_schema,
)
from common.running_requests import (
    check_cancel_search_on_specialized_index as check_cancel_search_on_specialized_index,
)
from common.running_requests import (
    check_cancel_struct_array_dql as check_cancel_struct_array_dql,
)
from common.running_requests import (
    check_rest_cancel_struct_array_dql as check_rest_cancel_struct_array_dql,
)
from common.running_requests import (
    check_rest_manage_indexed_search as check_rest_manage_indexed_search,
)
from common.running_requests import (
    external_prefix as external_prefix,
)
from common.running_requests import (
    indexed_search as indexed_search,
)
from common.running_requests import (
    indexed_searches as indexed_searches,
)
from common.running_requests import (
    management_clients as management_clients,
)
from common.running_requests import (
    minio_env as minio_env,
)
from common.running_requests import (
    running_request_external_collection as running_request_external_collection,
)
from common.running_requests import (
    running_request_schema_collection as running_request_schema_collection,
)
from common.running_requests import (
    running_request_struct_collection as running_request_struct_collection,
)
from common.running_requests import (
    running_requests_endpoint as running_requests_endpoint,
)
from pymilvus import AnnSearchRequest, AsyncMilvusClient, MilvusClient, MilvusException, RRFRanker
from pymilvus.exceptions import ParamError


@pytest.fixture
def single_proxy_client(management_clients):
    app, _ = management_clients
    listed = app.list_running_requests(collection_name=f"missing_{uuid4().hex}", timeout=10)
    ids = [node.node_id for node in listed.node_results]
    assert listed.complete and all(type(node_id) is int and node_id > 0 for node_id in ids), listed
    assert len(set(ids)) == len(ids), listed
    if len(ids) > 1:
        pytest.skip("Requires a single Proxy")
    yield app, single_node_id(listed)


def single_node_id(result):
    nodes = result.node_results
    assert result.complete, result
    assert len(nodes) == 1, result
    node = nodes[0]
    assert node.answered and not node.unimplemented, node
    assert type(node.node_id) is int and node.node_id > 0, node
    return node.node_id


@pytest.fixture(scope="module")
def expression_collection(request):
    from contextlib import ExitStack

    from pymilvus import MilvusClient

    uri = (
        request.config.getoption("--uri")
        or f"http://{request.config.getoption('--host')}:{request.config.getoption('--port')}"
    )
    token = request.config.getoption("--token")
    collection = f"running_requests_expression_{uuid4().hex}"
    with ExitStack() as resources:
        app = MilvusClient(uri=uri, token=token, dedicated=True)
        resources.callback(app.close)
        operator = MilvusClient(uri=uri, token=token, dedicated=True)
        resources.callback(operator.close)
        vectors = resources.enter_context(search_collection(app, collection))
        yield app, operator, collection, vectors


class TestRunningRequestsLifecycle:
    @pytest.mark.tags(CaseLabel.L0)
    def test_list_and_cancel_search_on_single_proxy(self, single_proxy_client, management_clients, monkeypatch):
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

            remaining = records()
            assert not remaining, remaining
            assert len(attempts) == 1, attempts
            control_before = len(attempts)
            control = search(vectors[:1])
            assert len(attempts) - control_before == 1, "Control Search must use one RPC"
            assert len(control) == len(baseline) == 1
            for actual, expected in zip(control, baseline):
                assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
                assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in expected])

    @pytest.mark.tags(CaseLabel.L1)
    def test_list_empty_result_and_cancel_unknown_id(self, single_proxy_client):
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
    def test_cancel_empty_ids_without_rpc(self, single_proxy_client, monkeypatch):
        app, _ = single_proxy_client
        rpc = Mock(side_effect=AssertionError("Invalid IDs reached CancelRequests RPC"))
        monkeypatch.setattr(app._get_connection()._stub, "CancelRequests", rpc)
        for ids in ([], None):
            with pytest.raises(ParamError) as error:
                app.cancel_requests(ids, timeout=10)
            assert error.value.code == 1, error.value
        rpc.assert_not_called()

    @pytest.mark.tags(CaseLabel.L1)
    def test_list_filters_on_configured_endpoint(self, management_clients):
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
                records = management_records(operator, owning_proxy_id=target.proxy_id, **filters)
                assert all(row.request_id != request_id for row in records), filters
            assert not call.done(), "Search completed during the filter checks"
            reason = f"filters-{uuid4().hex}"
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [request_id], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message

    @pytest.mark.tags(CaseLabel.L1)
    def test_cancel_batch_classifies_live_completed_and_unknown_ids(self, management_clients):
        app, operator = management_clients
        collection = f"running_requests_batch_{uuid4().hex}"
        completed_expr = "id >= 0"
        live_exprs = ("id % 2 == 0", "id >= 0 and id % 2 == 0")
        control_expr = "id % 2 == 1"
        expressions = (*live_exprs, control_expr)
        missing_id = f"unknown_{uuid4().hex}"
        reason = f"batch-{uuid4().hex}"

        with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=len(expressions)) as pool:
            baseline = search_for_management(app, collection, vectors[:1], completed_expr)
            assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
            completed_vectors = np.repeat(vectors[:1], 128, axis=0)
            completed = pool.submit(search_for_management, app, collection, completed_vectors, completed_expr)
            completed_row = wait_for_requests(operator, collection, {completed_expr: completed})[completed_expr]
            completed_id = completed_row.request_id
            completed_results = completed.result(timeout=90)
            assert len(completed_results) == len(completed_vectors) == 128
            for hits in completed_results:
                expected = baseline[0]
                assert [hit["id"] for hit in hits] == [hit["id"] for hit in expected]
                assert [hit["distance"] for hit in hits] == pytest.approx([hit["distance"] for hit in expected])
            assert not management_records(
                operator, owning_proxy_id=completed_row.proxy_id, collection_name=collection
            ), "The completed Search left a request registered"
            (control_baseline,) = search_for_management(app, collection, vectors[:1], control_expr)
            expected_ids = [hit["id"] for hit in control_baseline]
            assert len(set(expected_ids)) == len(expected_ids) == TOPK
            assert all(pk >= 0 and pk % 2 == 1 for pk in expected_ids), expected_ids
            expected_scores = pytest.approx([hit["distance"] for hit in control_baseline])
            control_vectors = np.repeat(vectors[:1], len(vectors), axis=0)
            start = Barrier(len(expressions))

            def live_search(expr):
                start.wait(timeout=10)
                data = control_vectors if expr == control_expr else vectors
                return search_for_management(app, collection, data, expr)

            with dql_rpc_attempts(app) as attempts:
                calls = {expr: pool.submit(live_search, expr) for expr in expressions}
                live = wait_for_requests(operator, collection, calls)
                observed_ids = {row.request_id for row in live.values()}
                assert len(observed_ids) == len(expressions) and completed_id not in observed_ids
                live_ids = {live[expr].request_id for expr in live_exprs}
                assert not any(call.done() for call in calls.values()), "Search completed before batch Cancel"
                canceled = operator.cancel_requests(
                    [completed_id, *sorted(live_ids), missing_id], reason=reason, timeout=10
                )
                for owner in {completed_row.proxy_id, *(live[expr].proxy_id for expr in live_exprs)}:
                    assert_running_request_owner_answer(canceled, owner)
                assert len(canceled.canceled) == len(live_ids), canceled
                assert {row.request_id for row in canceled.canceled} == live_ids, canceled
                assert len(canceled.not_found) == 2 and set(canceled.not_found) == {completed_id, missing_id}, canceled
                assert not canceled.undetermined, canceled
                for expr in live_exprs:
                    with pytest.raises(MilvusException) as error:
                        calls[expr].result(timeout=60)
                    assert error.value.code == 3002 and reason in error.value.message
                control_results = calls[control_expr].result(timeout=90)
                assert attempts[control_expr] == 1, f"Control Search was sent {attempts[control_expr]} times"
                assert len(control_results) == len(control_vectors)
                for hits in control_results:
                    assert [hit["id"] for hit in hits] == expected_ids
                    assert [hit["distance"] for hit in hits] == expected_scores

            remaining = operator.list_running_requests(collection_name=collection, timeout=10)
            assert remaining.complete and remaining.node_results, remaining
            for proxy_id in {row.proxy_id for row in live.values()}:
                assert_running_request_owner_answer(remaining, proxy_id)
            assert not remaining.requests, remaining


class TestRunningRequestsAsync:
    @pytest.mark.tags(CaseLabel.L1)
    def test_async_list_and_cancel_search_without_retry(
        self, running_requests_endpoint, host, port, token, management_clients, monkeypatch
    ):
        app, _ = management_clients
        collection = f"running_requests_async_{uuid4().hex}"
        reason = f"async-cancel-{uuid4().hex}"
        uri = f"{running_requests_endpoint}"

        async def exercise(vectors):
            async with AsyncExitStack() as resources:
                connection_options = dict(
                    uri=uri, token=token, dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1}
                )
                caller = AsyncMilvusClient(**connection_options)
                resources.push_async_callback(caller.close)
                operator = AsyncMilvusClient(**connection_options)
                resources.push_async_callback(operator.close)

                caller_handler = await caller._get_connection()
                operator_handler = await operator._get_connection()
                assert caller_handler is not operator_handler

                def unexpected_cancel_rpc(*args, **kwargs):
                    pytest.fail("Empty IDs must be rejected before issuing a Cancel RPC")

                with monkeypatch.context() as patch:
                    patch.setattr(operator_handler._async_stub, "CancelRequests", unexpected_cancel_rpc)
                    with pytest.raises(ParamError) as invalid:
                        await operator.cancel_requests([], timeout=10)
                assert invalid.value.code == 1

                options = dict(anns_field="vector", limit=TOPK, search_params={"metric_type": "L2"})
                baseline = await caller.search(collection, vectors[:1], timeout=90, **options)
                assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
                search_stub = caller_handler._async_stub
                search_rpc = search_stub.Search
                attempts = []

                def counted_search(*args, **kwargs):
                    attempts.append(1)
                    return search_rpc(*args, **kwargs)

                monkeypatch.setattr(search_stub, "Search", counted_search)

                async def records(*, owning_proxy_id=None):
                    result = await operator.list_running_requests(collection_name=collection, timeout=10)
                    assert result.complete and result.node_results, result
                    if owning_proxy_id is not None:
                        assert_running_request_owner_answer(result, owning_proxy_id)
                    return result.requests

                search = asyncio.create_task(
                    caller.search(
                        collection,
                        vectors,
                        anns_field="vector",
                        limit=TOPK,
                        search_params={"metric_type": "L2"},
                        timeout=90,
                    )
                )
                try:
                    deadline = asyncio.get_running_loop().time() + 30
                    while asyncio.get_running_loop().time() < deadline:
                        rows = await records()
                        if rows:
                            assert len(rows) == 1, rows
                            break
                        if search.done():
                            await search
                            pytest.fail("Search completed before async List captured it")
                        await asyncio.sleep(0.02)
                    else:
                        pytest.fail("Async List did not capture the Search")

                    owning_proxy_id = rows[0].proxy_id
                    row = rows[0].to_dict()
                    request_id = row["request_id"]
                    assert isinstance(request_id, str) and request_id
                    assert row["type"] == "Search" and row["nq"] == NQ and row["topk"] == TOPK
                    assert type(row["elapsed_ms"]) is int and row["elapsed_ms"] >= 0
                    assert isinstance(row["task_ids"], list) and all(type(task) is int for task in row["task_ids"])
                    canceled = await operator.cancel_requests([request_id], reason=reason, timeout=10)
                    assert [item.request_id for item in canceled.canceled] == [request_id], canceled
                    assert canceled.not_found == canceled.undetermined == [], canceled
                    with pytest.raises(MilvusException) as error:
                        await search
                    assert error.value.code == 3002 and reason in error.value.message
                    assert len(attempts) == 1
                    remaining = await records(owning_proxy_id=owning_proxy_id)
                    assert not remaining, remaining
                    control_attempts_before = len(attempts)
                    control = await caller.search(collection, vectors[:1], timeout=90, **options)
                    assert len(attempts) - control_attempts_before == 1, "Async control Search was retransmitted"
                    assert len(control) == len(baseline) == 1
                    for actual, expected in zip(control, baseline):
                        assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
                        assert [hit["distance"] for hit in actual] == pytest.approx(
                            [hit["distance"] for hit in expected]
                        )
                finally:
                    if not search.done():
                        search.cancel()
                        await asyncio.gather(search, return_exceptions=True)

        with search_collection(app, collection) as vectors:
            asyncio.run(exercise(vectors))


class TestRunningRequestsClientExit:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("exit_kind", ["deadline", "client-cancel", "disconnect"])
    def test_client_exit_removes_running_request(self, exit_kind, management_clients, monkeypatch):
        app, operator = management_clients
        collection = f"running_requests_client_exit_{uuid4().hex}"
        expr = "id >= 0"
        trace_id = uuid4().hex
        handler = app._get_connection()
        original = handler._stub.Search
        ready = Event()
        calls = []
        deadline_seconds = 3
        rpc_durations = []

        def capture(*args, **kwargs):
            kwargs["timeout"] = deadline_seconds if exit_kind == "deadline" else 90
            started = monotonic()
            call = original.future(*args, **kwargs)
            calls.append(call)
            ready.set()
            try:
                return call.result()
            finally:
                rpc_durations.append(monotonic() - started)

        rows = 3 * ROWS if exit_kind == "deadline" else ROWS
        with search_collection(operator, collection, rows=rows) as vectors, monkeypatch.context() as patch:
            patch.setattr(handler._stub, "Search", capture)
            with ThreadPoolExecutor(max_workers=1) as pool:
                search = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace_id)
                assert ready.wait(30), "Search RPC was not issued"
                if exit_kind == "deadline":
                    observation_deadline = monotonic() + deadline_seconds
                    while monotonic() < observation_deadline and not search.done():
                        matches = [
                            row
                            for row in management_records(operator, collection_name=collection)
                            if row.type == "Search" and row.expr == expr and row.trace_id == trace_id
                        ]
                        if matches and not calls[0].done():
                            (row,) = matches
                            break
                        sleep(0.02)
                    else:
                        pytest.fail("List did not observe the Search before the client deadline")
                else:
                    row = wait_for_requests(operator, collection, {expr: search})[expr]
                assert row.cancellable and row.trace_id == trace_id, row
                if exit_kind == "client-cancel":
                    assert calls[0].cancel()
                elif exit_kind == "disconnect":
                    original_call = calls[0]
                    assert not original_call.done(), "Original Search RPC ended before disconnect"
                    handler._channel.close()
                    with pytest.raises((grpc.RpcError, grpc.FutureCancelledError)) as disconnected:
                        original_call.result(timeout=10)
                    if isinstance(disconnected.value, grpc.RpcError):
                        assert disconnected.value.code() == grpc.StatusCode.CANCELLED, disconnected.value

                with pytest.raises((grpc.RpcError, grpc.FutureCancelledError, MilvusException)) as failure:
                    search.result(timeout=95)
                error = failure.value
                if exit_kind == "deadline":
                    with pytest.raises(grpc.RpcError) as wire_failure:
                        calls[0].result(timeout=10)
                    assert wire_failure.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED, wire_failure.value
                    (elapsed,) = rpc_durations
                    assert elapsed >= deadline_seconds - 0.05, (
                        f"Search ended after {elapsed:.3f}s, before the {deadline_seconds}s client deadline"
                    )
                    if isinstance(error, grpc.RpcError):
                        assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                    else:
                        assert isinstance(error, MilvusException) and error.code == 10001, error
                        assert "context deadline exceeded" in str(error).lower(), error
                elif exit_kind == "client-cancel":
                    assert isinstance(error, MilvusException) and error.code == 1, error
                    assert isinstance(error.__cause__, grpc.FutureCancelledError), error
                else:
                    if isinstance(error, MilvusException):
                        assert error.code == 1, error
                        error = error.__cause__
                    if isinstance(error, grpc.RpcError):
                        assert error.code() == grpc.StatusCode.CANCELLED, error
                    else:
                        assert isinstance(error, grpc.FutureCancelledError) or (
                            isinstance(error, ValueError) and "Channel closed" in str(error)
                        ), error
            if exit_kind != "disconnect":
                assert len(calls) == 1
            deadline = monotonic() + 10
            while monotonic() < deadline:
                remaining = management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
                if not remaining:
                    break
                sleep(0.02)
            else:
                pytest.fail(
                    f"Requests remained registered after {exit_kind}: {[item.request_id for item in remaining]}"
                )


class TestRunningRequestsDatabaseScope:
    @pytest.mark.tags(CaseLabel.L1)
    def test_rest_list_database_scope_with_same_named_collections(
        self, running_requests_endpoint, management_clients, host, port, token
    ):
        default, operator = management_clients
        uri = f"{running_requests_endpoint}"
        db = f"running_requests_db_{uuid4().hex}"
        collection = f"running_requests_same_name_{uuid4().hex}"
        expr = "id >= 0"
        traces = {name: uuid4().hex for name in ("default", db)}
        reasons = {name: f"db-scope-{trace}" for name, trace in traces.items()}
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        def records(payload, *, header_db=None, expected_owners=()):
            request_headers = {**headers, **({"DB-Name": header_db} if header_db else {})}
            response = requests.post(
                f"{uri}/v2/vectordb/requests/running/list",
                headers=request_headers,
                json={"collectionName": collection, **payload},
                timeout=10,
            )
            response.raise_for_status()
            body = response.json()
            assert body["code"] == 0, body
            result = body["data"]
            assert result["nodeResults"] and all(
                node["code"] == 0 and not node["unimplemented"] for node in result["nodeResults"]
            ), result
            node_ids = [node["nodeId"] for node in result["nodeResults"]]
            assert len(node_ids) == len(set(node_ids)), result
            assert set(expected_owners) <= set(node_ids), result
            return result["requests"] or []

        default.create_database(db, timeout=30)
        try:
            other = MilvusClient(uri=uri, token=token, db_name=db, dedicated=True)
            try:
                with (
                    search_collection(default, collection) as first_vectors,
                    search_collection(other, collection) as second_vectors,
                    ThreadPoolExecutor(max_workers=2) as pool,
                ):
                    barrier = Barrier(2, timeout=10)

                    def invoke(client, vectors, trace_id):
                        barrier.wait()
                        return client.search(
                            collection,
                            vectors,
                            anns_field="vector",
                            filter=expr,
                            limit=TOPK,
                            search_params={"metric_type": "L2"},
                            timeout=90,
                            client_request_id=trace_id,
                        )

                    calls = {
                        "default": pool.submit(invoke, default, first_vectors, traces["default"]),
                        db: pool.submit(invoke, other, second_vectors, traces[db]),
                    }
                    deadline = monotonic() + 30
                    while monotonic() < deadline:
                        rows = records({})
                        if {row["dbName"] for row in rows} == calls.keys():
                            assert len(rows) == len(calls), rows
                            break
                        for call in calls.values():
                            if call.done():
                                call.result()
                                pytest.fail("Search completed before both databases appeared in the same List")
                        sleep(0.02)
                    else:
                        pytest.fail("Unscoped List did not find both same-name collections")
                    for row in rows:
                        assert row["type"] == "Search" and row["nq"] == NQ and row["collectionName"] == collection
                    assert {row["dbName"]: row["traceId"] for row in rows} == traces, rows
                    ids = {row["dbName"]: row["requestId"] for row in rows}
                    assert len(set(ids.values())) == 2
                    owners = {row["proxyId"] for row in rows}
                    for name, header_db in (("default", None), (db, "default")):
                        scoped = records({"dbName": name}, header_db=header_db, expected_owners=owners)
                        assert [(row["dbName"], row["traceId"], row["requestId"]) for row in scoped] == [
                            (name, traces[name], ids[name])
                        ], scoped
                    assert not any(call.done() for call in calls.values())

                    for name, request_id in ids.items():
                        cancel = operator.cancel_requests([request_id], reason=reasons[name], timeout=10)
                        assert [row.request_id for row in cancel.canceled] == [request_id], cancel
                        assert not cancel.not_found and not cancel.undetermined, cancel
                    for name, call in calls.items():
                        with pytest.raises(MilvusException) as failure:
                            call.result(timeout=90)
                        assert failure.value.code == 3002, failure.value
                        assert reasons[name] in failure.value.message, (
                            f"Search from {name} received the wrong cancel reason"
                        )
                    assert not records({}, expected_owners=owners)
            finally:
                other.close()
        finally:
            default.drop_database(db, timeout=30)


class TestRunningRequestsDQL:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        ("request_type", "index_type"),
        [
            pytest.param("HybridSearch", "FLAT", id="hybrid"),
            pytest.param("Query", "FLAT", id="query"),
            pytest.param("Search", "FLAT", id="flat"),
            pytest.param("Search", "IVF_FLAT", id="ivf-flat"),
        ],
    )
    def test_cancel_dql_on_configured_endpoint(self, management_clients, request_type, index_type):
        app, operator = management_clients
        collection = f"running_requests_dql_{uuid4().hex}"
        fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
        query_limit = 12_000
        reason = f"dql-{uuid4().hex}"
        target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))
        nq = 2048 if request_type == "HybridSearch" else NQ

        expected_vectors = {}

        def record_control_vectors(batch):
            expected_vectors.update(
                (row["id"], row["vector"]) for row in batch if row["id"] < 2 * query_limit and row["id"] % 2
            )

        with search_collection(
            app,
            collection,
            fields=fields,
            index_type=index_type,
            on_insert=record_control_vectors if request_type == "Query" else None,
        ) as vectors:
            if index_type == "IVF_FLAT":
                segments = app.list_loaded_segments(collection, timeout=10)
                assert segments and all(
                    segment.state_name == "Sealed" and segment.index_id > 0 for segment in segments
                ), segments

            def execute(client, expr, data):
                if request_type == "Query":
                    return client.query(
                        collection,
                        filter=expr,
                        output_fields=["id", "vector"],
                        limit=query_limit,
                        timeout=90,
                    )
                if request_type == "HybridSearch":
                    requests = [
                        AnnSearchRequest(
                            data=data,
                            anns_field=field,
                            param={"metric_type": "L2"},
                            limit=TOPK,
                            expr=expr,
                        )
                        for field in fields
                    ]
                    return client.hybrid_search(collection, requests, RRFRanker(k=60), limit=TOPK, timeout=90)
                return client.search(
                    collection,
                    data,
                    anns_field="vector",
                    filter=expr,
                    limit=TOPK,
                    search_params={"metric_type": "L2", "params": {"nprobe": 128} if index_type == "IVF_FLAT" else {}},
                    timeout=90,
                )

            # Repeating the control vector keeps the workload concurrent while a
            # single-vector call provides an independent baseline for every hit set.
            if request_type != "Query":
                baseline = execute(app, control_expr, vectors[:1])[0]
                assert len(baseline) == TOPK
                expected_ids = [hit["id"] for hit in baseline]
                assert len(set(expected_ids)) == TOPK, expected_ids
                assert all(0 <= pk < 2 * query_limit and pk % 2 == 1 for pk in expected_ids), expected_ids
                if request_type == "HybridSearch":
                    fused = {}
                    for field in fields:
                        (branch,) = app.search(
                            collection,
                            vectors[:1],
                            anns_field=field,
                            filter=control_expr,
                            limit=TOPK,
                            search_params={"metric_type": "L2"},
                            timeout=90,
                        )
                        assert len(branch) == len({hit["id"] for hit in branch}) == TOPK
                        for rank, hit in enumerate(branch, start=1):
                            pk = hit["id"]
                            fused[pk] = fused.get(pk, 0.0) + 1.0 / (60 + rank)
                    assert [hit["distance"] for hit in baseline] == pytest.approx(
                        sorted(fused.values(), reverse=True)[:TOPK]
                    )
                    for hit in baseline:
                        assert hit["id"] in fused and hit["distance"] == pytest.approx(fused[hit["id"]]), hit
                expected_scores = pytest.approx([hit["distance"] for hit in baseline])
            start = Barrier(2)

            def invoke(expr, data):
                start.wait(timeout=10)
                return execute(app, expr, data)

            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
                calls = {
                    target_expr: pool.submit(invoke, target_expr, vectors[:nq]),
                    control_expr: pool.submit(invoke, control_expr, np.repeat(vectors[:1], nq, axis=0)),
                }
                live = wait_for_requests(operator, collection, calls, request_type)
                target, control = live[target_expr], live[control_expr]
                assert target.request_id != control.request_id
                for row in live.values():
                    assert row.cancellable and row.collection_name == collection, row
                    expected_metadata = (0, query_limit) if request_type == "Query" else (nq * len(fields), TOPK)
                    assert (row.nq, row.topk) == expected_metadata, row
                assert not any(call.done() for call in calls.values()), "Both calls must be in flight before Cancel"

                canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
                assert [row.request_id for row in canceled.canceled] == [target.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                (snapshot,) = canceled.canceled
                assert (snapshot.nq, snapshot.topk) == (target.nq, target.topk), snapshot
                with pytest.raises(MilvusException) as error:
                    calls[target_expr].result(timeout=60)
                assert error.value.code == 3002 and reason in error.value.message

                result = calls[control_expr].result(timeout=90)
                assert attempts[control_expr] == 1, dict(attempts)
                if request_type == "Query":
                    assert sorted(row["id"] for row in result) == list(range(1, 2 * query_limit, 2))
                    for row in result:
                        assert row["vector"] == expected_vectors[row["id"]], f"Wrong vector for ID {row['id']}"
                else:
                    assert len(result) == nq
                    for hits in result:
                        assert [hit["id"] for hit in hits] == expected_ids
                        assert [hit["distance"] for hit in hits] == expected_scores

            remaining = operator.list_running_requests(collection_name=collection, timeout=10)
            assert remaining.complete, remaining
            for owner in {target.proxy_id, control.proxy_id}:
                assert_running_request_owner_answer(remaining, owner)
            assert not remaining.requests, remaining

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_nq_and_placeholders_do_not_leave_registered_requests(self, management_clients):
        from pymilvus.client.prepare import Prepare
        from pymilvus.grpc_gen import milvus_pb2

        app, operator = management_clients
        collection = f"running_requests_nq_{uuid4().hex}"
        stub = app._get_connection()._stub
        with search_collection(app, collection, rows=2) as vectors:
            request = Prepare.search_requests_with_expr(
                collection_name=collection,
                anns_field="vector",
                data=vectors[:2].tolist(),
                param={"metric_type": "L2"},
                limit=1,
            )
            positive = stub.Search(request, timeout=20)
            assert positive.status.code == 0 and positive.status.error_code == 0, positive.status

            def list_snapshot():
                result = operator.list_running_requests(collection_name=collection, timeout=10)
                assert result.complete and result.node_results, result
                node_ids = {node.node_id for node in result.node_results}
                assert len(node_ids) == len(result.node_results), result
                assert all(node.answered and not node.unimplemented for node in result.node_results), result
                return node_ids, result.requests

            expected_nodes, requests_before = list_snapshot()
            assert not requests_before, requests_before
            valid = request.placeholder_group
            cases = [
                ("nq-mismatch", 3, valid, "does not match"),
                ("no-placeholder", 2, b"", None),
                ("bad-top-level-tag", 2, b"\x00", "placeholder"),
                ("truncated-group", 2, b"\x0a\x05\x00", "placeholder"),
                ("bad-nested-tag", 2, b"\x0a\x01\x00", "placeholder"),
                ("bad-nested-wire-value", 2, b"\x0a\x02\x18\x80", "placeholder"),
                ("truncated-value", 2, b"\x0a\x03\x1a\x05\x00", "placeholder"),
                ("invalid-utf8-tag", 2, b"\x0a\x03\x0a\x01\xff", "placeholder"),
            ]
            for name, nq, payload, message in cases:
                malformed = milvus_pb2.SearchRequest()
                malformed.CopyFrom(request)
                malformed.nq, malformed.placeholder_group = nq, payload
                status = stub.Search(malformed, timeout=20).status
                assert status.code or status.error_code, (name, status)
                if name != "no-placeholder":
                    assert status.code == 1100, (name, status)
                if message:
                    assert message in status.reason.lower(), (name, status)
                nodes, remaining = list_snapshot()
                assert nodes == expected_nodes and not remaining, (name, nodes, expected_nodes, remaining)


class TestRunningRequestsDuplicateIDs:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_duplicate_live_cancel_id_and_post_exit_retry(
        self, running_requests_endpoint, transport, management_clients, host, port, token
    ):
        app, operator = management_clients
        collection = f"running_requests_duplicate_{uuid4().hex}"
        expr = "id >= 0"
        reason = f"duplicate-{uuid4().hex}"
        unknown = f"unknown_{uuid4().hex}"
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        def cancel(ids, owner):
            if transport == "python":
                result = operator.cancel_requests(ids, reason=reason, timeout=10)
                assert_running_request_owner_answer(result, owner)
                assert all(node.answered and not node.unimplemented for node in result.node_results), result
                return [(row.request_id, row.state) for row in result.canceled], result.not_found, result.undetermined
            response = requests.post(
                f"{running_requests_endpoint}/v2/vectordb/requests/running/cancel",
                headers=headers,
                json={"requestIds": ids, "reason": reason},
                timeout=10,
            )
            response.raise_for_status()
            body = response.json()
            assert body["code"] == 0, body
            data = body["data"]
            nodes = data["nodeResults"]
            assert sum(node["nodeId"] == owner for node in nodes) == 1, data
            assert all(node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]), data
            return (
                [(row["requestId"], row["state"]) for row in data["canceled"] or []],
                data["notFound"] or [],
                data["undetermined"] or [],
            )

        with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            row = wait_for_requests(operator, collection, {expr: call})[expr]
            request_id = row.request_id
            canceled, not_found, undetermined = cancel([request_id, request_id, unknown], row.proxy_id)
            assert [request for request, _ in canceled] == [request_id], canceled
            assert canceled[0][1] in {"Queued", "Running"}, canceled
            assert not_found == [unknown] and not undetermined, (not_found, undetermined)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            assert not management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            assert cancel([request_id, request_id], row.proxy_id) == ([], [request_id], [])


class TestRunningRequestsExternalCollection:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_cancel_external_dql(
        self,
        running_requests_endpoint,
        kind,
        transport,
        running_request_external_collection,
        management_clients,
        host,
        port,
        token,
    ):
        return check_cancel_external_dql(
            running_requests_endpoint=running_requests_endpoint,
            kind=kind,
            transport=transport,
            running_request_external_collection=running_request_external_collection,
            management_clients=management_clients,
            host=host,
            port=port,
            token=token,
        )


class TestRunningRequestsIndexes:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "indexed_search",
        [
            pytest.param(kind, marks=pytest.mark.xdist_group(f"running_request_index_{kind}"))
            for kind in ("binary", "sparse", "bm25")
        ],
        indirect=True,
    )
    def test_cancel_search_on_specialized_index(self, running_requests_endpoint, indexed_search):
        return check_cancel_search_on_specialized_index(
            running_requests_endpoint=running_requests_endpoint,
            indexed_search=indexed_search,
            management_transport="python",
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "indexed_search",
        [
            pytest.param(kind, marks=pytest.mark.xdist_group(f"running_request_index_{kind}"))
            for kind in ("binary", "sparse", "bm25", "ivf")
        ],
        indirect=True,
    )
    @pytest.mark.parametrize("query_transport", ["python", "rest"])
    def test_rest_manage_indexed_search(self, running_requests_endpoint, indexed_search, query_transport, token):
        return check_rest_manage_indexed_search(
            running_requests_endpoint=running_requests_endpoint,
            indexed_search=indexed_search,
            query_transport=query_transport,
            token=token,
            management_transport="rest",
        )


class TestRunningRequestsIterators:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    @pytest.mark.parametrize("kind", ["Search", "Query"], ids=["search-iterator", "query-iterator"])
    def test_cancel_iterator_batch_preserves_independent_iterator(
        self,
        running_requests_endpoint,
        kind,
        management_clients,
        monkeypatch,
        transport,
        host,
        port,
        token,
    ):
        return check_cancel_iterator_batch_preserves_independent_iterator(
            running_requests_endpoint=running_requests_endpoint,
            kind=kind,
            management_clients=management_clients,
            monkeypatch=monkeypatch,
            transport=transport,
            host=host,
            port=port,
            token=token,
        )


class TestRunningRequestsSchema:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("variant", ["mmap", "nullable", "add-field"])
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_cancel_search_on_evolved_or_mapped_schema(
        self,
        running_requests_endpoint,
        variant,
        transport,
        running_request_schema_collection,
        management_clients,
        host,
        port,
        token,
    ):
        return check_cancel_search_on_evolved_or_mapped_schema(
            running_requests_endpoint=running_requests_endpoint,
            variant=variant,
            transport=transport,
            running_request_schema_collection=running_request_schema_collection,
            management_clients=management_clients,
            host=host,
            port=port,
            token=token,
        )


class TestRunningRequestsSnapshots:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.xdist_group("running_request_expression_prefix")
    @pytest.mark.parametrize("boundary", [255, 256, 257, "utf8-at-254", "utf8-at-255"])
    def test_running_request_expression_prefix(
        self, running_requests_endpoint, boundary, host, port, token, expression_collection
    ):
        app, operator, collection, vectors = expression_collection
        if isinstance(boundary, int):
            expr = "id >= 0".ljust(boundary)
            assert len(expr.encode("utf-8")) == boundary
        else:
            offset = int(boundary.rsplit("-", 1)[1])
            expr = "id >= 0 and ".ljust(offset - 1) + '"你" == "你"'
            assert expr.encode("utf-8").index("你".encode()) == offset
        expected = expr.encode("utf-8")[:256].decode("utf-8", errors="ignore")
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            row = wait_for_requests(operator, collection, {expected: call})[expected]
            assert row.expr == expected
            response = requests.post(
                f"{running_requests_endpoint}/v2/vectordb/requests/running/list",
                headers=headers,
                json={"dbName": "default", "collectionName": collection},
                timeout=10,
            )
            response.raise_for_status()
            body = response.json()
            assert body["code"] == 0, body
            matching = [item for item in body["data"]["requests"] or [] if item["requestId"] == row.request_id]
            assert len(matching) == 1, body
            assert matching[0]["expr"] == expected
            assert len(matching[0]["expr"].encode("utf-8")) <= 256

            result = operator.cancel_requests([row.request_id], timeout=10)
            assert [item.request_id for item in result.canceled] == [row.request_id], result
            (snapshot,) = result.canceled
            assert snapshot.expr == expected and len(snapshot.expr.encode("utf-8")) <= 256, snapshot
            assert result.not_found == result.undetermined == [], result
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002
            assert all(
                item.request_id != row.request_id for item in management_records(operator, collection_name=collection)
            )


class TestRunningRequestsStructArray:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    def test_cancel_struct_array_dql(
        self,
        running_requests_endpoint,
        kind,
        management_clients,
        running_request_struct_collection,
        transport,
        host,
        port,
        token,
    ):
        return check_cancel_struct_array_dql(
            running_requests_endpoint=running_requests_endpoint,
            kind=kind,
            management_clients=management_clients,
            running_request_struct_collection=running_request_struct_collection,
            transport=transport,
            host=host,
            port=port,
            token=token,
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    def test_rest_cancel_struct_array_dql(
        self, running_requests_endpoint, kind, running_request_struct_collection, host, port, token
    ):
        return check_rest_cancel_struct_array_dql(
            running_requests_endpoint=running_requests_endpoint,
            kind=kind,
            running_request_struct_collection=running_request_struct_collection,
            host=host,
            port=port,
            token=token,
        )
