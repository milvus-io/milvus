"""Standard CI coverage for viewing and canceling running requests."""

import asyncio
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack
from os import getenv
from threading import Barrier, Event
from time import monotonic, sleep
from unittest.mock import Mock
from urllib.parse import urlsplit
from uuid import uuid4

import grpc
import numpy as np
import pytest
from common.common_type import CaseLabel
from common.running_requests import (
    NQ,
    ROWS,
    STRUCT_DIM,
    STRUCT_ROWS,
    TOPK,
    assert_ranked_control,
    assert_running_request_owner_answer,
    assert_struct_query_rows,
    dql_rpc_attempts,
    int64_value,
    load_running_request_schema_collection,
    management_call,
    management_records,
    post_running_requests_rest,
    prepare_running_request_external_collection,
    prepare_running_request_schema_collection,
    prepare_running_request_struct_collection,
    search_collection,
    search_for_management,
    validate_management_records,
    wait_for_requests,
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
    running_requests_endpoint as running_requests_endpoint,
)
from pymilvus import AnnSearchRequest, AsyncMilvusClient, DataType, MilvusClient, MilvusException, RRFRanker
from pymilvus.client.embedding_list import EmbeddingList
from pymilvus.client.utils import check_status
from pymilvus.exceptions import ParamError


@pytest.fixture
def single_proxy_client(management_clients):
    app, _ = management_clients
    listed = app.list_running_requests(collection_name=f"missing_{uuid4().hex}", timeout=10)
    validate_management_records(listed)
    assert all(type(node.node_id) is int for node in listed.node_results), listed
    if len(listed.node_results) > 1:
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


def running_requests_database(uri):
    return urlsplit(uri).path.strip("/").split("/", 1)[0] or "default"


class TestRunningRequestsLifecycle:
    @pytest.mark.tags(CaseLabel.L0)
    def test_list_and_cancel_search_on_single_proxy(
        self, single_proxy_client, management_clients, running_requests_endpoint
    ):
        app, node_id = single_proxy_client
        _, operator = management_clients
        collection = f"running_requests_{uuid4().hex}"
        filters = {"collection_name": collection}

        def records():
            result = operator.list_running_requests(timeout=10, **filters)
            assert single_node_id(result) == node_id
            return result.requests

        with search_collection(app, collection, rows=30_000) as vectors:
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
            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=1) as pool:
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
                assert (
                    row.db_name == running_requests_database(running_requests_endpoint) and row.proxy_id == node_id
                ), row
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
            assert sum(attempts.values()) == 1, attempts
            with dql_rpc_attempts(app) as control_attempts:
                control = search(vectors[:1])
            assert sum(control_attempts.values()) == 1, "Control Search must use one RPC"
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
    def test_list_filters_on_configured_endpoint(self, management_clients, running_requests_endpoint):
        app, operator = management_clients
        collection = f"running_requests_filters_{uuid4().hex}"
        expr = "id >= 0"

        with search_collection(app, collection, rows=30_000) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            target = wait_for_requests(operator, collection, {expr: call})[expr]
            request_id = target.request_id
            database = running_requests_database(running_requests_endpoint)
            assert target.db_name == database and target.collection_name == collection, target
            combined = {
                "db_name": database,
                "collection_name": collection,
                "user": target.user,
                "min_elapsed_ms": max(1, target.elapsed_ms),
            }
            for filters in (
                {"db_name": database},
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
                "min_elapsed_ms": 90_000,
            }.items():
                filters = {**combined, key: value}
                records = management_records(operator, owning_proxy_id=target.proxy_id, **filters)
                assert all(row.request_id != request_id for row in records), filters
            if operator_token := getenv("MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"):
                privileged = MilvusClient(uri=running_requests_endpoint, token=operator_token, dedicated=True)
                try:
                    missing_user = f"missing_{uuid4().hex}"
                    records = management_records(
                        privileged,
                        owning_proxy_id=target.proxy_id,
                        **{**combined, "user": missing_user},
                    )
                    assert all(row.request_id != request_id for row in records), records
                finally:
                    privileged.close()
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

        with (
            search_collection(app, collection, rows=30_000) as vectors,
            ThreadPoolExecutor(max_workers=len(expressions)) as pool,
        ):
            baseline = search_for_management(app, collection, vectors[:1], completed_expr)
            assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
            completed_vectors = np.repeat(vectors[:1], 128, axis=0)
            with dql_rpc_attempts(app) as completed_attempts:
                completed = pool.submit(search_for_management, app, collection, completed_vectors, completed_expr)
                completed_row = wait_for_requests(operator, collection, {completed_expr: completed})[completed_expr]
                completed_id = completed_row.request_id
                completed_results = completed.result(timeout=90)
                assert completed_attempts[completed_expr] == 1, (
                    "The completed Search must return from the RPC observed in List",
                    completed_attempts,
                )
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
            # The control runs to completion. Keep the targets larger so List
            # can observe both before they finish.
            control_nq = 4096
            control_vectors = np.repeat(vectors[:1], control_nq, axis=0)
            start = Barrier(len(expressions))

            control_timeout = 180

            traces = {expr: uuid4().hex for expr in live_exprs}

            def live_search(expr):
                start.wait(timeout=10)
                if expr != control_expr:
                    return search_for_management(app, collection, vectors, expr, client_request_id=traces[expr])
                started = monotonic()
                try:
                    return search_for_management(app, collection, control_vectors, expr, timeout=control_timeout)
                finally:
                    print(f"Batch cancel control Search elapsed: {monotonic() - started:.3f}s")

            with dql_rpc_attempts(app) as attempts:
                calls = {expr: pool.submit(live_search, expr) for expr in expressions}
                live = wait_for_requests(operator, collection, calls)
                observed_ids = {row.request_id for row in live.values()}
                assert len(observed_ids) == len(expressions) and completed_id not in observed_ids
                assert all(live[expr].trace_id == traces[expr] for expr in live_exprs), live
                targets = {live[expr].request_id: live[expr] for expr in live_exprs}
                live_ids = targets.keys()
                assert not any(call.done() for call in calls.values()), "Search completed before batch Cancel"
                canceled = operator.cancel_requests(
                    [completed_id, *sorted(live_ids), missing_id], reason=reason, timeout=10
                )
                for owner in {completed_row.proxy_id, *(live[expr].proxy_id for expr in live_exprs)}:
                    assert_running_request_owner_answer(canceled, owner)
                assert len(canceled.canceled) == len(live_ids), canceled
                assert {row.request_id for row in canceled.canceled} == live_ids, canceled
                for snapshot in canceled.canceled:
                    target = targets[snapshot.request_id]
                    assert (snapshot.expr, snapshot.trace_id, snapshot.proxy_id) == (
                        target.expr,
                        target.trace_id,
                        target.proxy_id,
                    ), (snapshot, target)
                    assert snapshot.state in {"Queued", "Running"}, snapshot
                assert len(canceled.not_found) == 2 and set(canceled.not_found) == {completed_id, missing_id}, canceled
                assert not canceled.undetermined, canceled
                for expr in live_exprs:
                    with pytest.raises(MilvusException) as error:
                        calls[expr].result(timeout=60)
                    assert error.value.code == 3002 and reason in error.value.message
                control_results = calls[control_expr].result(timeout=control_timeout)
                assert all(attempts[expr] == 1 for expr in expressions), dict(attempts)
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
                    return validate_management_records(result, owning_proxy_id=owning_proxy_id)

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
                    assert_running_request_owner_answer(canceled, owning_proxy_id)
                    (snapshot,) = canceled.canceled
                    assert (snapshot.request_id, snapshot.proxy_id, snapshot.type) == (
                        request_id,
                        owning_proxy_id,
                        "Search",
                    ), canceled
                    assert snapshot.state in {"Queued", "Running"}, canceled
                    assert canceled.not_found == canceled.undetermined == [], canceled
                    with pytest.raises(MilvusException) as error:
                        await search
                    assert error.value.code == 3002 and reason in error.value.message
                    assert len(attempts) == 1
                    assert (await caller._get_connection())._async_stub is search_stub, (
                        "SDK replaced the monitored async stub during target Search"
                    )
                    remaining = await records(owning_proxy_id=owning_proxy_id)
                    assert not remaining, remaining
                    control_attempts_before = len(attempts)
                    control = await caller.search(collection, vectors[:1], timeout=90, **options)
                    assert len(attempts) - control_attempts_before == 1, "Async control Search was retransmitted"
                    assert (await caller._get_connection())._async_stub is search_stub, (
                        "SDK replaced the monitored async stub during control Search"
                    )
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
    @pytest.mark.parametrize("exit_kind", ["deadline", "disconnect"])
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
            started = monotonic()
            call = original.future(*args, **kwargs)
            calls.append(call)
            ready.set()
            try:
                return call.result()
            finally:
                rpc_durations.append(monotonic() - started)

        rows = 150_000 if exit_kind == "deadline" else 30_000
        # The larger deadline workload can take longer to drop on distributed CI.
        drop_timeout = 120 if exit_kind == "deadline" else 30
        with (
            search_collection(operator, collection, rows=rows, drop_timeout=drop_timeout) as vectors,
            monkeypatch.context() as patch,
        ):
            patch.setattr(handler._stub, "Search", capture)
            with ThreadPoolExecutor(max_workers=1) as pool:
                search = pool.submit(
                    search_for_management,
                    app,
                    collection,
                    vectors,
                    expr,
                    client_request_id=trace_id,
                    timeout=deadline_seconds if exit_kind == "deadline" else 90,
                )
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
                if exit_kind == "disconnect":
                    original_call = calls[0]
                    assert not original_call.done(), "Original Search RPC ended before disconnect"
                    app.close()
                    with pytest.raises((grpc.RpcError, grpc.FutureCancelledError)) as disconnected:
                        original_call.result(timeout=10)
                    if isinstance(disconnected.value, grpc.RpcError):
                        assert disconnected.value.code() == grpc.StatusCode.CANCELLED, disconnected.value

                with pytest.raises((grpc.RpcError, grpc.FutureCancelledError, MilvusException)) as failure:
                    search.result(timeout=95)
                error = failure.value
                if exit_kind == "deadline":
                    # The server can report the propagated deadline just before gRPC closes the call.
                    try:
                        wire_response = calls[0].result(timeout=10)
                    except grpc.RpcError as wire_failure:
                        assert wire_failure.code() == grpc.StatusCode.DEADLINE_EXCEEDED, wire_failure
                    else:
                        with pytest.raises(MilvusException) as wire_failure:
                            check_status(wire_response.status)
                        assert wire_failure.value.code == 10001, wire_failure.value
                        assert "context deadline exceeded" in wire_failure.value.message.lower(), wire_failure.value
                    (elapsed,) = rpc_durations
                    assert elapsed >= deadline_seconds - 0.05, (
                        f"Search ended after {elapsed:.3f}s, before the {deadline_seconds}s client deadline"
                    )
                    if isinstance(error, grpc.RpcError):
                        assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                    else:
                        assert isinstance(error, MilvusException) and error.code == 10001, error
                        assert "context deadline exceeded" in str(error).lower(), error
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

    @pytest.mark.tags(CaseLabel.L1)
    def test_asyncio_search_cancellation_removes_running_request(
        self, management_clients, running_requests_endpoint, token
    ):
        _, operator = management_clients
        collection = f"running_requests_async_exit_{uuid4().hex}"
        expression = "id >= 0"
        trace_id = uuid4().hex

        async def exercise(vectors):
            caller = AsyncMilvusClient(uri=running_requests_endpoint, token=token, dedicated=True)
            try:
                search = asyncio.create_task(
                    caller.search(
                        collection,
                        vectors,
                        anns_field="vector",
                        filter=expression,
                        limit=TOPK,
                        search_params={"metric_type": "L2"},
                        client_request_id=trace_id,
                        timeout=90,
                    )
                )
                try:
                    async with asyncio.timeout(30):
                        while True:
                            rows = await asyncio.to_thread(management_records, operator, collection_name=collection)
                            matches = [row for row in rows if row.trace_id == trace_id]
                            if matches:
                                (row,) = matches
                                assert row.collection_name == collection and row.type == "Search" and row.cancellable
                                break
                            assert not search.done(), "Search finished before its registration was observed"
                            await asyncio.sleep(0.02)
                    assert search.cancel(), "Search finished before asyncio cancellation"
                    with pytest.raises(asyncio.CancelledError):
                        await search
                    async with asyncio.timeout(10):
                        while await asyncio.to_thread(
                            management_records, operator, owning_proxy_id=row.proxy_id, collection_name=collection
                        ):
                            await asyncio.sleep(0.02)
                finally:
                    if not search.done():
                        search.cancel()
                    await asyncio.gather(search, return_exceptions=True)
            finally:
                await caller.close()

        with search_collection(operator, collection, rows=30_000) as vectors:
            asyncio.run(exercise(vectors))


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
        source_db = running_requests_database(uri)
        traces = {name: uuid4().hex for name in (source_db, db)}
        reasons = {name: f"db-scope-{trace}" for name, trace in traces.items()}
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        def records(payload, *, header_db=None, expected_owners=()):
            request_headers = {**headers, **({"DB-Name": header_db} if header_db else {})}
            response = post_running_requests_rest(
                uri,
                "requests/running/list",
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

        created = False
        try:
            default.create_database(db, timeout=30)
            created = True
            other = MilvusClient(uri=uri, token=token, db_name=db, dedicated=True)
            try:
                with (
                    search_collection(default, collection, rows=30_000) as first_vectors,
                    search_collection(other, collection, rows=30_000) as second_vectors,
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
                        source_db: pool.submit(invoke, default, first_vectors, traces[source_db]),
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
                    owners_by_db = {row["dbName"]: row["proxyId"] for row in rows}
                    owners = set(owners_by_db.values())
                    for name, header_db in ((source_db, None), (db, source_db)):
                        scoped = records({"dbName": name}, header_db=header_db, expected_owners=owners)
                        assert [
                            (row["dbName"], row["traceId"], row["requestId"], row["proxyId"]) for row in scoped
                        ] == [(name, traces[name], ids[name], owners_by_db[name])], scoped
                    assert not any(call.done() for call in calls.values())

                    for name, request_id in ids.items():
                        cancel = operator.cancel_requests([request_id], reason=reasons[name], timeout=10)
                        assert_running_request_owner_answer(cancel, owners_by_db[name])
                        (snapshot,) = cancel.canceled
                        assert (snapshot.request_id, snapshot.db_name, snapshot.trace_id, snapshot.proxy_id) == (
                            request_id,
                            name,
                            traces[name],
                            owners_by_db[name],
                        ), cancel
                        assert snapshot.state in {"Queued", "Running"}, cancel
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
            if created or db in default.list_databases(timeout=30):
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
            rows=30_000,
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

            if request_type != "Query":
                control_baselines = []
                for probe in (vectors[:1], vectors[1:2]):
                    baseline = execute(app, control_expr, probe)[0]
                    assert len(baseline) == TOPK
                    expected_ids = [hit["id"] for hit in baseline]
                    assert len(set(expected_ids)) == TOPK, expected_ids
                    assert all(0 <= pk < 2 * query_limit and pk % 2 == 1 for pk in expected_ids), expected_ids
                    if request_type == "HybridSearch":
                        fused = {}
                        for field in fields:
                            (branch,) = app.search(
                                collection,
                                probe,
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
                        ranked = sorted(fused, key=lambda pk: (-fused[pk], pk))[:TOPK]
                        assert expected_ids == ranked, baseline
                        assert [hit["distance"] for hit in baseline] == pytest.approx([fused[pk] for pk in ranked])
                    expected_scores = pytest.approx([hit["distance"] for hit in baseline])
                    control_baselines.append((expected_ids, expected_scores))
                assert control_baselines[0][0] != control_baselines[1][0], "Control probes must have different results"
            control_data = vectors[np.arange(nq) % 2]
            start = Barrier(2)

            def invoke(expr, data):
                start.wait(timeout=10)
                return execute(app, expr, data)

            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
                calls = {
                    target_expr: pool.submit(invoke, target_expr, vectors[:nq]),
                    control_expr: pool.submit(invoke, control_expr, control_data),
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
                assert_running_request_owner_answer(canceled, target.proxy_id)
                (snapshot,) = canceled.canceled
                assert (
                    snapshot.proxy_id,
                    snapshot.trace_id,
                    snapshot.collection_name,
                    snapshot.type,
                    snapshot.expr,
                ) == (target.proxy_id, target.trace_id, collection, request_type, target_expr), snapshot
                assert snapshot.state in {"Queued", "Running"}, snapshot
                assert (snapshot.nq, snapshot.topk) == (target.nq, target.topk), snapshot
                with pytest.raises(MilvusException) as error:
                    calls[target_expr].result(timeout=60)
                assert error.value.code == 3002 and reason in error.value.message

                result = calls[control_expr].result(timeout=90)
                assert all(attempts[expr] == 1 for expr in calls), dict(attempts)
                if request_type == "Query":
                    assert sorted(row["id"] for row in result) == list(range(1, 2 * query_limit, 2))
                    for row in result:
                        assert row["vector"] == expected_vectors[row["id"]], f"Wrong vector for ID {row['id']}"
                else:
                    assert len(result) == nq
                    for slot, hits in enumerate(result):
                        expected_ids, expected_scores = control_baselines[slot % 2]
                        assert [hit["id"] for hit in hits] == expected_ids
                        assert [hit["distance"] for hit in hits] == expected_scores

            remaining = operator.list_running_requests(collection_name=collection, timeout=10)
            assert remaining.complete, remaining
            for owner in {target.proxy_id, control.proxy_id}:
                assert_running_request_owner_answer(remaining, owner)
            assert not remaining.requests, remaining

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_search_dimension_does_not_leave_registered_requests(self, management_clients):
        """A server-rejected Search through the public SDK leaves no registration."""
        app, operator = management_clients
        collection = f"running_requests_invalid_search_{uuid4().hex}"
        options = {"anns_field": "vector", "search_params": {"metric_type": "L2"}, "limit": 1, "timeout": 20}

        def list_snapshot():
            result = operator.list_running_requests(collection_name=collection, timeout=10)
            assert not validate_management_records(result), result
            return {node.node_id for node in result.node_results}

        with search_collection(app, collection, rows=2) as vectors:
            probe = vectors[0].tolist()
            positive = app.search(collection, data=[probe], **options)
            assert len(positive) == 1 and len(positive[0]) == 1, positive
            expected_nodes = list_snapshot()

            with pytest.raises(MilvusException) as error:
                app.search(collection, data=[probe + [0.0]], **options)
            assert error.value.code == 65535, error.value
            assert "vector dimension mismatch" in error.value.message, error.value
            assert list_snapshot() == expected_nodes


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

        def cancel(ids, owner):
            if transport == "python":
                result = operator.cancel_requests(ids, reason=reason, timeout=10)
                assert_running_request_owner_answer(result, owner)
                assert all(node.answered and not node.unimplemented for node in result.node_results), result
                return (
                    [
                        (row.request_id, row.state, row.proxy_id, row.trace_id, row.db_name, row.collection_name)
                        for row in result.canceled
                    ],
                    result.not_found,
                    result.undetermined,
                )
            result = management_call("rest", running_requests_endpoint, token, "cancel", ids=ids, reason=reason)
            assert result["code"] == 0 and owner in result["nodes"], result
            return (
                [
                    (row["id"], row["state"], row["proxy"], row["trace"], row["db"], row["collection"])
                    for row in result["rows"]
                ],
                result["not_found"],
                result["undetermined"],
            )

        trace = uuid4().hex
        with (
            search_collection(app, collection, rows=30_000) as vectors,
            dql_rpc_attempts(app) as attempts,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace)
            row = wait_for_requests(operator, collection, {expr: call})[expr]
            assert row.trace_id == trace and row.cancellable, row
            assert not call.done(), "Search completed before duplicate-ID Cancel"
            request_id = row.request_id
            canceled, not_found, undetermined = cancel([request_id, request_id, unknown], row.proxy_id)
            ((canceled_id, state, proxy_id, trace_id, db_name, collection_name),) = canceled
            assert state in {"Queued", "Running"}, canceled
            assert (canceled_id, proxy_id, trace_id, db_name, collection_name) == (
                request_id,
                row.proxy_id,
                row.trace_id,
                row.db_name,
                row.collection_name,
            ), canceled
            assert not_found == [unknown] and not undetermined, (not_found, undetermined)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            assert attempts[expr] == 1, attempts
            assert not management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            assert cancel([request_id, request_id], row.proxy_id) == ([], [request_id], [])


class TestRunningRequestsExternalCollection:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        ("kind", "transport"),
        [
            pytest.param("Search", "python", id="search-sdk-management-sdk"),
            pytest.param("Query", "python", id="query-sdk-management-sdk"),
            pytest.param("Search", "rest", id="search-sdk-management-rest"),
            pytest.param("Query", "rest", id="query-rest-management-rest"),
        ],
    )
    def test_cancel_external_dql(
        self,
        running_requests_endpoint,
        kind,
        transport,
        request,
        minio_env,
        management_clients,
        host,
        port,
        token,
    ):
        running_request_external_collection = prepare_running_request_external_collection(
            request, management_clients, minio_env, kind
        )
        app, operator = management_clients
        collection, vectors = running_request_external_collection
        expr = "id >= 0"
        reason = f"external-cancel-{uuid4().hex}"
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        def post(action, payload):
            reply = post_running_requests_rest(
                running_requests_endpoint,
                f"requests/running/{action}",
                headers=headers,
                json=payload,
                timeout=10,
            )
            reply.raise_for_status()
            body = reply.json()
            assert body["code"] == 0, body
            data = body["data"]
            assert data["nodeResults"] and all(
                node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
            ), data
            return data

        def invoke(client, nq, filter_expr=expr, *, trace_id=None):
            if transport == "rest" and kind == "Query":
                response = post_running_requests_rest(
                    running_requests_endpoint,
                    "entities/query",
                    headers=headers,
                    json={
                        "collectionName": collection,
                        "filter": filter_expr,
                        "outputFields": ["id", "embedding"],
                        "limit": 16_000,
                    },
                    timeout=90,
                )
                response.raise_for_status()
                body = response.json()
                if body["code"]:
                    raise MilvusException(code=body["code"], message=body.get("message", ""))
                return body["data"]
            if kind == "Search":
                return client.search(
                    collection,
                    vectors[:nq],
                    anns_field="embedding",
                    output_fields=["id"],
                    filter=filter_expr,
                    limit=1,
                    search_params={"metric_type": "L2"},
                    timeout=90,
                    **({"client_request_id": trace_id} if trace_id else {}),
                )
            return client.query(
                collection,
                filter=filter_expr,
                output_fields=["id", "embedding"],
                limit=16_000,
                timeout=90,
                **({"client_request_id": trace_id} if trace_id else {}),
            )

        def check_search_result(result):
            ((hit,),) = result
            entity = hit.get("entity")
            assert entity is not None and "id" in entity and int64_value(entity["id"]) == 0, hit
            assert hit["distance"] == pytest.approx(0, abs=1e-5), hit
            return int64_value(hit["id"])

        # Use an interior range so the unfiltered first page cannot satisfy the control.
        control_ids = range(12_000, 28_000)

        def check_query_result(rows):
            ids = [int64_value(row["id"]) for row in rows]
            assert len(ids) == len(control_ids) and set(ids) == set(control_ids)
            embeddings = np.asarray([row["embedding"] for row in rows])
            expected = vectors[ids]
            assert embeddings.shape == expected.shape, (
                f"External Query returned embedding shape {embeddings.shape}, expected {expected.shape}"
            )
            assert np.allclose(embeddings, expected), "External Query returned incorrect embeddings"

        control_filter = f"id >= {control_ids.start} and id < {control_ids.stop}" if kind == "Query" else expr
        if kind == "Search":
            expected_virtual_id = check_search_result(invoke(operator, 1, control_filter))
        else:
            check_query_result(invoke(operator, 1, control_filter))

        with ThreadPoolExecutor(max_workers=1) as pool:
            trace_id = None if transport == "rest" and kind == "Query" else uuid4().hex
            call = pool.submit(invoke, app, NQ, trace_id=trace_id)
            if transport == "rest":
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    listed = post("list", {"collectionName": collection})
                    rows = [row for row in listed["requests"] or [] if row["expr"] == expr and row["type"] == kind]
                    if rows:
                        assert len(rows) == 1, rows
                        assert rows[0]["collectionName"] == collection, rows
                        if trace_id is not None:
                            assert rows[0]["traceId"] == trace_id, rows
                        request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
                        break
                    if call.done():
                        call.result()
                        pytest.fail("External request completed before REST List captured it")
                    sleep(0.02)
                else:
                    pytest.fail("REST List did not capture the external request")
                assert not call.done(), "External DQL completed before REST Cancel"
                canceled = post("cancel", {"requestIds": [request_id], "reason": reason})
                owners = [node for node in canceled["nodeResults"] if node["nodeId"] == owner]
                assert len(owners) == 1, canceled
                assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
                assert canceled["notFound"] == canceled["undetermined"] == [], canceled
                (first,) = canceled["canceled"]
                assert first["state"] in {"Queued", "Running"}, first
                for field in ("proxyId", "traceId", "type", "user", "collectionName"):
                    assert first[field] == rows[0][field], (first, rows)
            else:
                row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
                assert row.trace_id == trace_id, row
                request_id, owner = row.request_id, row.proxy_id
                assert not call.done(), "External DQL completed before SDK Cancel"
                canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert_running_request_owner_answer(canceled, owner)
                assert [row.request_id for row in canceled.canceled] == [request_id], canceled
                (snapshot,) = canceled.canceled
                assert (snapshot.proxy_id, snapshot.trace_id) == (owner, row.trace_id), canceled
                assert snapshot.state in {"Queued", "Running"}, canceled
                assert canceled.not_found == canceled.undetermined == [], canceled

            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message

        remaining = management_records(operator, owning_proxy_id=owner, collection_name=collection)
        assert not remaining, remaining
        if kind == "Search":
            assert check_search_result(invoke(operator, 1, control_filter)) == expected_virtual_id
        else:
            check_query_result(invoke(operator, 1, control_filter))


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
    def test_cancel_search_on_specialized_index(self, indexed_search):
        path, collection, app, operator, vectors, search = indexed_search
        # Each partition retains both even- and odd-ID BM25 text samples.
        target_expr, control_expr = "id % 4 < 2", "id % 4 >= 2"
        reason = f"indexed-cancel-{uuid4().hex}"
        baseline = search(app, vectors, filter_expr=control_expr)
        start = Barrier(2)

        def invoke(expr):
            start.wait(timeout=10)
            return search(app, vectors, filter_expr=expr)

        with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
            calls = {expr: pool.submit(invoke, expr) for expr in (target_expr, control_expr)}
            rows = wait_for_requests(operator, collection, calls)
            target, control = rows[target_expr], rows[control_expr]
            for row in rows.values():
                assert row.nq == len(vectors) and row.topk == TOPK and row.cancellable, row
            assert target.request_id != control.request_id

            def require_in_flight():
                for expr, call in calls.items():
                    if call.done():
                        call.result()
                        pytest.fail(f"Search {expr!r} completed before Cancel")

            require_in_flight()
            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            canceled_ids = [row.request_id for row in canceled.canceled]
            not_found, undetermined = canceled.not_found, canceled.undetermined
            assert canceled_ids == [target.request_id], canceled_ids
            assert not_found == undetermined == [], (not_found, undetermined)
            with pytest.raises(MilvusException) as error:
                calls[target_expr].result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message
            control_hits = calls[control_expr].result(timeout=90)
            assert all(attempts[expr] == 1 for expr in calls), dict(attempts)
            assert_ranked_control(
                control_hits,
                baseline,
                vectors,
                search,
                app,
                descending=path in ("sparse", "bm25"),
                eligible=lambda pk: 0 <= pk < ROWS and pk % 4 >= 2,
            )

        remaining = operator.list_running_requests(collection_name=collection, timeout=10)
        assert remaining.complete, remaining
        for owner in {target.proxy_id, control.proxy_id}:
            assert_running_request_owner_answer(remaining, owner)
        assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining.requests)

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
        path, collection, app, _, vectors, search = indexed_search
        uri = f"{running_requests_endpoint}"
        expr = "id >= 0"
        reason = f"rest-indexed-cancel-{uuid4().hex}"

        def records(*, owning_proxy_id=None):
            result = management_call("rest", uri, token, "list", collection=collection)
            assert result["code"] == 0, result
            if owning_proxy_id is not None:
                assert owning_proxy_id in result["nodes"], result
            return result["rows"]

        def rest_search(data):
            if path == "binary":
                data = [b64encode(value).decode("ascii") for value in data]
            response = post_running_requests_rest(
                uri,
                "entities/search",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                json={
                    "collectionName": collection,
                    "annsField": "vector",
                    "data": data,
                    "filter": expr,
                    "limit": TOPK,
                    "searchParams": {"params": {"nprobe": 64} if path == "ivf" else {}},
                },
                timeout=90,
            )
            response.raise_for_status()
            return response.json()

        baseline = search(app, vectors[:1], filter_expr=expr)
        with ThreadPoolExecutor(max_workers=1) as pool:
            call = (
                pool.submit(rest_search, vectors)
                if query_transport == "rest"
                else pool.submit(search, app, vectors, filter_expr=expr)
            )
            deadline = monotonic() + 30
            while monotonic() < deadline:
                rows = [row for row in records() if row["expr"] == expr and row["kind"] == "Search"]
                if rows:
                    assert len(rows) == 1, rows
                    request_id = rows[0]["id"]
                    owning_proxy_id = rows[0]["proxy"]
                    break
                if call.done():
                    outcome = call.result()
                    if query_transport == "rest":
                        assert outcome["code"] == 0, outcome
                    pytest.fail("Search completed before REST List captured it")
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture indexed Search")
            assert not call.done(), "Indexed Search completed before REST Cancel"
            canceled = management_call("rest", uri, token, "cancel", ids=[request_id], reason=reason)
            assert canceled["code"] == 0, canceled
            assert owning_proxy_id in canceled["nodes"], canceled
            assert [row["id"] for row in canceled["rows"]] == [request_id], canceled
            (snapshot,) = canceled["rows"]
            assert snapshot["state"] in {"Queued", "Running"}, snapshot
            for key in ("proxy", "trace", "kind", "collection", "db", "user", "expr"):
                assert snapshot[key] == rows[0][key], (snapshot, rows[0])
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            if query_transport == "rest":
                outcome = call.result(timeout=95)
                assert outcome["code"] == 3002 and reason in outcome["message"], outcome
            else:
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=95)
                assert error.value.code == 3002 and reason in error.value.message
        remaining = records(owning_proxy_id=owning_proxy_id)
        assert not remaining, remaining
        if query_transport == "rest":
            result = rest_search(vectors[:1])
            assert result["code"] == 0 and result["topks"] == [TOPK] and type(result["topks"][0]) is int, result
            actual = [[{"id": int64_value(hit["id"]), "distance": hit["distance"]} for hit in result["data"]]]
        else:
            actual = search(app, vectors[:1], filter_expr=expr)
        assert_ranked_control(
            actual,
            baseline,
            vectors[:1],
            search,
            app,
            descending=path in {"sparse", "bm25"},
            eligible=lambda pk: 0 <= pk < ROWS,
        )


def iterator_page_ids(page, kind, batch_size, row_count):
    ids = list(page.ids()) if kind == "Search" else [row["id"] for row in page]
    assert len(ids) == batch_size
    assert all(isinstance(pk, (int, np.integer)) and not isinstance(pk, bool) and 0 <= pk < row_count for pk in ids), (
        "Invalid Int64 primary key in iterator page"
    )
    assert len(set(ids)) == batch_size
    return ids


def assert_search_iterator_page(actual, actual_ids, expected, batch_size, row_count):
    expected_ids = iterator_page_ids(expected, "Search", batch_size, row_count)
    distances = list(actual.distances())
    expected_distances = list(expected.distances())
    assert len(distances) == len(expected_distances) == batch_size
    assert all(left <= right for left, right in zip(distances, distances[1:])), "L2 page is out of order"
    assert set(actual_ids) == set(expected_ids)
    assert dict(zip(actual_ids, distances)) == pytest.approx(dict(zip(expected_ids, expected_distances)))


def assert_query_iterator_page(page, ids, start, batch_size, inserted_vectors):
    assert ids == list(range(start, start + batch_size))
    for row in page:
        assert row["vector"] == inserted_vectors[row["id"]], f"Wrong vector for ID {row['id']}"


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
        token,
    ):
        """Verify that canceling one iterator batch preserves a second iterator.

        Read the control iterator's first page, cancel the registered target batch,
        and check that the control iterator returns its expected second page.
        """
        app, operator = management_clients
        collection = f"running_requests_iterator_{uuid4().hex}"
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        reason = f"iterator-batch-{uuid4().hex}"

        batch_size = 8192 if kind == "Search" else 16384
        row_count = 40_000
        inserted_vectors = {}

        def capture_vectors(batch):
            inserted_vectors.update((row["id"], row["vector"]) for row in batch if row["id"] < 2 * batch_size)

        capture = capture_vectors if kind == "Query" else None
        with search_collection(app, collection, rows=row_count, on_insert=capture) as vectors, ExitStack() as resources:

            def iterator(client):
                if kind == "Search":
                    return client.search_iterator(
                        collection,
                        data=vectors[:1].tolist(),
                        anns_field="vector",
                        batch_size=8192,
                        limit=24576,
                        filter=expr,
                        search_params={"metric_type": "L2"},
                        timeout=90,
                    )
                return client.query_iterator(
                    collection,
                    batch_size=16384,
                    limit=49152,
                    filter=expr,
                    output_fields=["id", "vector"],
                    timeout=90,
                )

            target = iterator(app)
            resources.callback(target.close)
            reference = iterator(operator)
            resources.callback(reference.close)

            if kind == "Query":
                handler = operator._get_connection()
                query = handler.query

                def first_page_only(*args, **kwargs):
                    # The iterator can cache an over-fetched response. Keep this
                    # page independent of the post-cancellation server request.
                    return query(*args, **kwargs)[:batch_size]

                with monkeypatch.context() as patch:
                    patch.setattr(handler, "query", first_page_only)
                    first = reference.next()
            else:
                first = reference.next()
            first_ids = iterator_page_ids(first, kind, batch_size, row_count)
            if kind == "Search":
                with ExitStack() as baseline_resources:
                    baseline = iterator(operator)
                    baseline_resources.callback(baseline.close)
                    baseline_first = baseline.next()
                    baseline_next = baseline.next()

            if kind == "Search":
                assert_search_iterator_page(first, first_ids, baseline_first, batch_size, row_count)
            else:
                assert_query_iterator_page(first, first_ids, 0, batch_size, inserted_vectors)

            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=1) as pool:
                call = pool.submit(target.next)
                row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
                assert sum(attempts.values()) == 1 and row.cancellable and row.collection_name == collection, row
                if transport == "rest":
                    uri = f"{running_requests_endpoint}"
                    listed = management_call(transport, uri, token, "list", collection=collection)
                    assert listed["code"] == 0, listed
                    matches = [record for record in listed["rows"] if record["id"] == row.request_id]
                    assert len(matches) == 1 and matches[0]["kind"] == kind, listed
                    result = management_call(transport, uri, token, "cancel", ids=[matches[0]["id"]], reason=reason)
                    assert result["code"] == 0, result
                    assert [record["id"] for record in result["rows"]] == [row.request_id], result
                    assert result["not_found"] == result["undetermined"] == [], result
                    assert row.proxy_id in result["nodes"], result
                    (canceled_row,) = result["rows"]
                    assert canceled_row["trace"] == row.trace_id, canceled_row
                    assert canceled_row["state"] in {"Queued", "Running"}, canceled_row
                    assert (
                        canceled_row["kind"],
                        canceled_row["proxy"],
                        canceled_row["user"],
                        canceled_row["collection"],
                    ) == (row.type, row.proxy_id, row.user, row.collection_name), canceled_row
                else:
                    canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                    assert_running_request_owner_answer(canceled, row.proxy_id)
                    (snapshot,) = canceled.canceled
                    assert (snapshot.request_id, snapshot.proxy_id, snapshot.trace_id) == (
                        row.request_id,
                        row.proxy_id,
                        row.trace_id,
                    ), canceled
                    assert snapshot.state in {"Queued", "Running"}, canceled
                    assert canceled.not_found == canceled.undetermined == [], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                assert sum(attempts.values()) == 1
            remaining = management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            assert not remaining, remaining
            with dql_rpc_attempts(operator) as reference_attempts:
                following = reference.next()
            assert sum(reference_attempts.values()) == 1, (
                f"Control {kind}Iterator page must use one RPC: {reference_attempts}"
            )
            following_ids = iterator_page_ids(following, kind, batch_size, row_count)
            assert set(first_ids).isdisjoint(following_ids)
            if kind == "Search":
                assert_search_iterator_page(following, following_ids, baseline_next, batch_size, row_count)
            else:
                assert_query_iterator_page(following, following_ids, batch_size, batch_size, inserted_vectors)


class TestRunningRequestsSchema:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("variant", ["mmap", "nullable", "add-field"])
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_cancel_search_on_evolved_or_mapped_schema(
        self,
        running_requests_endpoint,
        variant,
        transport,
        request,
        management_clients,
        host,
        port,
        token,
    ):
        running_request_schema_collection = prepare_running_request_schema_collection(
            request, management_clients, variant
        )
        app, operator = management_clients
        collection, vectors = running_request_schema_collection
        if variant == "add-field":
            app.add_collection_field(collection, "extra", DataType.INT64, nullable=True, default_value=7, timeout=60)
            explicit_id = len(vectors)
            explicit_probe = np.full((1, vectors.shape[1]), 8, dtype=np.float32)
            inserted = app.insert(
                collection, [{"id": explicit_id, "vector": explicit_probe[0].tolist(), "extra": 9}], timeout=60
            )
            assert inserted["insert_count"] == 1
            app.flush(collection, timeout=60)
        load_running_request_schema_collection(app, collection, variant)
        expr = "id >= 0 and extra is null" if variant == "nullable" else "id >= 0"
        fields = ["extra"] if variant != "mmap" else []
        reason = f"schema-cancel-{uuid4().hex}"
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        def post(path, payload, timeout=10):
            response = post_running_requests_rest(
                running_requests_endpoint, f"{path}", headers=headers, json=payload, timeout=timeout
            )
            response.raise_for_status()
            return response.json()

        def manage(action, payload):
            body = post(f"requests/running/{action}", payload)
            assert body["code"] == 0, body
            data = body["data"]
            assert data["nodeResults"] and all(
                node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
            ), data
            return data

        probe = vectors[1] if variant == "nullable" else vectors[0]
        expected_id, expected_distance = 0, 0.0
        distance_tolerance = 1e-5
        if variant == "nullable":
            eligible = np.arange(0, len(vectors), 2)
            effective_probe = probe.astype(np.float64)
            if transport not in ("python", "go", "rest-management"):
                effective_probe = effective_probe.round(6).astype(np.float32)
            distances = np.sum((vectors[eligible].astype(np.float64) - effective_probe) ** 2, axis=1)
            distance_tolerance = 1e-3  # Server-side float32 accumulation.
            nearest = int(np.argmin(distances))
            expected_id, expected_distance = int(eligible[nearest]), distances[nearest]

        def search(client, data, filter_expr=expr):
            if transport in ("python", "go", "rest-management"):
                return client.search(
                    collection,
                    data,
                    anns_field="vector",
                    filter=filter_expr,
                    limit=1,
                    output_fields=fields,
                    search_params={"metric_type": "L2"},
                    timeout=90,
                )
            return post(
                "entities/search",
                {
                    "collectionName": collection,
                    "data": data.astype("float64").round(6).tolist(),
                    "annsField": "vector",
                    "filter": filter_expr,
                    "limit": 1,
                    "outputFields": fields,
                },
                timeout=90,
            )

        def check_hit(result, expected_pk, distance):
            if transport in ("python", "go", "rest-management"):
                assert len(result) == len(result[0]) == 1, result
                hit = result[0][0]
                entity = hit.get("entity", {})
            else:
                assert result["code"] == 0 and result["topks"] == [1] and len(result["data"]) == 1, result
                hit = entity = result["data"][0]
            pk = hit["id"]
            assert (type(pk) is int and pk == expected_pk) or (type(pk) is str and pk == str(expected_pk)), hit
            assert hit["distance"] == pytest.approx(distance, abs=distance_tolerance), hit
            return entity

        def check_control():
            entity = check_hit(search(operator, probe[None, :]), expected_id, expected_distance)
            if variant == "nullable":
                assert entity["extra"] is None
            if variant == "add-field":
                explicit = check_hit(search(operator, explicit_probe, f"id == {explicit_id}"), explicit_id, 0)
                for row, expected in ((entity, 7), (explicit, 9)):
                    value = row["extra"]
                    assert (type(value) is int and value == expected) or (
                        type(value) is str and value == str(expected)
                    ), row

        check_control()
        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search, app, vectors[: NQ if transport == "python" else 8192])
            if transport in ("python", "go", "rest-management"):
                row = wait_for_requests(operator, collection, {expr: call})[expr]
                assert row.cancellable
                request_id, owner = row.request_id, row.proxy_id
                if transport in ("go", "rest-management"):
                    management = "go" if transport == "go" else "rest"
                    listed = management_call(
                        management, f"{running_requests_endpoint}", token, "list", collection=collection
                    )
                    assert listed["code"] == 0 and [item["id"] for item in listed["rows"]] == [request_id], listed
                    reply = management_call(
                        management, f"{running_requests_endpoint}", token, "cancel", ids=[request_id], reason=reason
                    )
                    assert reply["code"] == 0 and [item["id"] for item in reply["rows"]] == [request_id], reply
                    assert not reply["not_found"] and not reply["undetermined"], reply
                    (first,) = reply["rows"]
                    assert (first["kind"], first["proxy"], first["user"], first["collection"]) == (
                        row.type,
                        row.proxy_id,
                        row.user,
                        collection,
                    ), first
                    from types import SimpleNamespace

                    result = SimpleNamespace(
                        canceled=[SimpleNamespace(request_id=item["id"]) for item in reply["rows"]],
                        not_found=reply["not_found"],
                        undetermined=reply["undetermined"],
                    )
                else:
                    result = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert [item.request_id for item in result.canceled] == [request_id], result
                assert result.not_found == result.undetermined == [], result
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
            else:
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    rows = manage("list", {"collectionName": collection})["requests"] or []
                    if rows:
                        assert len(rows) == 1 and rows[0]["type"] == "Search" and rows[0]["expr"] == expr, rows
                        assert rows[0]["cancellable"]
                        request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
                        break
                    if call.done():
                        pytest.fail(f"Search completed before REST List captured it: {call.result()}")
                    sleep(0.02)
                else:
                    pytest.fail("REST List did not capture Search")
                result = manage("cancel", {"requestIds": [request_id], "reason": reason})
                assert [item["requestId"] for item in result["canceled"]] == [request_id], result
                assert result["notFound"] == result["undetermined"] == [], result
                (first,) = result["canceled"]
                for field in ("proxyId", "type", "user", "collectionName"):
                    assert first[field] == rows[0][field], (first, rows)
                outcome = call.result(timeout=95)
                assert outcome["code"] == 3002 and reason in outcome["message"], outcome
        assert all(
            row.request_id != request_id
            for row in management_records(operator, owning_proxy_id=owner, collection_name=collection)
        )
        check_control()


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
            expected_db = running_requests_database(running_requests_endpoint)
            assert row.db_name == expected_db, row
            response = post_running_requests_rest(
                running_requests_endpoint,
                "requests/running/list",
                headers=headers,
                json={"dbName": expected_db, "collectionName": collection},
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
            assert_running_request_owner_answer(result, row.proxy_id)
            (snapshot,) = result.canceled
            assert snapshot.proxy_id == row.proxy_id, snapshot
            assert snapshot.expr == expected and len(snapshot.expr.encode("utf-8")) <= 256, snapshot
            assert result.not_found == result.undetermined == [], result
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002
            assert all(
                item.request_id != row.request_id
                for item in management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            )


def assert_struct_search_hits(hits, probe, embeddings):
    ids = [int64_value(hit["id"]) for hit in hits]
    assert len(ids) == len(set(ids)) == 10, ids
    assert all(0 <= pk < len(embeddings) and pk % 2 == 0 for pk in ids), ids
    scores = [hit["distance"] for hit in hits]
    assert np.isfinite(scores).all() and scores == sorted(scores, reverse=True), scores
    vectors = embeddings[ids].astype(np.float64)
    probe = np.asarray(probe, dtype=np.float64)
    similarity = (vectors @ probe) / (np.linalg.norm(vectors, axis=-1) * np.linalg.norm(probe))
    assert scores == pytest.approx(similarity.max(axis=1).tolist(), abs=1e-5)


class TestRunningRequestsStructArray:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    def test_cancel_struct_array_dql(
        self,
        running_requests_endpoint,
        kind,
        management_clients,
        request,
        transport,
        host,
        port,
        token,
    ):
        running_request_struct_collection = prepare_running_request_struct_collection(request, management_clients)
        app, operator = management_clients
        collection, embeddings = running_request_struct_collection
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        reason = f"struct-cancel-{uuid4().hex}"
        query = EmbeddingList()
        probe = np.random.default_rng(14).random(STRUCT_DIM).tolist()
        query.add(probe)

        def invoke(nq):
            if kind == "Search":
                return app.search(
                    collection,
                    [query] * nq,
                    anns_field="chunks[embedding]",
                    filter=expr,
                    limit=10,
                    search_params={"metric_type": "MAX_SIM_COSINE", "params": {"ef": 64}},
                    timeout=90,
                )
            return app.query(
                collection, filter=expr, output_fields=["id", "chunks"], limit=STRUCT_ROWS // 2, timeout=90
            )

        baseline = invoke(1)
        if kind == "Search":
            (baseline_hits,) = baseline
            assert_struct_search_hits(baseline_hits, probe, embeddings)
        else:
            assert_struct_query_rows(baseline, list(range(0, STRUCT_ROWS, 2)), embeddings)

        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(invoke, 2048)
            row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
            if transport in ("rest", "go"):
                uri = f"{running_requests_endpoint}"
                listed = management_call(transport, uri, token, "list", collection=collection)
                assert listed["code"] == 0, listed
                matches = [record for record in listed["rows"] if record["id"] == row.request_id]
                assert len(matches) == 1 and matches[0]["kind"] == kind, listed
                result = management_call(transport, uri, token, "cancel", ids=[matches[0]["id"]], reason=reason)
                assert result["code"] == 0, result
                assert [record["id"] for record in result["rows"]] == [row.request_id], result
                assert result["not_found"] == result["undetermined"] == [], result
                (canceled_row,) = result["rows"]
                assert (
                    canceled_row["kind"],
                    canceled_row["proxy"],
                    canceled_row["user"],
                    canceled_row["collection"],
                ) == (
                    row.type,
                    row.proxy_id,
                    row.user,
                    row.collection_name,
                ), canceled_row
            else:
                canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                assert [item.request_id for item in canceled.canceled] == [row.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
        assert all(
            item.request_id != row.request_id
            for item in management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
        )

        actual = invoke(1)
        if kind == "Search":
            (actual_hits,) = actual
            assert_struct_search_hits(actual_hits, probe, embeddings)
            assert [hit["id"] for hit in actual[0]] == [hit["id"] for hit in baseline[0]]
            assert [hit["distance"] for hit in actual[0]] == pytest.approx([hit["distance"] for hit in baseline[0]])
        else:
            assert_struct_query_rows(actual, list(range(0, STRUCT_ROWS, 2)), embeddings)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    def test_rest_cancel_struct_array_dql(
        self, running_requests_endpoint, kind, request, management_clients, host, port, token
    ):
        running_request_struct_collection = prepare_running_request_struct_collection(request, management_clients)
        collection, embeddings = running_request_struct_collection
        uri = f"{running_requests_endpoint}"
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        reason = f"rest-struct-cancel-{uuid4().hex}"
        vector = np.random.default_rng(14).random(STRUCT_DIM).tolist()

        def invoke(control=False):
            payload = {"collectionName": collection, "filter": expr}
            if kind == "Search":
                payload.update(
                    data=[[vector]] * (1 if control else 2048),
                    annsField="chunks[embedding]",
                    limit=10,
                    searchParams={"params": {"ef": 64}},
                )
            else:
                payload.update(outputFields=["id", "chunks"], limit=3 if control else STRUCT_ROWS // 2)
                if control:
                    # Keep an ineligible row in the candidate set to exercise MATCH_ANY.
                    payload["filter"] = f"id in [0, 1, 2] and {expr}"
            response = post_running_requests_rest(
                uri,
                f"entities/{kind.lower()}",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                json=payload,
                timeout=90,
            )
            assert response.status_code == 200, (kind, response.status_code)
            return response.json()

        def records(*, owning_proxy_id=None):
            result = management_call("rest", uri, token, "list", collection=collection)
            assert result["code"] == 0, result
            if owning_proxy_id is not None:
                assert owning_proxy_id in result["nodes"], result
            return result["rows"]

        def control_result():
            body = invoke(control=True)
            assert body["code"] == 0, body
            if kind == "Search":
                assert body["topks"] == [10] and len(body["data"]) == 10, body
                assert_struct_search_hits(body["data"], vector, embeddings)
            else:
                assert_struct_query_rows(body["data"], [0, 2], embeddings)
            return body["data"]

        baseline = control_result()
        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(invoke)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                matches = [row for row in records() if row["expr"] == expr and row["kind"] == kind]
                if matches:
                    assert len(matches) == 1, matches
                    request_id = matches[0]["id"]
                    owner = matches[0]["proxy"]
                    break
                assert not call.done(), "REST DQL finished before List captured it"
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture StructArray DQL")
            canceled = management_call("rest", uri, token, "cancel", ids=[request_id], reason=reason)
            assert canceled["code"] == 0 and [row["id"] for row in canceled["rows"]] == [request_id], canceled
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            outcome = call.result(timeout=95)
            assert outcome["code"] == 3002 and reason in outcome["message"], outcome
        assert all(row["id"] != request_id for row in records(owning_proxy_id=owner))
        actual = control_result()
        if kind == "Search":
            assert [int(hit["id"]) for hit in actual] == [int(hit["id"]) for hit in baseline]
            assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in baseline])
