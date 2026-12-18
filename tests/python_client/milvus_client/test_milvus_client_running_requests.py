"""Standard CI coverage for viewing and canceling running requests."""

import asyncio
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack, nullcontext
from fcntl import LOCK_EX, LOCK_NB, flock
from functools import cache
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
    DIM,
    INDEXED_BM25_ROWS,
    INDEXED_ROWS,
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

LIFECYCLE_ROWS = 30_000


@pytest.fixture(autouse=True)
def running_request_workload_slot(request, tmp_path_factory):
    """Release the workload slot between items scheduled by local xdist."""
    if not hasattr(request.config, "workerinput"):
        yield
        return

    # Local xdist workers are siblings under the same per-run basetemp.
    run_dir = tmp_path_factory.getbasetemp().parent
    # Index and StructArray builds and reads saturated the same QueryNode when paired.
    slot_ids = (0,) if request.cls in (TestRunningRequestsIndexes, TestRunningRequestsStructArray) else (0, 1)
    deadline = monotonic() + 240
    with ExitStack() as resources:
        slots = [
            resources.enter_context((run_dir / f"running-requests-class-{index}.lock").open("a")) for index in slot_ids
        ]
        while monotonic() < deadline:
            for slot in slots:
                try:
                    flock(slot, LOCK_EX | LOCK_NB)
                except BlockingIOError:
                    continue
                yield
                return
            sleep(0.05)
    pytest.fail("Timed out waiting for a running-request workload slot")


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


@pytest.fixture(scope="class")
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
        # Keep one distance per inserted row for the async control, not a second copy of the vectors.
        probe = np.random.default_rng(42).random((1, DIM), dtype=np.float32)
        distances = np.empty(ROWS, dtype=np.float64)

        def capture_distances(batch):
            ids = [row["id"] for row in batch]
            values = np.asarray([row["vector"] for row in batch], dtype=np.float32)
            distances[ids] = flat_l2_distances(values, probe[0])

        vectors = resources.enter_context(search_collection(app, collection, on_insert=capture_distances))
        yield app, operator, collection, vectors, probe, distances


def running_requests_database(uri):
    return urlsplit(uri).path.strip("/").split("/", 1)[0] or "default"


@pytest.fixture(scope="class")
def lifecycle_dataset(request):
    endpoint = (
        request.config.getoption("--uri")
        or f"http://{request.config.getoption('--host')}:{request.config.getoption('--port')}"
    )
    token = request.config.getoption("--token")
    collection = f"running_requests_lifecycle_{uuid4().hex}"
    with ExitStack() as resources:
        owner = MilvusClient(uri=endpoint, token=token, dedicated=True)
        resources.callback(owner.close)
        inserted = np.empty((LIFECYCLE_ROWS, DIM), dtype=np.float32)

        def capture_vectors(batch):
            for row in batch:
                inserted[row["id"]] = row["vector"]

        vectors = resources.enter_context(
            search_collection(owner, collection, rows=LIFECYCLE_ROWS, on_insert=capture_vectors)
        )
        probe_distances = [flat_l2_distances(inserted, probe) for probe in vectors[:2]]
        inserted = None  # Retain only distances while the class runs.
        yield collection, vectors, probe_distances


@pytest.fixture
def clean_lifecycle_dataset(request, management_clients):
    # Resolve shared datasets after the function-scoped workload slot is held.
    lifecycle_dataset = request.getfixturevalue("lifecycle_dataset")
    collection, _, _ = lifecycle_dataset
    _, operator = management_clients
    assert not management_records(operator, collection_name=collection)
    yield lifecycle_dataset
    assert not management_records(operator, collection_name=collection)


def assert_l2_baseline(result, row_count):
    (hits,) = result
    ids = [hit["id"] for hit in hits]
    assert len(ids) == len(set(ids)) == TOPK, ids
    assert all(isinstance(pk, (int, np.integer)) and not isinstance(pk, bool) for pk in ids), ids
    assert all(0 <= pk < row_count for pk in ids), ids
    distances = [hit["distance"] for hit in hits]
    assert np.isfinite(distances).all() and 0 <= distances[0] and distances == sorted(distances), distances


def assert_flat_topk(hits, distances, *, odd_ids=False):
    """Check the returned scores and the nearest eligible rows independently of the SDK baseline."""
    ids = np.asarray([hit["id"] for hit in hits])
    if odd_ids:
        assert np.all(ids % 2 == 1), ids
        ids = ids // 2  # Only odd-ID rows are stored in this candidate array.
    scores = [hit["distance"] for hit in hits]
    np.testing.assert_allclose(scores, distances[ids], rtol=1e-5, atol=1e-5)
    np.testing.assert_allclose(scores, np.sort(distances)[:TOPK], rtol=1e-5, atol=1e-5)


def assert_live_request(row):
    assert row.cancellable and row.state in {"Queued", "Running"}, row
    assert row.queued_ms >= 0 and row.elapsed_ms >= 0, row
    if row.state == "Queued":
        assert row.queued_ms == 0, row
    else:
        assert row.task_ids, row
    assert all(type(task) is int and 0 < task < 2**63 for task in row.task_ids), row
    assert len(row.task_ids) == len(set(row.task_ids)), row


def assert_request_progress(row, snapshot):
    """Compare successive live snapshots, including the state just before the first Cancel."""
    assert_live_request(row)
    assert_live_request(snapshot)
    for field in (
        "request_id",
        "proxy_id",
        "type",
        "db_name",
        "collection_name",
        "user",
        "trace_id",
        "expr",
        "nq",
        "topk",
        "start_time_ms",
        "client_addr",
    ):
        assert getattr(snapshot, field) == getattr(row, field), (field, row, snapshot)
    assert snapshot.elapsed_ms >= row.elapsed_ms, (snapshot, row)
    assert set(row.task_ids) <= set(snapshot.task_ids), (row.task_ids, snapshot.task_ids)
    # Once the first task starts, its queue time is fixed even if later tasks join.
    if row.state == "Running":
        assert snapshot.state == "Running" and snapshot.queued_ms == row.queued_ms, (snapshot, row)


def management_snapshot(row):
    """Project an SDK request onto the fields shared with REST management snapshots."""
    return {
        "id": row.request_id,
        "trace": row.trace_id,
        "proxy": row.proxy_id,
        "tasks": row.task_ids,
        "kind": row.type,
        "user": row.user,
        "db": row.db_name,
        "state": row.state,
        "collection": row.collection_name,
        "cancellable": row.cancellable,
        "expr": row.expr,
        "address": row.client_addr,
        "nq": row.nq,
        "topk": row.topk,
        "startTimeMs": row.start_time_ms,
        "queuedMs": row.queued_ms,
        "elapsedMs": row.elapsed_ms,
    }


def assert_management_progress(previous, current):
    for key in (
        "id",
        "trace",
        "proxy",
        "kind",
        "user",
        "db",
        "collection",
        "expr",
        "address",
        "nq",
        "topk",
        "startTimeMs",
    ):
        assert current[key] == previous[key], (key, previous, current)
    for row in (previous, current):
        assert row["cancellable"] is True and row["state"] in {"Queued", "Running"}, row
        tasks = row["tasks"]
        assert all(type(task) is int and 0 < task < 2**63 for task in tasks), row
        assert len(tasks) == len(set(tasks)), row
        if row["state"] == "Running":
            assert tasks, row
    assert set(previous["tasks"]) <= set(current["tasks"]), (previous, current)
    assert current["elapsedMs"] >= previous["elapsedMs"], (previous, current)
    if previous["state"] == "Running":
        assert current["state"] == "Running" and current["queuedMs"] == previous["queuedMs"], current


def assert_complete_cancel_nodes(result, owners):
    # An unreachable Proxy makes unmatched IDs undetermined, even if the known owners answered.
    nodes = result.node_results
    node_ids = {node.node_id for node in nodes}
    assert owners <= node_ids and len(nodes) == len(node_ids), nodes
    assert all(node.node_id > 0 and node.answered and not node.unimplemented for node in nodes), nodes


class TestRunningRequestsLifecycle:
    @pytest.mark.tags(CaseLabel.L0)
    def test_list_and_cancel_search_on_single_proxy(
        self, single_proxy_client, management_clients, running_requests_endpoint, clean_lifecycle_dataset
    ):
        app, node_id = single_proxy_client
        _, operator = management_clients
        collection, vectors, probe_distances = clean_lifecycle_dataset
        filters = {"collection_name": collection}

        def records():
            result = operator.list_running_requests(timeout=10, **filters)
            assert single_node_id(result) == node_id
            return result.requests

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
        assert_l2_baseline(baseline, LIFECYCLE_ROWS)
        assert_flat_topk(baseline[0], probe_distances[0])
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
            assert row.db_name == running_requests_database(running_requests_endpoint) and row.proxy_id == node_id, row
            assert row.nq == NQ and row.topk == TOPK and row.cancellable, row
            assert row.state in {"Queued", "Running"}, row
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
            (snapshot,) = canceled.canceled
            assert_request_progress(row, snapshot)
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
    def test_list_filters_on_configured_endpoint(
        self, management_clients, running_requests_endpoint, clean_lifecycle_dataset, token
    ):
        app, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        expr = "id >= 0"

        trace_id = uuid4().hex
        with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace_id)
            target = wait_for_requests(operator, collection, {expr: call})[expr]
            assert target.trace_id == trace_id, target
            previous = target
            request_id = target.request_id
            database = running_requests_database(running_requests_endpoint)
            assert target.db_name == database and target.collection_name == collection, target
            # An empty user would disable the positive user filter. Explicit tokens override URI credentials.
            endpoint = urlsplit(running_requests_endpoint)
            expected_user = token.partition(":")[0] if token and ":" in token else None
            if not token and endpoint.password:
                expected_user = endpoint.username
            if expected_user:
                assert target.user == expected_user, target
            combined = {
                "db_name": database,
                "collection_name": collection,
                "user": target.user,
                "min_elapsed_ms": max(1, target.elapsed_ms),
            }

            def filtered_ids(client, filters):
                nonlocal previous
                records = management_records(client, owning_proxy_id=target.proxy_id, **filters)
                for row in records:
                    for field in ("db_name", "collection_name", "user"):
                        if filters.get(field):
                            assert getattr(row, field) == filters[field], (filters, row)
                    if filters.get("min_elapsed_ms", 0) > 0:
                        assert row.elapsed_ms >= filters["min_elapsed_ms"], (filters, row)
                    if row.request_id == request_id:
                        assert_request_progress(previous, row)
                        previous = row
                return [row.request_id for row in records]

            for filters in (
                {"db_name": database},
                {"collection_name": collection},
                {"user": target.user},
                {"min_elapsed_ms": 0},
                combined,
            ):
                assert filtered_ids(operator, filters).count(request_id) == 1, filters
            for key, value in {
                "db_name": f"missing_{uuid4().hex}",
                "collection_name": f"missing_{uuid4().hex}",
                "min_elapsed_ms": 90_000,
            }.items():
                filters = {**combined, key: value}
                assert request_id not in filtered_ids(operator, filters), filters
            if operator_token := getenv("MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"):
                privileged = MilvusClient(uri=running_requests_endpoint, token=operator_token, dedicated=True)
                try:
                    assert filtered_ids(privileged, combined).count(request_id) == 1, combined
                    filters = {**combined, "user": f"missing_{uuid4().hex}"}
                    assert request_id not in filtered_ids(privileged, filters), filters
                finally:
                    privileged.close()
            assert not call.done(), "Search completed during the filter checks"
            reason = f"filters-{uuid4().hex}"
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert_running_request_owner_answer(canceled, target.proxy_id)
            assert canceled.not_found == canceled.undetermined == [], canceled
            (snapshot,) = canceled.canceled
            assert_request_progress(previous, snapshot)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message
            assert attempts == {expr: 1}, attempts
            assert not management_records(operator, owning_proxy_id=target.proxy_id, collection_name=collection)

    @pytest.mark.tags(CaseLabel.L1)
    def test_cancel_batch_classifies_live_completed_and_unknown_ids(self, management_clients, clean_lifecycle_dataset):
        app, operator = management_clients
        collection, vectors, probe_distances = clean_lifecycle_dataset
        completed_expr = "id >= 0"
        live_exprs = ("id % 2 == 0", "id >= 0 and id % 2 == 0")
        control_expr = "id % 2 == 1"
        expressions = (*live_exprs, control_expr)
        missing_id = f"unknown_{uuid4().hex}"
        reason = f"batch-{uuid4().hex}"

        # Alternate two distinct probes so repeating the first result cannot satisfy every slot.
        probes = vectors[:2]

        def baselines(expr):
            results = search_for_management(app, collection, probes, expr)
            assert len(results) == 2
            expected = []
            for hits, distances in zip(results, probe_distances, strict=True):
                assert_l2_baseline([hits], LIFECYCLE_ROWS)
                ids = [hit["id"] for hit in hits]
                if expr == control_expr:
                    assert_flat_topk(hits, distances[1::2], odd_ids=True)
                else:
                    assert_flat_topk(hits, distances)
                expected.append((ids, pytest.approx([hit["distance"] for hit in hits])))
            assert expected[0][0] != expected[1][0], "The two probes must distinguish query slots"
            return expected

        def check_batch(results, expected, nq):
            assert len(results) == nq
            for index, hits in enumerate(results):
                ids, scores = expected[index % len(probes)]
                assert [hit["id"] for hit in hits] == ids, index
                assert [hit["distance"] for hit in hits] == scores, index

        with ThreadPoolExecutor(max_workers=len(expressions)) as pool:
            completed_baseline = baselines(completed_expr)
            completed_vectors = probes[np.arange(512) % len(probes)]
            for _ in range(3):
                completed_trace = uuid4().hex
                with dql_rpc_attempts(app) as completed_attempts:
                    observation_ready = Event()
                    completed = None

                    def observe_completed():
                        deadline = monotonic() + 30
                        observation_ready.set()
                        while monotonic() < deadline:
                            matches = [
                                row
                                for row in management_records(operator, collection_name=collection)
                                if row.type == "Search" and row.trace_id == completed_trace
                            ]
                            if matches:
                                assert len(matches) == 1, matches
                                assert matches[0].collection_name == collection, (collection, matches[0])
                                assert matches[0].expr == completed_expr, (completed_expr, matches[0])
                                return matches[0]
                            if completed is not None and completed.done():
                                completed.result()
                                return None
                            sleep(0.01)
                        pytest.fail("List did not capture completed-probe Search within 30 seconds")

                    observer = pool.submit(observe_completed)
                    assert observation_ready.wait(timeout=5)
                    completed = pool.submit(
                        search_for_management,
                        app,
                        collection,
                        completed_vectors,
                        completed_expr,
                        client_request_id=completed_trace,
                    )
                    completed_row = observer.result(timeout=35)
                    completed_results = completed.result(timeout=90)
                    assert completed_attempts == {completed_expr: 1}, (
                        "The completed Search must return from the RPC observed in List",
                        completed_attempts,
                    )
                check_batch(completed_results, completed_baseline, 512)
                if completed_row is not None:
                    break
            else:
                pytest.fail("List did not capture any of three successful completed-ID probes")
            assert_live_request(completed_row)
            assert (completed_row.nq, completed_row.topk) == (len(completed_vectors), TOPK), completed_row
            completed_id = completed_row.request_id
            assert not management_records(
                operator, owning_proxy_id=completed_row.proxy_id, collection_name=collection
            ), "The completed Search left a request registered"
            control_baseline = baselines(control_expr)
            # The control runs to completion. Keep the targets larger so List
            # can observe both before they finish.
            control_nq = 4096
            control_vectors = probes[np.arange(control_nq) % len(probes)]
            start = Barrier(len(expressions))

            control_timeout = 180

            traces = {expr: uuid4().hex for expr in expressions}

            def live_search(expr):
                start.wait(timeout=10)
                if expr != control_expr:
                    return search_for_management(app, collection, vectors, expr, client_request_id=traces[expr])
                started = monotonic()
                try:
                    return search_for_management(
                        app, collection, control_vectors, expr, timeout=control_timeout, client_request_id=traces[expr]
                    )
                finally:
                    print(f"Batch cancel control Search elapsed: {monotonic() - started:.3f}s")

            with dql_rpc_attempts(app) as attempts:
                calls = {expr: pool.submit(live_search, expr) for expr in expressions}
                live = wait_for_requests(operator, collection, calls)
                observed_ids = {row.request_id for row in live.values()}
                assert len(observed_ids) == len(expressions) and completed_id not in observed_ids
                for expr in expressions:
                    row = live[expr]
                    assert_live_request(row)
                    assert (row.user, row.db_name) == (completed_row.user, completed_row.db_name), row
                    assert row.trace_id == traces[expr], row
                    assert (row.nq, row.topk) == (control_nq if expr == control_expr else len(vectors), TOPK), row
                targets = {live[expr].request_id: live[expr] for expr in live_exprs}
                live_ids = targets.keys()
                assert not any(call.done() for call in calls.values()), "Search completed before batch Cancel"
                canceled = operator.cancel_requests(
                    [completed_id, *sorted(live_ids), missing_id], reason=reason, timeout=10
                )
                assert_complete_cancel_nodes(
                    canceled, {completed_row.proxy_id, *(row.proxy_id for row in live.values())}
                )
                assert len(canceled.canceled) == len(live_ids), canceled
                assert {row.request_id for row in canceled.canceled} == live_ids, canceled
                for snapshot in canceled.canceled:
                    assert_request_progress(targets[snapshot.request_id], snapshot)
                assert len(canceled.not_found) == 2 and set(canceled.not_found) == {completed_id, missing_id}, canceled
                assert not canceled.undetermined, canceled
                for expr in live_exprs:
                    with pytest.raises(MilvusException) as error:
                        calls[expr].result(timeout=60)
                    assert error.value.code == 3002 and reason in error.value.message
                control_results = calls[control_expr].result(timeout=control_timeout)
                assert attempts == dict.fromkeys(expressions, 1), attempts
                check_batch(control_results, control_baseline, control_nq)

            remaining = operator.list_running_requests(collection_name=collection, timeout=10)
            assert remaining.complete and remaining.node_results, remaining
            for proxy_id in {row.proxy_id for row in live.values()}:
                assert_running_request_owner_answer(remaining, proxy_id)
            assert not remaining.requests, remaining

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_duplicate_live_cancel_id_and_post_exit_retry(
        self, running_requests_endpoint, transport, management_clients, token, clean_lifecycle_dataset
    ):
        app, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        expr = "id >= 0"
        reason = f"duplicate-{uuid4().hex}"
        unknown = f"unknown_{uuid4().hex}"

        def cancel(ids, owner):
            if transport == "python":
                result = operator.cancel_requests(ids, reason=reason, timeout=10)
                assert_complete_cancel_nodes(result, {owner})
                return result.canceled, result.not_found, result.undetermined
            result = rest_management_call(running_requests_endpoint, token, "cancel", ids=ids, reason=reason)
            assert result["code"] == 0 and owner in result["nodes"], result
            return result["rows"], result["not_found"], result["undetermined"]

        trace = uuid4().hex
        with (
            dql_rpc_attempts(app) as attempts,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace)
            row = wait_for_requests(operator, collection, {expr: call})[expr]
            assert row.trace_id == trace and row.cancellable, row
            assert not call.done(), "Search completed before duplicate-ID Cancel"
            request_id = row.request_id
            canceled, not_found, undetermined = cancel([request_id, request_id, unknown], row.proxy_id)
            (snapshot,) = canceled
            if transport == "python":
                assert_request_progress(row, snapshot)
            else:
                assert_management_progress(management_snapshot(row), snapshot)
            assert not_found == [unknown] and not undetermined, (not_found, undetermined)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            assert attempts == {expr: 1}, attempts
            assert not management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            assert cancel([request_id, request_id], row.proxy_id) == ([], [request_id], [])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("exit_kind", ["deadline", "disconnect"])
    def test_client_exit_removes_running_request(self, exit_kind, management_clients, monkeypatch, request):
        app, operator = management_clients
        expr = "id >= 0"
        trace_id = uuid4().hex
        handler = app._get_connection()
        original = handler._stub.Search
        ready = Event()
        calls = []
        deadline_seconds = 3
        rpc_timings = []

        def capture(*args, **kwargs):
            rpc_timeout = args[1] if len(args) > 1 else kwargs.get("timeout")
            started = monotonic()
            call = original.future(*args, **kwargs)
            calls.append(call)
            ready.set()
            try:
                return call.result()
            finally:
                rpc_timings.append((rpc_timeout, monotonic() - started))

        if exit_kind == "deadline":
            collection = f"running_requests_client_exit_{uuid4().hex}"
            # The larger deadline workload can take longer to drop on distributed CI.
            dataset = search_collection(operator, collection, rows=150_000, drop_timeout=120)
        else:
            collection, shared_vectors, _ = request.getfixturevalue("clean_lifecycle_dataset")
            dataset = nullcontext(shared_vectors)

        with dataset as vectors, monkeypatch.context() as patch:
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
                assert row.request_id and row.collection_name == collection, row
                assert row.state in {"Queued", "Running"}, row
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
                    ((rpc_timeout, elapsed),) = rpc_timings
                    assert rpc_timeout == deadline_seconds, (
                        f"Search RPC timeout was {rpc_timeout!r}, expected the {deadline_seconds}s client deadline"
                    )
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
        self, management_clients, running_requests_endpoint, token, clean_lifecycle_dataset, monkeypatch
    ):
        _, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        expression = "id >= 0"
        trace_id = uuid4().hex

        async def exercise(vectors):
            caller = AsyncMilvusClient(uri=running_requests_endpoint, token=token, dedicated=True)
            try:
                stub = (await caller._get_connection())._async_stub
                original_search = stub.Search
                rpc_calls = []

                def capture_search(*args, **kwargs):
                    rpc = original_search(*args, **kwargs)
                    rpc_calls.append(rpc)
                    return rpc

                monkeypatch.setattr(stub, "Search", capture_search)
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
                            if search.done():
                                await search
                                pytest.fail("Search finished before asyncio cancellation")
                            matches = [row for row in rows if row.trace_id == trace_id]
                            if matches:
                                (row,) = matches
                                assert row.collection_name == collection and row.type == "Search", row
                                assert row.request_id and row.expr == expression, row
                                assert row.cancellable and row.state in {"Queued", "Running"}, row
                                break
                            await asyncio.sleep(0.02)
                    (original_rpc,) = rpc_calls
                    assert not original_rpc.done(), "Search RPC finished before asyncio cancellation"
                    assert search.cancel(), "Search finished before asyncio cancellation"
                    async with asyncio.timeout(10):
                        with pytest.raises(asyncio.CancelledError):
                            await search
                        # A canceled Python task can leave a shielded RPC running until it succeeds.
                        assert await original_rpc.code() == grpc.StatusCode.CANCELLED
                        assert len(rpc_calls) == 1
                        assert (await caller._get_connection())._async_stub is stub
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

        asyncio.run(exercise(vectors))


def assert_rest_canceled(outcome, reason):
    assert type(outcome["code"]) is int and outcome["code"] == 3002, outcome
    assert isinstance(outcome["message"], str) and reason in outcome["message"], outcome


def checked_rest_management_data(body, action, *, expected_owners=()):
    """Check raw REST snapshots before interpreting an empty or filtered result."""
    assert type(body["code"]) is int and body["code"] == 0, body
    data = body["data"]
    nodes = data["nodeResults"]
    assert isinstance(nodes, list) and nodes, data
    node_ids = set()
    for node in nodes:
        node_id = node["nodeId"]
        assert type(node_id) is int and node_id > 0 and node_id not in node_ids, nodes
        assert type(node["code"]) is int and node["code"] == 0, node
        assert node["message"] == "" and node["unimplemented"] is False, node
        node_ids.add(node_id)
    assert set(expected_owners) <= node_ids, data
    rows = data["requests" if action == "list" else "canceled"]
    assert isinstance(rows, list), data
    seen = set()
    for row in rows:
        request_id = row["requestId"]
        assert isinstance(request_id, str) and request_id and request_id not in seen, row
        seen.add(request_id)
        for field in ("type", "dbName", "collectionName", "user", "clientAddr", "traceId", "expr"):
            assert isinstance(row[field], str), (field, row)
        assert type(row["proxyId"]) is int and row["proxyId"] in node_ids, (row, nodes)
        assert row["cancellable"] is True and row["state"] in {"Queued", "Running", "Canceling"}, row
        for field in ("nq", "topk", "startTimeMs", "queuedMs", "elapsedMs"):
            assert type(row[field]) is int and row[field] >= 0, (field, row)
        if row["state"] == "Queued":
            assert row["queuedMs"] == 0, row
        # Without an explicit Int64 header either wire format may be configured.
        tasks = row["taskIds"]
        assert isinstance(tasks, list), row
        task_ids = {int64_value(task) for task in tasks}
        assert len(task_ids) == len(tasks) and all(task > 0 for task in task_ids), row
        if row["state"] == "Running":
            assert task_ids, row
    return data


def rest_management_call(uri, token, action, *, collection="", ids=(), reason="", db=""):
    headers = {"Accept-Type-Allow-Int64": "true"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    payload = {"collectionName": collection} if action == "list" else {"requestIds": list(ids), "reason": reason}
    if action == "list" and db:
        payload["dbName"] = db
    response = post_running_requests_rest(uri, f"requests/running/{action}", json=payload, headers=headers, timeout=10)
    response.raise_for_status()
    data = checked_rest_management_data(response.json(), action)
    rows = []
    for row in data["requests" if action == "list" else "canceled"]:
        if action == "list":
            assert not collection or row["collectionName"] == collection, row
            assert not db or row["dbName"] == db, row
        assert row["type"] in {"Search", "HybridSearch", "Query"}, row
        assert all(type(task) is int for task in row["taskIds"]), row
        rows.append(
            dict(
                id=row["requestId"],
                trace=row["traceId"],
                proxy=row["proxyId"],
                tasks=row["taskIds"],
                kind=row["type"],
                user=row["user"],
                db=row["dbName"],
                state=row["state"],
                collection=row["collectionName"],
                cancellable=row["cancellable"],
                expr=row["expr"],
                address=row["clientAddr"],
                **{field: row[field] for field in ("nq", "topk", "startTimeMs", "queuedMs", "elapsedMs")},
            )
        )
    not_found, undetermined = [], []
    if action == "cancel":
        not_found, undetermined = data["notFound"], data["undetermined"]
        for outcome in (not_found, undetermined):
            assert isinstance(outcome, list) and all(isinstance(item, str) and item for item in outcome), data
    return dict(
        code=0,
        rows=rows,
        nodes={node["nodeId"] for node in data["nodeResults"]},
        not_found=not_found,
        undetermined=undetermined,
    )


def assert_rest_request_progress(row, snapshot):
    for field in (
        "requestId",
        "proxyId",
        "type",
        "dbName",
        "collectionName",
        "user",
        "clientAddr",
        "traceId",
        "expr",
        "nq",
        "topk",
        "startTimeMs",
    ):
        assert snapshot[field] == row[field], (field, row, snapshot)
    assert row["state"] in {"Queued", "Running"} and snapshot["state"] in {"Queued", "Running"}, snapshot
    assert snapshot["elapsedMs"] >= row["elapsedMs"], (row, snapshot)
    assert set(map(int, row["taskIds"])) <= set(map(int, snapshot["taskIds"])), (row, snapshot)
    if row["state"] == "Running":
        assert snapshot["state"] == "Running" and snapshot["queuedMs"] == row["queuedMs"], (row, snapshot)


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
            result = checked_rest_management_data(response.json(), "list", expected_owners=expected_owners)
            return result["requests"]

        created = False
        try:
            default.create_database(db, timeout=30)
            created = True
            other = MilvusClient(uri=uri, token=token, db_name=db, dedicated=True)
            try:
                with (
                    search_collection(default, collection, rows=30_000) as first_vectors,
                    search_collection(other, collection, rows=30_000) as second_vectors,
                    dql_rpc_attempts(default) as source_attempts,
                    dql_rpc_attempts(other) as other_attempts,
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
                        assert row["type"] == "Search" and row["collectionName"] == collection, row
                        assert (row["expr"], row["nq"], row["topk"]) == (expr, NQ, TOPK), row
                    assert {row["dbName"]: row["traceId"] for row in rows} == traces, rows
                    latest = {row["dbName"]: row for row in rows}
                    ids = {row["dbName"]: row["requestId"] for row in rows}
                    assert len(set(ids.values())) == 2
                    owners_by_db = {row["dbName"]: row["proxyId"] for row in rows}
                    owners = set(owners_by_db.values())
                    for name, header_db in ((source_db, None), (db, source_db)):
                        scoped = records({"dbName": name}, header_db=header_db, expected_owners=owners)
                        assert len(scoped) == 1, scoped
                        current = scoped[0]
                        assert_rest_request_progress(latest[name], current)
                        latest[name] = current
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
                        assert_live_request(snapshot)
                        previous = latest[name]
                        assert (snapshot.collection_name, snapshot.type, snapshot.expr) == (collection, "Search", expr)
                        assert (snapshot.nq, snapshot.topk) == (NQ, TOPK)
                        assert (snapshot.user, snapshot.start_time_ms) == (previous["user"], previous["startTimeMs"])
                        assert snapshot.client_addr == previous["clientAddr"]
                        assert snapshot.elapsed_ms >= previous["elapsedMs"]
                        assert set(map(int, previous["taskIds"])) <= set(snapshot.task_ids)
                        if previous["state"] == "Running":
                            assert snapshot.state == "Running" and snapshot.queued_ms == previous["queuedMs"]
                        assert not cancel.not_found and not cancel.undetermined, cancel
                    for name, call in calls.items():
                        with pytest.raises(MilvusException) as failure:
                            call.result(timeout=90)
                        assert failure.value.code == 3002, failure.value
                        assert reasons[name] in failure.value.message, (
                            f"Search from {name} received the wrong cancel reason"
                        )
                    assert source_attempts == {expr: 1}, source_attempts
                    assert other_attempts == {expr: 1}, other_attempts
                    assert not records({}, expected_owners=owners)
            finally:
                other.close()
        finally:
            if created or db in default.list_databases(timeout=30):
                default.drop_database(db, timeout=30)


@pytest.fixture(scope="class")
def dql_flat_dataset(request, dataset_owner):
    collection = f"running_requests_dql_flat_{uuid4().hex}"
    row_count = 30_000
    # Only the odd-ID control Query returns vectors. Avoid retaining boxed Python floats.
    expected_vectors = np.empty((row_count // 2, DIM), dtype=np.float32)

    def capture_vectors(batch):
        for row in batch:
            if row["id"] % 2:
                expected_vectors[row["id"] // 2] = row["vector"]

    with search_collection(dataset_owner, collection, rows=row_count, on_insert=capture_vectors) as vectors:
        yield collection, vectors, expected_vectors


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
    def test_cancel_dql_on_configured_endpoint(
        self, management_clients, request_type, index_type, request, running_requests_endpoint
    ):
        app, operator = management_clients
        fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
        query_limit = 12_000
        reason = f"dql-{uuid4().hex}"
        target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))
        target_nq = 2048 if request_type == "HybridSearch" else 12_288
        control_nq = 1024 if request_type == "HybridSearch" else 4096
        if index_type == "IVF_FLAT":
            # The surviving Search must reach List without occupying the CI executor for too long.
            control_nq = 2048

        if index_type == "FLAT" and request_type != "HybridSearch":
            collection, shared_vectors, expected_vectors = request.getfixturevalue("dql_flat_dataset")
            assert not management_records(operator, collection_name=collection)
            dataset = nullcontext(shared_vectors)
        else:
            collection = f"running_requests_dql_{uuid4().hex}"
            if request_type == "HybridSearch":
                # Baseline and HybridSearch can both read the wrong field. Retain only eligible rows.
                branch_vectors = {field: np.empty((query_limit, DIM), dtype=np.float32) for field in fields}

                def capture_branches(batch):
                    for row in batch:
                        pk = row["id"]
                        if pk < 2 * query_limit and pk % 2:
                            for name in fields:
                                branch_vectors[name][pk // 2] = row[name]

            dataset = search_collection(
                app,
                collection,
                fields=fields,
                index_type=index_type,
                rows=30_000,
                on_insert=capture_branches if request_type == "HybridSearch" else None,
            )

        with dataset as vectors:
            if index_type == "IVF_FLAT":
                segments = app.list_loaded_segments(collection, timeout=10)
                assert segments and all(
                    segment.state_name == "Sealed" and segment.index_id > 0 for segment in segments
                ), segments

            def execute(client, expr, data, *, trace_id=None):
                options = {"client_request_id": trace_id} if trace_id is not None else {}
                if request_type == "Query":
                    return client.query(
                        collection,
                        filter=expr,
                        output_fields=["id", "vector"],
                        limit=query_limit,
                        timeout=90,
                        **options,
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
                    return client.hybrid_search(
                        collection, requests, RRFRanker(k=60), limit=TOPK, timeout=90, **options
                    )
                return client.search(
                    collection,
                    data,
                    anns_field="vector",
                    filter=expr,
                    limit=TOPK,
                    search_params={"metric_type": "L2", "params": {"nprobe": 128} if index_type == "IVF_FLAT" else {}},
                    timeout=180 if index_type == "IVF_FLAT" and expr == control_expr and trace_id is not None else 90,
                    **options,
                )

            if request_type != "Query":
                control_baselines = []
                for probe in (vectors[:1], vectors[1:2]):
                    result = execute(app, control_expr, probe)
                    if request_type == "Search":
                        assert_l2_baseline(result, 2 * query_limit)
                        if index_type == "FLAT":
                            distances = flat_l2_distances(expected_vectors[:query_limit], probe[0])
                            assert_flat_topk(result[0], distances, odd_ids=True)
                    (baseline,) = result
                    assert len(baseline) == TOPK
                    expected_ids = [hit["id"] for hit in baseline]
                    assert len(set(expected_ids)) == TOPK, expected_ids
                    assert all(0 <= pk < 2 * query_limit and pk % 2 == 1 for pk in expected_ids), expected_ids
                    if request_type == "HybridSearch":
                        fused = {}
                        for field in fields:
                            branch_result = app.search(
                                collection,
                                probe,
                                anns_field=field,
                                filter=control_expr,
                                limit=TOPK,
                                search_params={"metric_type": "L2"},
                                timeout=90,
                            )
                            assert_l2_baseline(branch_result, 2 * query_limit)
                            (branch,) = branch_result
                            distances = flat_l2_distances(branch_vectors[field], probe[0])
                            assert_flat_topk(branch, distances, odd_ids=True)
                            for rank, hit in enumerate(branch, start=1):
                                pk = hit["id"]
                                fused[pk] = fused.get(pk, 0.0) + 1.0 / (60 + rank)
                        ranked = sorted(fused, key=lambda pk: (-fused[pk], pk))[:TOPK]
                        assert expected_ids == ranked, baseline
                        assert [hit["distance"] for hit in baseline] == pytest.approx([fused[pk] for pk in ranked])
                    expected_scores = pytest.approx([hit["distance"] for hit in baseline])
                    control_baselines.append((expected_ids, expected_scores))
                assert control_baselines[0][0] != control_baselines[1][0], "Control probes must have different results"
            if request_type == "HybridSearch":
                branch_vectors.clear()
            control_data = vectors[np.arange(control_nq) % 2]
            start = Barrier(2)
            traces = {expr: uuid4().hex for expr in (target_expr, control_expr)}

            def invoke(expr, data):
                start.wait(timeout=10)
                return execute(app, expr, data, trace_id=traces[expr])

            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=3) as pool:
                observation_ready = Event()
                calls = {}

                expected_exprs = {target_expr, control_expr}

                def observe_live():
                    deadline = monotonic() + 30
                    observation_ready.set()
                    while monotonic() < deadline:
                        matches = [
                            row
                            for row in management_records(operator, collection_name=collection)
                            if row.type == request_type and row.expr in expected_exprs
                        ]
                        assert all(row.collection_name == collection for row in matches), (collection, matches)
                        if {row.expr for row in matches} == expected_exprs:
                            assert len(matches) == len(expected_exprs), matches
                            return {row.expr: row for row in matches}
                        for call in list(calls.values()):
                            if call.done():
                                call.result()
                                pytest.fail(f"{request_type} completed before List captured all expected requests")
                        sleep(0.005)
                    pytest.fail("List did not capture all expected requests within 30 seconds")

                observer = pool.submit(observe_live)
                assert observation_ready.wait(timeout=5)
                calls[target_expr] = pool.submit(invoke, target_expr, vectors[:target_nq])
                calls[control_expr] = pool.submit(invoke, control_expr, control_data)
                live = observer.result(timeout=35)
                target, control = live[target_expr], live[control_expr]
                assert target.request_id != control.request_id
                assert target.user == control.user, (target, control)
                for expr, row in live.items():
                    assert_live_request(row)
                    assert row.db_name == running_requests_database(running_requests_endpoint), row
                    assert row.collection_name == collection and row.trace_id == traces[expr], row
                    request_nq = target_nq if expr == target_expr else control_nq
                    expected_metadata = (
                        (0, query_limit) if request_type == "Query" else (request_nq * len(fields), TOPK)
                    )
                    assert (row.nq, row.topk) == expected_metadata, row
                assert not any(call.done() for call in calls.values()), "Both calls must be in flight before Cancel"

                canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
                assert [row.request_id for row in canceled.canceled] == [target.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                assert_running_request_owner_answer(canceled, target.proxy_id)
                (snapshot,) = canceled.canceled
                assert_request_progress(target, snapshot)
                with pytest.raises(MilvusException) as error:
                    calls[target_expr].result(timeout=60)
                assert error.value.code == 3002 and reason in error.value.message

                result = calls[control_expr].result(timeout=180 if index_type == "IVF_FLAT" else 90)
                assert attempts == dict.fromkeys(calls, 1), attempts
                if request_type == "Query":
                    ids = [row["id"] for row in result]
                    assert sorted(ids) == list(range(1, 2 * query_limit, 2))
                    np.testing.assert_array_equal(
                        [row["vector"] for row in result], expected_vectors[np.asarray(ids) // 2]
                    )
                else:
                    assert len(result) == control_nq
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
            assert error.value.code == 2032, error.value
            assert "vector dimension mismatch" in error.value.message, error.value
            assert list_snapshot() == expected_nodes


@pytest.fixture(scope="class")
def dataset_owner(request):
    endpoint = (
        request.config.getoption("--uri")
        or f"http://{request.config.getoption('--host')}:{request.config.getoption('--port')}"
    )
    owner = MilvusClient(uri=endpoint, token=request.config.getoption("--token"), dedicated=True)
    request.addfinalizer(owner.close)
    return owner


@pytest.fixture(scope="class")
def external_dataset(request, dataset_owner, minio_env):
    @cache
    def prepare(kind):
        return prepare_running_request_external_collection(request, dataset_owner, minio_env, kind)

    return prepare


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
        external_dataset,
        management_clients,
        host,
        port,
        token,
    ):
        app, operator = management_clients
        collection, vectors = external_dataset(kind)
        assert not management_records(operator, collection_name=collection)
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
            return checked_rest_management_data(body, action)

        # REST management still uses the SDK for external Search.
        rest_query = transport == "rest" and kind == "Query"
        database = running_requests_database(running_requests_endpoint)
        target_nq, target_limit = (8192, 1) if kind == "Search" else (0, 16_000)

        def invoke(client, nq, filter_expr=expr, *, trace_id=None, query_limit=target_limit):
            if rest_query:
                response = post_running_requests_rest(
                    running_requests_endpoint,
                    "entities/query",
                    headers=headers,
                    json={
                        "collectionName": collection,
                        "filter": filter_expr,
                        "outputFields": ["id", "embedding"],
                        "limit": query_limit,
                    },
                    timeout=90,
                )
                response.raise_for_status()
                body = response.json()
                assert type(body["code"]) is int, body.get("message")
                if body["code"]:
                    assert isinstance(body.get("message"), str), body
                    raise MilvusException(code=body["code"], message=body["message"])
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
                limit=query_limit,
                timeout=90,
                **({"client_request_id": trace_id} if trace_id else {}),
            )

        def sdk_int64(value):
            # The SDK preserves the distinction between Int64 and VarChar. Only REST may stringify Int64.
            assert isinstance(value, (int, np.integer)) and not isinstance(value, bool), value
            return int64_value(value)

        def check_search_result(result):
            ((hit,),) = result
            entity = hit.get("entity")
            assert entity is not None and "id" in entity and sdk_int64(entity["id"]) == 0, hit
            assert hit["distance"] == pytest.approx(0, abs=1e-5), hit
            # Hit["id"] falls back to the projected field. Hit.id reads the actual primary key.
            return sdk_int64(hit.id)

        # Use an interior range so the unfiltered first page cannot satisfy the control.
        control_ids = range(12_000, 16_000)

        def check_query_result(rows):
            decode_id = int64_value if rest_query else sdk_int64
            ids = [decode_id(row["id"]) for row in rows]
            assert len(ids) == len(control_ids) and set(ids) == set(control_ids)
            embeddings = np.asarray([row["embedding"] for row in rows])
            expected = vectors[ids]
            assert embeddings.shape == expected.shape, (
                f"External Query returned embedding shape {embeddings.shape}, expected {expected.shape}"
            )
            # Query returns stored FloatVectors. Convert JSON numbers back to float32 before comparing.
            assert embeddings.dtype.kind in "fi", embeddings.dtype
            np.testing.assert_array_equal(
                embeddings.astype(np.float32, copy=False),
                expected,
                err_msg="External Query returned incorrect embeddings",
            )

        control_filter = f"id >= {control_ids.start} and id < {control_ids.stop}" if kind == "Query" else expr
        if kind == "Search":
            (mapping,) = operator.query(
                collection, filter="id == 0", output_fields=["id", "__virtual_pk__"], limit=1, timeout=30
            )
            assert sdk_int64(mapping["id"]) == 0, mapping
            expected_virtual_id = sdk_int64(mapping["__virtual_pk__"])
            assert expected_virtual_id & 0xFFFFFFFF < len(vectors), mapping
            assert check_search_result(invoke(operator, 1, control_filter)) == expected_virtual_id
        else:
            check_query_result(invoke(operator, 1, control_filter, query_limit=len(control_ids)))

        with (
            nullcontext() if rest_query else dql_rpc_attempts(app) as attempts,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            trace_id = None if rest_query else uuid4().hex
            call = pool.submit(invoke, app, target_nq, trace_id=trace_id)
            if transport == "rest":
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    listed = post("list", {"collectionName": collection})
                    rows = [row for row in listed["requests"] if row["expr"] == expr and row["type"] == kind]
                    if rows:
                        assert len(rows) == 1, rows
                        assert (rows[0]["collectionName"], rows[0]["dbName"]) == (collection, database), rows
                        assert (rows[0]["nq"], rows[0]["topk"]) == (target_nq, target_limit), rows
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
                assert_rest_request_progress(rows[0], first)
            else:
                row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
                assert row.trace_id == trace_id and row.db_name == database, row
                assert (row.nq, row.topk) == (target_nq, target_limit), row
                request_id, owner = row.request_id, row.proxy_id
                assert not call.done(), "External DQL completed before SDK Cancel"
                canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert_running_request_owner_answer(canceled, owner)
                assert [row.request_id for row in canceled.canceled] == [request_id], canceled
                (snapshot,) = canceled.canceled
                assert_request_progress(row, snapshot)
                assert canceled.not_found == canceled.undetermined == [], canceled

            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message

            if attempts is not None:
                assert sum(attempts.values()) == 1, f"Canceled external {kind} must use one RPC: {attempts}"

        remaining = management_records(operator, owning_proxy_id=owner, collection_name=collection)
        assert not remaining, remaining
        with nullcontext() if rest_query else dql_rpc_attempts(operator) as control_attempts:
            if kind == "Search":
                assert check_search_result(invoke(operator, 1, control_filter)) == expected_virtual_id
            else:
                check_query_result(invoke(operator, 1, control_filter, query_limit=len(control_ids)))
        if control_attempts is not None:
            assert sum(control_attempts.values()) == 1, f"Control external {kind} must use one RPC: {control_attempts}"


def assert_bm25_matches(probes, results):
    # Even IDs contain the extra term "search". Without that term, length normalization
    # favors shorter odd-ID documents. An SDK baseline alone cannot detect two swapped groups.
    parity = {"request cancellation search": 0, "request cancellation": 1}
    assert len(results) == len(probes)
    for slot, (text, hits) in enumerate(zip(probes, results)):
        assert all(hit["id"] % 2 == parity[text] and hit["distance"] > 0 for hit in hits), (slot, text, hits)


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
        row_count = INDEXED_BM25_ROWS if path == "bm25" else INDEXED_ROWS
        queries = {target_expr: vectors, control_expr: vectors[:4096]}
        baseline = search(app, queries[control_expr], filter_expr=control_expr)
        # These fixtures have varied probes. A batch decoder copying one slot
        # into every position could otherwise corrupt both responses identically.
        assert len(baseline) == len(queries[control_expr])
        if path == "bm25":
            # The fixture alternates two texts. Every repetition must return
            # its own score sequence, even if tied primary keys change.
            assert_bm25_matches(queries[control_expr], baseline)
            by_text = {}
            for text, hits in zip(queries[control_expr], baseline):
                scores = [hit["distance"] for hit in hits]
                expected = by_text.setdefault(text, scores)
                assert scores == pytest.approx(expected), text
            assert len(by_text) == 2
            assert min(by_text["request cancellation search"]) > max(by_text["request cancellation"])
        else:
            first_scores = [hit["distance"] for hit in baseline[0]]
            assert any([hit["distance"] for hit in hits] != first_scores for hits in baseline[1:]), path
        if path == "binary":
            # Reconstruct the seeded BIN_FLAT data and compute Hamming distances by query slot.
            rng = np.random.default_rng(13)
            stored = rng.integers(0, 256, (row_count, 16), dtype=np.uint8)
            eligible_ids = np.arange(row_count)[np.arange(row_count) % 4 >= 2]
            popcount = np.unpackbits(np.arange(256, dtype=np.uint8)[:, None], axis=1).sum(axis=1)

            def check_binary_slots(results):
                for probe, hits in zip(queries[control_expr][:2], results[:2]):
                    distances = popcount[stored[eligible_ids] ^ np.frombuffer(probe, dtype=np.uint8)].sum(axis=1)
                    scores = np.sort(distances)[:TOPK]
                    ids = [hit["id"] for hit in hits]
                    assert len(ids) == len(set(ids)) == TOPK
                    assert all(0 <= pk < row_count and pk % 4 >= 2 for pk in ids)
                    actual = popcount[stored[ids] ^ np.frombuffer(probe, dtype=np.uint8)].sum(axis=1)
                    np.testing.assert_array_equal(actual, scores)
                    np.testing.assert_array_equal([hit["distance"] for hit in hits], scores)

            check_binary_slots(baseline)
        start = Barrier(2)

        def invoke(expr):
            start.wait(timeout=10)
            return search(app, queries[expr], filter_expr=expr)

        with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
            calls = {expr: pool.submit(invoke, expr) for expr in (target_expr, control_expr)}
            rows = wait_for_requests(operator, collection, calls)
            target, control = rows[target_expr], rows[control_expr]
            assert (target.user, target.db_name) == (control.user, control.db_name), (target, control)
            for expr, row in rows.items():
                assert_live_request(row)
                assert row.nq == len(queries[expr]) and row.topk == TOPK, row
            assert target.request_id != control.request_id

            def require_in_flight():
                for expr, call in calls.items():
                    if call.done():
                        call.result()
                        pytest.fail(f"Search {expr!r} completed before Cancel")

            require_in_flight()
            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            assert_running_request_owner_answer(canceled, target.proxy_id)
            (snapshot,) = canceled.canceled
            assert_request_progress(target, snapshot)
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                calls[target_expr].result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message
            control_hits = calls[control_expr].result(timeout=90)
            assert attempts == dict.fromkeys(calls, 1), attempts
            if path == "bm25":
                assert_bm25_matches(queries[control_expr], control_hits)
            if path == "binary":
                check_binary_slots(control_hits)
                assert len(control_hits) == len(baseline)
                for probe, expected, hits in zip(queries[control_expr], baseline, control_hits):
                    assert len(expected) == len(hits) == TOPK
                    scores = [hit["distance"] for hit in expected]
                    assert scores == sorted(scores)
                    for group in (expected, hits):
                        ids = [hit["id"] for hit in group]
                        assert len(set(ids)) == TOPK
                        assert all(0 <= pk < row_count and pk % 4 >= 2 for pk in ids)
                        actual_scores = popcount[stored[ids] ^ np.frombuffer(probe, dtype=np.uint8)].sum(axis=1)
                        np.testing.assert_array_equal(actual_scores, scores)
                        np.testing.assert_array_equal([hit["distance"] for hit in group], scores)
            else:
                assert_ranked_control(
                    control_hits,
                    baseline,
                    queries[control_expr],
                    search,
                    app,
                    descending=path in ("sparse", "bm25"),
                    eligible=lambda pk: 0 <= pk < row_count and pk % 4 >= 2,
                )

        remaining = operator.list_running_requests(collection_name=collection, timeout=10)
        assert remaining.complete, remaining
        for owner in {target.proxy_id, control.proxy_id}:
            assert_running_request_owner_answer(remaining, owner)
        assert not remaining.requests, remaining.requests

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
            result = rest_management_call(uri, token, "list", collection=collection)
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
        row_count = INDEXED_BM25_ROWS if path == "bm25" else INDEXED_ROWS
        with (
            nullcontext() if query_transport == "rest" else dql_rpc_attempts(app) as attempts,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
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
                    assert rows[0]["db"] == running_requests_database(uri), rows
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
            canceled = rest_management_call(uri, token, "cancel", ids=[request_id], reason=reason)
            assert canceled["code"] == 0, canceled
            assert owning_proxy_id in canceled["nodes"], canceled
            assert [row["id"] for row in canceled["rows"]] == [request_id], canceled
            (snapshot,) = canceled["rows"]
            assert_management_progress(rows[0], snapshot)
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            if query_transport == "rest":
                outcome = call.result(timeout=95)
                assert_rest_canceled(outcome, reason)
            else:
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=95)
                assert error.value.code == 3002 and reason in error.value.message
                assert attempts == {expr: 1}, f"Canceled indexed Search must use one RPC: {attempts}"
        remaining = records(owning_proxy_id=owning_proxy_id)
        assert not remaining, remaining
        if query_transport == "rest":
            result = rest_search(vectors[:1])
            assert type(result["code"]) is int and result["code"] == 0, result
            assert result["topks"] == [TOPK] and type(result["topks"][0]) is int, result
            assert all(type(hit["distance"]) in (int, float) for hit in result["data"]), result
            actual = [[{"id": int64_value(hit["id"]), "distance": hit["distance"]} for hit in result["data"]]]
        else:
            # Count only the recovery probe. Verifying tied hits can issue a separate filtered Search.
            with dql_rpc_attempts(app) as control_attempts:
                actual = search(app, vectors[:1], filter_expr=expr)
                assert control_attempts == {expr: 1}, f"Indexed control Search must use one RPC: {control_attempts}"
        if path == "bm25":
            assert_bm25_matches(vectors[:1], baseline)
            assert_bm25_matches(vectors[:1], actual)
        assert_ranked_control(
            actual,
            baseline,
            vectors[:1],
            search,
            app,
            descending=path in {"sparse", "bm25"},
            eligible=lambda pk: 0 <= pk < row_count,
        )


def iterator_page_ids(page, kind, batch_size, row_count):
    ids = list(page.ids()) if kind == "Search" else [row["id"] for row in page]
    assert len(ids) == batch_size
    assert all(isinstance(pk, (int, np.integer)) and not isinstance(pk, bool) and 0 <= pk < row_count for pk in ids), (
        "Invalid Int64 primary key in iterator page"
    )
    assert len(set(ids)) == batch_size
    return ids


def flat_l2_distances(inserted_vectors, probe):
    # Bound temporary memory while computing exact squared L2 on the inserted float32 data.
    by_id = np.empty(len(inserted_vectors), dtype=np.float64)
    for start in range(0, len(by_id), 5000):
        batch = slice(start, start + 5000)
        delta = inserted_vectors[batch].astype(np.float64) - probe
        by_id[batch] = np.einsum("ij,ij->i", delta, delta)
    return by_id


def assert_search_iterator_page(actual, actual_ids, expected, batch_size, oracle, *, offset, lower_bound=0.0):
    by_id, ranked = oracle
    row_count = len(by_id)
    expected_ids = iterator_page_ids(expected, "Search", batch_size, row_count)
    distances = list(actual.distances())
    expected_distances = list(expected.distances())
    assert len(distances) == len(expected_distances) == batch_size
    assert np.isfinite(distances).all(), "Non-finite L2 distance in iterator page"
    assert distances[0] >= lower_bound, (distances[0], lower_bound)
    assert all(left <= right for left, right in zip(distances, distances[1:])), "L2 page is out of order"
    assert set(actual_ids) == set(expected_ids)
    np.testing.assert_allclose(distances, by_id[actual_ids], rtol=1e-5, atol=1e-5)
    np.testing.assert_allclose(distances, ranked[offset : offset + batch_size], rtol=1e-5, atol=1e-5)
    assert dict(zip(actual_ids, distances)) == pytest.approx(dict(zip(expected_ids, expected_distances)))
    return distances[-1]


def assert_query_iterator_page(page, ids, start, batch_size, inserted_vectors):
    assert ids == list(range(start, start + batch_size))
    np.testing.assert_array_equal([row["vector"] for row in page], inserted_vectors[start : start + batch_size])


@pytest.fixture(scope="class")
def iterator_dataset(request):
    endpoint = (
        request.config.getoption("--uri")
        or f"http://{request.config.getoption('--host')}:{request.config.getoption('--port')}"
    )
    token = request.config.getoption("--token")
    collection = f"running_requests_iterator_{uuid4().hex}"
    row_count = 40_000
    inserted_vectors = np.empty((row_count, DIM), dtype=np.float32)

    def capture_vectors(batch):
        for row in batch:
            inserted_vectors[row["id"]] = row["vector"]

    with ExitStack() as resources:
        owner = MilvusClient(uri=endpoint, token=token, dedicated=True)
        resources.callback(owner.close)
        vectors = resources.enter_context(
            search_collection(owner, collection, rows=row_count, on_insert=capture_vectors)
        )
        yield collection, vectors, row_count, inserted_vectors


class TestRunningRequestsIterators:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    @pytest.mark.parametrize("kind", ["Search", "Query"], ids=["search-iterator", "query-iterator"])
    def test_cancel_iterator_batch_preserves_independent_iterator(
        self,
        running_requests_endpoint,
        kind,
        request,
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
        collection, vectors, row_count, inserted_vectors = request.getfixturevalue("iterator_dataset")
        assert not management_records(operator, collection_name=collection)
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        reason = f"iterator-batch-{uuid4().hex}"

        database = running_requests_database(running_requests_endpoint)
        batch_size = 12_288 if kind == "Search" else 16_384
        with ExitStack() as resources:

            def iterator(client):
                if kind == "Search":
                    return client.search_iterator(
                        collection,
                        data=vectors[:1].tolist(),
                        anns_field="vector",
                        batch_size=batch_size,
                        limit=3 * batch_size,
                        filter=expr,
                        search_params={"metric_type": "L2"},
                        timeout=90,
                    )
                return client.query_iterator(
                    collection,
                    batch_size=batch_size,
                    limit=3 * batch_size,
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

                by_id = flat_l2_distances(inserted_vectors, vectors[0])
                oracle = (by_id, np.sort(by_id))
                first_page_max = assert_search_iterator_page(
                    first, first_ids, baseline_first, batch_size, oracle, offset=0
                )
            else:
                assert_query_iterator_page(first, first_ids, 0, batch_size, inserted_vectors)

            with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
                observation_ready = Event()
                call = None

                if transport == "rest":
                    uri = f"{running_requests_endpoint}"

                    def observe_rest():
                        deadline = monotonic() + 30
                        observation_ready.set()
                        while monotonic() < deadline:
                            listed = rest_management_call(uri, token, "list", collection=collection)
                            assert listed["code"] == 0, listed
                            matches = [
                                record
                                for record in listed["rows"]
                                if record["kind"] == kind
                                and record["expr"] == expr
                                and record["collection"] == collection
                            ]
                            if matches:
                                assert len(matches) == 1, matches
                                return listed, matches[0]
                            if call is not None and call.done():
                                call.result()
                                pytest.fail(f"{kind} completed before REST List captured the request")
                            sleep(0.005)
                        pytest.fail("REST List did not capture iterator request within 30 seconds")

                    observer = pool.submit(observe_rest)
                    assert observation_ready.wait(timeout=5)
                    call = pool.submit(target.next)
                    listed, listed_row = observer.result(timeout=35)
                    owning_proxy_id = listed_row["proxy"]
                    assert listed_row["db"] == database, listed_row
                    assert sum(attempts.values()) == 1, attempts
                    assert listed_row["cancellable"] is True and owning_proxy_id in listed["nodes"], (
                        listed_row,
                        listed,
                    )
                    assert not call.done(), "Iterator completed before REST Cancel"
                    result = rest_management_call(uri, token, "cancel", ids=[listed_row["id"]], reason=reason)
                    assert result["code"] == 0, result
                    assert [record["id"] for record in result["rows"]] == [listed_row["id"]], result
                    assert result["not_found"] == result["undetermined"] == [], result
                    assert listed_row["proxy"] in result["nodes"], result
                    (canceled_row,) = result["rows"]
                    assert_management_progress(listed_row, canceled_row)
                else:
                    call = pool.submit(target.next)
                    row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
                    owning_proxy_id = row.proxy_id
                    assert row.db_name == database, row
                    if kind == "Query":
                        # next() sends one page, not the full iterator limit or its MVCC initialization probe.
                        assert (row.nq, row.topk) == (0, batch_size), row
                    assert sum(attempts.values()) == 1 and row.cancellable and row.collection_name == collection, row
                    canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                    assert_running_request_owner_answer(canceled, row.proxy_id)
                    (snapshot,) = canceled.canceled
                    assert_request_progress(row, snapshot)
                    assert canceled.not_found == canceled.undetermined == [], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                assert sum(attempts.values()) == 1
            remaining = management_records(operator, owning_proxy_id=owning_proxy_id, collection_name=collection)
            assert not remaining, remaining
            with dql_rpc_attempts(operator) as reference_attempts:
                following = reference.next()
            assert sum(reference_attempts.values()) == 1, (
                f"Control {kind}Iterator page must use one RPC: {reference_attempts}"
            )
            following_ids = iterator_page_ids(following, kind, batch_size, row_count)
            assert set(first_ids).isdisjoint(following_ids)
            if kind == "Search":
                assert_search_iterator_page(
                    following,
                    following_ids,
                    baseline_next,
                    batch_size,
                    oracle,
                    offset=batch_size,
                    lower_bound=first_page_max,
                )
            else:
                assert_query_iterator_page(following, following_ids, batch_size, batch_size, inserted_vectors)

        assert not management_records(operator, collection_name=collection)


@pytest.fixture(scope="class")
def readonly_schema_dataset(request, dataset_owner):
    @cache
    def prepare(variant):
        assert variant in {"mmap", "nullable"}
        collection, vectors = prepare_running_request_schema_collection(request, dataset_owner, variant)
        load_running_request_schema_collection(dataset_owner, collection, variant)
        return collection, vectors

    return prepare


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
        readonly_schema_dataset,
        host,
        port,
        token,
    ):
        app, operator = management_clients
        sdk_search = transport == "python"
        if variant == "add-field":
            collection, vectors = prepare_running_request_schema_collection(request, app, variant)
            app.add_collection_field(collection, "extra", DataType.INT64, nullable=True, default_value=7, timeout=60)
            explicit_id = len(vectors)
            explicit_expr = "extra == 9"
            explicit_probe = np.full((1, vectors.shape[1]), 8, dtype=np.float32)
            inserted = app.insert(
                collection, [{"id": explicit_id, "vector": explicit_probe[0].tolist(), "extra": 9}], timeout=60
            )
            assert inserted["insert_count"] == 1
            app.flush(collection, timeout=60)
            load_running_request_schema_collection(app, collection, variant)
        else:
            collection, vectors = readonly_schema_dataset(variant)
            assert not management_records(operator, collection_name=collection)
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        if variant == "nullable":
            expr += " and extra is null"
        database = running_requests_database(running_requests_endpoint)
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
            return checked_rest_management_data(body, action)

        probe = vectors[1] if variant == "nullable" else vectors[0]
        expected_id, expected_distance = 0, 0.0
        distance_tolerance = 1e-5
        if variant == "nullable":
            eligible = np.arange(0, len(vectors), 2)
            effective_probe = probe.astype(np.float64)
            if not sdk_search:
                effective_probe = effective_probe.round(6).astype(np.float32)
            distances = np.sum((vectors[eligible].astype(np.float64) - effective_probe) ** 2, axis=1)
            distance_tolerance = 1e-3  # Server-side float32 accumulation.
            nearest = int(np.argmin(distances))
            expected_id, expected_distance = int(eligible[nearest]), distances[nearest]

        def search(client, data, filter_expr=expr):
            if sdk_search:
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

        def check_hit(result, expected_pk, distance, *, tolerance=distance_tolerance):
            if sdk_search:
                assert len(result) == len(result[0]) == 1, result
                hit = result[0][0]
                entity = hit.get("entity", {})
            else:
                assert type(result["code"]) is int and result["code"] == 0 and len(result["data"]) == 1, result
                assert result["topks"] == [1] and type(result["topks"][0]) is int, result
                hit = entity = result["data"][0]
                assert type(hit["distance"]) in (int, float), hit
            pk = hit["id"]
            assert (type(pk) is int and pk == expected_pk) or (
                not sdk_search and type(pk) is str and pk == str(expected_pk)
            ), hit
            assert hit["distance"] == pytest.approx(distance, abs=tolerance), hit
            return entity

        def check_control():
            entity = check_hit(search(operator, probe[None, :]), expected_id, expected_distance)
            if variant == "nullable":
                assert entity["extra"] is None
            if variant == "add-field":
                difference = probe.astype(np.float64) - explicit_probe[0]
                distance = np.dot(difference, difference)
                assert distance > 0
                explicit = check_hit(
                    search(operator, probe[None, :], explicit_expr), explicit_id, distance, tolerance=1e-2
                )
                for row, expected in ((entity, 7), (explicit, 9)):
                    value = row["extra"]
                    assert (type(value) is int and value == expected) or (
                        not sdk_search and type(value) is str and value == str(expected)
                    ), row

        check_control()
        with (
            dql_rpc_attempts(app) if sdk_search else nullcontext() as attempts,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            target_vectors = vectors[:8192] if sdk_search else vectors[:6144]
            call = pool.submit(search, app, target_vectors)
            if sdk_search:
                row = wait_for_requests(operator, collection, {expr: call})[expr]
                assert row.db_name == database and (row.nq, row.topk) == (len(target_vectors), 1), row
                request_id, owner = row.request_id, row.proxy_id
                assert not call.done(), "Search completed before SDK Cancel"
                result = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert_running_request_owner_answer(result, owner)
                (snapshot,) = result.canceled
                assert_request_progress(row, snapshot)
                assert result.not_found == result.undetermined == [], result
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                assert attempts == {expr: 1}, f"Canceled schema Search must use one RPC: {attempts}"
            else:
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    listed = manage("list", {"collectionName": collection, "dbName": database})
                    rows = listed["requests"]
                    if rows:
                        assert len(rows) == 1 and rows[0]["type"] == "Search" and rows[0]["expr"] == expr, rows
                        assert rows[0]["cancellable"] is True
                        assert (rows[0]["nq"], rows[0]["topk"]) == (len(target_vectors), 1), rows
                        assert (rows[0]["collectionName"], rows[0]["dbName"]) == (collection, database), rows
                        request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
                        assert sum(node["nodeId"] == owner for node in listed["nodeResults"]) == 1, listed
                        break
                    if call.done():
                        pytest.fail(f"Search completed before REST List captured it: {call.result()}")
                    sleep(0.02)
                else:
                    pytest.fail("REST List did not capture Search")
                assert not call.done(), "Search completed before REST Cancel"
                result = manage("cancel", {"requestIds": [request_id], "reason": reason})
                assert sum(node["nodeId"] == owner for node in result["nodeResults"]) == 1, result
                assert [item["requestId"] for item in result["canceled"]] == [request_id], result
                assert result["notFound"] == result["undetermined"] == [], result
                (first,) = result["canceled"]
                assert_rest_request_progress(rows[0], first)
                outcome = call.result(timeout=95)
                assert_rest_canceled(outcome, reason)
        remaining = management_records(operator, owning_proxy_id=owner, collection_name=collection)
        assert not remaining, remaining
        with dql_rpc_attempts(operator) if sdk_search else nullcontext() as control_attempts:
            check_control()
            if sdk_search:
                expected_calls = {expr: 1}
                if variant == "add-field":
                    expected_calls[explicit_expr] = 1
                assert control_attempts == expected_calls, (
                    f"Each schema control Search must use one RPC: {control_attempts}"
                )


class TestRunningRequestsSnapshots:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.xdist_group("running_request_expression_prefix")
    @pytest.mark.parametrize("boundary", [255, 256, 257, "utf8-at-254", "utf8-at-255"])
    def test_running_request_expression_prefix(self, running_requests_endpoint, boundary, host, port, token, request):
        app, operator, collection, vectors, _, _ = request.getfixturevalue("expression_collection")
        if isinstance(boundary, int):
            expr = "id >= 0".ljust(boundary)
            assert len(expr.encode("utf-8")) == boundary
        else:
            offset = int(boundary.rsplit("-", 1)[1])
            # Keep the complete first character and truncate only the second one at the byte limit.
            padding_width = offset - len('"你'.encode())
            expr = "id >= 0 and ".ljust(padding_width) + '"你好" == "你好"'
            assert expr.encode("utf-8").index("好".encode()) == offset
        expected = expr.encode("utf-8")[:256].decode("utf-8", errors="ignore")
        # The 256- and 257-byte cases share a prefix and collection. Identify the actual call by trace.
        trace_id = uuid4().hex
        reason = f"expression-prefix-{uuid4().hex}"

        with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace_id)
            row = wait_for_requests(operator, collection, {expected: call})[expected]
            assert row.expr == expected and row.trace_id == trace_id, row
            expected_db = running_requests_database(running_requests_endpoint)
            assert row.db_name == expected_db, row
            listed = rest_management_call(
                running_requests_endpoint, token, "list", collection=collection, db=expected_db
            )
            assert listed["code"] == 0, listed
            (record,) = [item for item in listed["rows"] if item["id"] == row.request_id]
            assert_management_progress(management_snapshot(row), record)
            assert record["collection"] == collection and record["db"] == expected_db, record
            assert record["kind"] == "Search" and record["state"] in {"Queued", "Running"}, record
            assert record["expr"] == expected and len(record["expr"].encode("utf-8")) <= 256, record

            assert not call.done(), "Search completed before expression-prefix cancellation"
            result = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
            assert [item.request_id for item in result.canceled] == [row.request_id], result
            assert_running_request_owner_answer(result, row.proxy_id)
            (snapshot,) = result.canceled
            assert_request_progress(row, snapshot)
            assert_management_progress(record, management_snapshot(snapshot))
            assert snapshot.expr == expected and len(snapshot.expr.encode("utf-8")) <= 256, snapshot
            assert result.not_found == result.undetermined == [], result
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message, error.value
            assert sum(attempts.values()) == 1, attempts
            assert all(
                item.request_id != row.request_id and item.trace_id != trace_id
                for item in management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_async_list_and_cancel_search_without_retry(self, running_requests_endpoint, token, request, monkeypatch):
        _, observer, collection, vectors, probe, distances = request.getfixturevalue("expression_collection")
        assert not management_records(observer, collection_name=collection)
        reason = f"async-cancel-{uuid4().hex}"
        trace_id = uuid4().hex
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
                baseline = await caller.search(collection, probe, timeout=90, **options)
                assert_l2_baseline(baseline, ROWS)
                assert_flat_topk(baseline[0], distances)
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
                        client_request_id=trace_id,
                    )
                )
                try:
                    deadline = asyncio.get_running_loop().time() + 30
                    while asyncio.get_running_loop().time() < deadline:
                        rows = await records()
                        if search.done():
                            await search
                            pytest.fail("Search completed before async Cancel")
                        if rows:
                            assert len(rows) == 1, rows
                            break
                        await asyncio.sleep(0.02)
                    else:
                        pytest.fail("Async List did not capture the Search")

                    owning_proxy_id = rows[0].proxy_id
                    row = rows[0].to_dict()
                    assert rows[0].trace_id == trace_id and rows[0].collection_name == collection, row
                    assert rows[0].db_name == running_requests_database(uri), row
                    assert_live_request(rows[0])
                    assert rows[0].expr == "" and not search.done(), row
                    request_id = row["request_id"]
                    assert isinstance(request_id, str) and request_id
                    assert row["type"] == "Search" and row["nq"] == NQ and row["topk"] == TOPK
                    assert type(row["elapsed_ms"]) is int and row["elapsed_ms"] >= 0
                    assert isinstance(row["task_ids"], list) and all(type(task) is int for task in row["task_ids"])
                    canceled = await operator.cancel_requests([request_id], reason=reason, timeout=10)
                    assert_running_request_owner_answer(canceled, owning_proxy_id)
                    (snapshot,) = canceled.canceled
                    assert_request_progress(rows[0], snapshot)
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
                    control = await caller.search(collection, probe, timeout=90, **options)
                    assert len(attempts) - control_attempts_before == 1, "Async control Search was retransmitted"
                    assert (await caller._get_connection())._async_stub is search_stub, (
                        "SDK replaced the monitored async stub during control Search"
                    )
                    assert_l2_baseline(control, ROWS)
                    for actual, expected in zip(control, baseline):
                        assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
                        assert [hit["distance"] for hit in actual] == pytest.approx(
                            [hit["distance"] for hit in expected]
                        )
                finally:
                    if not search.done():
                        search.cancel()
                    await asyncio.gather(search, return_exceptions=True)

        asyncio.run(exercise(vectors))
        assert not management_records(observer, collection_name=collection)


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


@pytest.fixture(scope="class")
def struct_dataset(request, dataset_owner):
    return prepare_running_request_struct_collection(request, dataset_owner)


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
        app, operator = management_clients
        collection, embeddings = request.getfixturevalue("struct_dataset")
        assert not management_records(operator, collection_name=collection)
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        reason = f"struct-cancel-{uuid4().hex}"
        database = running_requests_database(running_requests_endpoint)
        trace_id = uuid4().hex
        query = EmbeddingList()
        probe = np.random.default_rng(14).random(STRUCT_DIM).tolist()
        query.add(probe)

        def invoke(nq, **options):
            if kind == "Search":
                return app.search(
                    collection,
                    [query] * nq,
                    anns_field="chunks[embedding]",
                    filter=expr,
                    limit=10,
                    search_params={"metric_type": "MAX_SIM_COSINE", "params": {"ef": 64}},
                    timeout=90,
                    **options,
                )
            return app.query(
                collection, filter=expr, output_fields=["id", "chunks"], limit=STRUCT_ROWS // 2, timeout=90, **options
            )

        baseline = invoke(1)
        if kind == "Search":
            (baseline_hits,) = baseline
            assert_struct_search_hits(baseline_hits, probe, embeddings)
        else:
            assert_struct_query_rows(baseline, list(range(0, STRUCT_ROWS, 2)), embeddings)

        with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(invoke, 1536, client_request_id=trace_id)
            row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
            assert row.db_name == database and row.trace_id == trace_id, row
            if transport == "rest":
                uri = f"{running_requests_endpoint}"
                listed = rest_management_call(uri, token, "list", collection=collection, db=database)
                assert listed["code"] == 0 and row.proxy_id in listed["nodes"], listed
                (listed_row,) = [record for record in listed["rows"] if record["id"] == row.request_id]
                assert_management_progress(management_snapshot(row), listed_row)
                assert not call.done(), "StructArray DQL completed before Cancel"
                result = rest_management_call(uri, token, "cancel", ids=[listed_row["id"]], reason=reason)
                assert result["code"] == 0 and row.proxy_id in result["nodes"], result
                assert result["not_found"] == result["undetermined"] == [], result
                (canceled_row,) = result["rows"]
                assert_management_progress(listed_row, canceled_row)
            else:
                canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                assert_running_request_owner_answer(canceled, row.proxy_id)
                (snapshot,) = canceled.canceled
                assert_request_progress(row, snapshot)
                assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            assert sum(attempts.values()) == 1, f"Canceled StructArray {kind} must use one RPC: {attempts}"
        remaining = management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
        assert not remaining, remaining

        with dql_rpc_attempts(app) as control_attempts:
            actual = invoke(1)
        assert sum(control_attempts.values()) == 1, f"Control StructArray {kind} must use one RPC: {control_attempts}"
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
        collection, embeddings = request.getfixturevalue("struct_dataset")
        _, operator = management_clients
        assert not management_records(operator, collection_name=collection)
        uri = f"{running_requests_endpoint}"
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        database = running_requests_database(uri)
        trace_id = uuid4().hex
        reason = f"rest-struct-cancel-{uuid4().hex}"
        vector = np.random.default_rng(14).random(STRUCT_DIM).tolist()

        def invoke(control=False):
            payload = {"collectionName": collection, "filter": expr}
            if kind == "Search":
                payload.update(
                    data=[[vector]] * (1 if control else 1536),
                    annsField="chunks[embedding]",
                    limit=10,
                    searchParams={"params": {"ef": 64}},
                )
            else:
                payload.update(outputFields=["id", "chunks"], limit=3 if control else STRUCT_ROWS // 2)
                if control:
                    # Keep an ineligible row in the candidate set to exercise MATCH_ANY.
                    payload["filter"] = f"id in [0, 1, 2] and {expr}"
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            if not control:
                headers["traceparent"] = f"00-{trace_id}-{uuid4().hex[:16]}-00"
            response = post_running_requests_rest(
                uri,
                f"entities/{kind.lower()}",
                headers=headers,
                json=payload,
                timeout=90,
            )
            assert response.status_code == 200, (kind, response.status_code)
            return response.json()

        def records(*, owning_proxy_id=None):
            result = rest_management_call(uri, token, "list", collection=collection, db=database)
            assert result["code"] == 0, result
            if owning_proxy_id is not None:
                assert owning_proxy_id in result["nodes"], result
            return result["rows"]

        def control_result():
            body = invoke(control=True)
            assert type(body["code"]) is int and body["code"] == 0, body
            if kind == "Search":
                assert body["topks"] == [10] and type(body["topks"][0]) is int and len(body["data"]) == 10, body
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
                    (listed_row,) = matches
                    assert (listed_row["db"], listed_row["collection"], listed_row["trace"]) == (
                        database,
                        collection,
                        trace_id,
                    ), listed_row
                    request_id = listed_row["id"]
                    owner = listed_row["proxy"]
                    break
                assert not call.done(), "REST DQL finished before List captured it"
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture StructArray DQL")
            assert not call.done(), "REST StructArray DQL completed before Cancel"
            canceled = rest_management_call(uri, token, "cancel", ids=[request_id], reason=reason)
            assert canceled["code"] == 0 and [row["id"] for row in canceled["rows"]] == [request_id], canceled
            assert owner in canceled["nodes"], canceled
            (snapshot,) = canceled["rows"]
            assert_management_progress(listed_row, snapshot)
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            outcome = call.result(timeout=95)
            assert_rest_canceled(outcome, reason)
        remaining = records(owning_proxy_id=owner)
        assert not remaining, remaining
        actual = control_result()
        if kind == "Search":
            assert [int(hit["id"]) for hit in actual] == [int(hit["id"]) for hit in baseline]
            assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in baseline])
