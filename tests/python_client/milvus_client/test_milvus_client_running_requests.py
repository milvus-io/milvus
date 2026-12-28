"""Standard CI coverage for viewing and canceling running requests."""

import asyncio
import json
import logging
import re
import sys
import traceback
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack, contextmanager, nullcontext
from contextvars import copy_context
from fcntl import LOCK_EX, LOCK_NB, flock
from functools import cache
from math import isclose, log1p
from threading import Barrier, Event, get_ident
from time import monotonic, sleep
from unittest.mock import Mock
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import grpc
import numpy as np
import pytest
import requests
from common.common_type import CaseLabel
from common.running_requests import (
    DIM,
    DQL_TIMEOUT,
    INDEXED_BM25_ROWS,
    INDEXED_IVF_NLIST,
    INDEXED_ROWS,
    ROWS,
    STRUCT_DIM,
    STRUCT_ROWS,
    TOPK,
    CleanupFailures,
    ListPoll,
    add_rpc_failure_note,
    answered_node_id,
    assert_dql_window,
    assert_indexed_segments,
    assert_live_request,
    assert_poll_progress,
    assert_queue_time,
    assert_ranked_control,
    assert_request_continuity,
    assert_request_owner,
    assert_request_progress,
    assert_rest_code,
    assert_running_request_owner_answer,
    assert_sdk_snapshots,
    assert_search_response_shape,
    assert_struct_query_rows,
    cached_dataset,
    check_registration_progress,
    check_task_owners,
    checked_live_requests,
    cleanup_on_exit,
    close_client_on_exit,
    connection_arguments,
    ddl_once,
    dql_rpc_attempts,
    dql_rpc_failure,
    drop_owned_resource,
    insert_checked_batch,
    load_running_request_schema_collection,
    management_records,
    post_running_requests_rest,
    prepare_running_request_external_collection,
    prepare_running_request_schema_collection,
    prepare_running_request_struct_collection,
    registration_race,
    require_in_flight,
    rest_auth_headers,
    rest_int64_decoder,
    restore_dataset_finalizers,
    rpc_error_summary,
    running_requests_database,
    sdk_int64,
    search_collection,
    search_distance,
    search_for_management,
    track_dataset_fixture,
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


@pytest.fixture(name="token")
def running_requests_token(request):
    return connection_arguments(request.config)[1]


LIFECYCLE_ROWS = 10_000
CANCEL_SEARCH_NQ = 4096
AUTHENTICATED_USER = object()


class AsyncSearchCalls:
    def __init__(self, stub, monkeypatch):
        self.count = 0
        self.last = None
        self.first_failure = None
        send = stub.Search

        async def capture(request, *args, **kwargs):
            self.count += 1
            # A completed gRPC call can retain the entire serialized request.
            self.last = None
            assert_dql_window(request)
            try:
                self.last = send(request, *args, **kwargs)
                response = await self.last
            except grpc.aio.AioRpcError as error:
                if self.first_failure is None:
                    self.first_failure = dql_rpc_failure(self.count, error)
                raise
            # The SDK can still be backing off when a concurrent List fails.
            status = response.status
            if self.first_failure is None and (status.code or status.error_code):
                self.first_failure = dql_rpc_failure(self.count, status)
            return response

        monkeypatch.setattr(stub, "Search", capture)

    def note_first_failure(self, original, *, cancelled=False):
        if self.first_failure is not None and hasattr(original, "add_note"):
            # A reconnect can replace the stub without advancing this counter.
            attempt, detail, may_retry = self.first_failure
            if cancelled or self.count > attempt or may_retry:
                add_rpc_failure_note(original, f"First Search RPC failure: {detail}")
        self.first_failure = None

    async def finish(self, search, original):
        try:
            if original is not None and self.last is not None and not search.done():
                # Let an already dispatched Search consume a queued error before cancellation.
                await asyncio.sleep(0)
            if not search.done():
                search.cancel()
            (outcome,) = await asyncio.gather(search, return_exceptions=True)
            if original is not None and hasattr(original, "add_note"):
                # The SDK task can be cancelled after gRPC has already received the reply.
                recorded = self.first_failure is not None and self.first_failure[0] == self.count
                self.note_first_failure(original, cancelled=search.cancelled())
                if search.cancelled() and not recorded and self.last is not None:
                    try:
                        if self.last.done():
                            check_status((await self.last).status)
                    except asyncio.CancelledError:
                        pass
                    except Exception as error:
                        add_rpc_failure_note(original, f"Concurrent Search: {rpc_error_summary(error)}")
                if isinstance(outcome, Exception) and outcome is not original:
                    add_rpc_failure_note(
                        original,
                        f"Concurrent Search: {rpc_error_summary(outcome)}",
                        detail=f"Concurrent Search: {type(outcome).__name__}: {str(outcome)[:256]}",
                    )
        finally:
            self.last = None


class RpcPool(ThreadPoolExecutor):
    """Keep concurrent RPC failures visible if a management assertion exits first."""

    def __enter__(self):
        self.failures = []
        return super().__enter__()

    def submit(self, fn, /, *args, **kwargs):
        call = super().submit(fn, *args, **kwargs)
        call.add_done_callback(self._observe)
        return call

    def submit_dql(self, fn, /, *args, **kwargs):
        deadline = monotonic() + DQL_TIMEOUT

        def invoke():
            result = fn(*args, **kwargs)
            # A result may already be available when the final List returns.
            # Check delivery here so that result(0) cannot accept a late success.
            if monotonic() > deadline:
                if isinstance(result, dict):
                    assert_rest_code(result)
                raise TimeoutError("DQL response arrived after its deadline")
            return result

        return self.submit(invoke), deadline

    def _observe(self, call):
        if call.cancelled():
            return
        error = call.exception()
        if error is not None:
            # Do not keep a traceback and its vectors alive across observation attempts.
            status = rpc_error_summary(error)
            detail = (
                status
                if isinstance(error, requests.RequestException) and status != type(error).__name__
                else f"{type(error).__name__}: {str(error)[:256]}"
            )
            self.failures.append((id(error), status, detail))
        else:
            result = call.result()
            if (
                isinstance(result, dict)
                and "code" in result
                and (type(result["code"]) is not int or result["code"] != 0)
            ):
                status = f"REST code {result['code']}" if type(result["code"]) is int else "Invalid REST code"
                self.failures.append(
                    (id(result), status, f"REST code {result['code']!r}: {str(result.get('message', ''))[:256]}")
                )

    def __exit__(self, exc_type, exc, traceback):
        super().__exit__(exc_type, exc, traceback)
        if exc is not None:
            # A direct check of call.result() already reported that response.
            original = getattr(exc, "_running_request_response_id", id(exc))
            for error_id, status, detail in self.failures:
                if error_id != original and hasattr(exc, "add_note"):
                    add_rpc_failure_note(exc, f"Concurrent RPC: {status}", detail=f"Concurrent RPC: {detail}")
        self.failures.clear()


@pytest.fixture(autouse=True)
def running_request_workload_slot(request, tmp_path_factory):
    """Release the workload slot between items scheduled by local xdist."""
    before = CleanupFailures.begin_item(request)
    if getattr(request.node, "execution_count", 1) > 1:
        restore_dataset_finalizers(request.node)
        unresolved = CleanupFailures.pending - before
        if unresolved:
            pytest.fail(f"Cannot rerun with unresolved resources: {CleanupFailures.describe(unresolved)}")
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
    rpc_start = monotonic()
    listed = app.list_running_requests(collection_name=f"missing_{uuid4().hex}", timeout=10)
    assert not validate_management_records(listed, rpc_start), listed
    if len(listed.node_results) > 1:
        pytest.skip("Requires a single Proxy")
    yield app, listed.node_results[0].node_id


@pytest.fixture(scope="class")
def expression_collection(request):
    track_dataset_fixture(request)
    uri, token = connection_arguments(request.config)
    collection = CleanupFailures.new_dataset_collection(request, "expression")
    with ExitStack() as resources:
        app = MilvusClient(uri=uri, token=token, dedicated=True)
        resources.enter_context(cleanup_on_exit(app.close))
        operator = MilvusClient(uri=uri, token=token, dedicated=True)
        resources.enter_context(cleanup_on_exit(operator.close))
        # Keep one distance per inserted row for the async control, not a second copy of the vectors.
        probe = np.random.default_rng(42).random((1, DIM), dtype=np.float32)
        distances = np.empty(ROWS, dtype=np.float64)

        def capture_distances(batch):
            ids = [row["id"] for row in batch]
            values = np.asarray([row["vector"] for row in batch], dtype=np.float32)
            distances[ids] = flat_l2_distances(values, probe[0])

        vectors = resources.enter_context(search_collection(app, collection, on_insert=capture_distances))
        yield app, operator, collection, vectors, probe, distances


@cache
def rest_requires_auth(endpoint):
    # Probe once per worker, before issuing any timed DQL. No URI credentials or netrc.
    response = post_running_requests_rest(
        endpoint, "requests/running/list", json={"collectionName": f"missing_{uuid4().hex}"}, timeout=10
    )
    if response.status_code == 401:
        return True
    response.raise_for_status()
    body = response.json()
    assert_rest_code(body)
    assert body["data"]["requests"] == []
    return False


def _rest_origin(uri):
    endpoint = urlsplit(uri)
    return endpoint._replace(netloc=endpoint.netloc.rsplit("@", 1)[-1], path="", query="", fragment="").geturl()


def request_user(uri, token, *, rest=False):
    """Identify the DQL caller independently of the transport used to List or Cancel."""
    # Without HTTP authentication the Proxy registers an empty user even for a Bearer token.
    if rest and not rest_requires_auth(_rest_origin(uri)):
        return ""
    endpoint = urlsplit(uri)
    if token:
        username, separator, _ = token.partition(":")
        if separator and username:
            return username
    elif endpoint.username and endpoint.password:
        return endpoint.username
    elif not rest and not endpoint.username:
        # A direct SDK call without credentials has no authorization metadata.
        return ""
    # An opaque key hides the name. Only the REST probe confirms authentication is required.
    return AUTHENTICATED_USER if rest else None


def record_request_attempt(request_users, request_id, user):
    # An opaque key hides the caller's name, but the same client must keep its identity.
    assert request_id not in request_users, (request_id, request_users)
    assert all(previous == user for previous in request_users.values()), (request_users, user)
    request_users[request_id] = user


def assert_sdk_peer(uri, address):
    # Only network gRPC DQL guarantees a peer, regardless of how List and Cancel are sent.
    if urlsplit(uri).scheme in ("http", "https", "tcp"):
        assert address.strip(), "Missing client address for an SDK request"


@pytest.fixture(scope="module")
def shared_flat_dataset(request):
    """Lifecycle, database scope and FLAT DQL cases share one read-only source collection."""
    track_dataset_fixture(request)
    endpoint, token = connection_arguments(request.config)
    collection = CleanupFailures.new_dataset_collection(request, "lifecycle")
    with ExitStack() as resources:
        owner = MilvusClient(uri=endpoint, token=token, dedicated=True)
        resources.enter_context(cleanup_on_exit(owner.close))
        inserted = np.empty((LIFECYCLE_ROWS, DIM), dtype=np.float32)

        def capture_vectors(batch):
            for row in batch:
                inserted[row["id"]] = row["vector"]

        vectors = resources.enter_context(
            search_collection(owner, collection, rows=LIFECYCLE_ROWS, on_insert=capture_vectors)
        )
        probe_distances = [flat_l2_distances(inserted, probe) for probe in vectors[:2]]
        # The DQL controls only read odd IDs. A slice alone would retain the entire array.
        odd_vectors = inserted[1::2].copy()
        inserted = None
        yield collection, vectors, probe_distances, odd_vectors


@pytest.fixture
def clean_lifecycle_dataset(request, management_clients):
    # Resolve shared datasets after the function-scoped workload slot is held.
    collection, vectors, probe_distances, _ = request.getfixturevalue("shared_flat_dataset")
    _, operator = management_clients
    assert not management_records(operator, collection_name=collection)
    yield collection, vectors, probe_distances
    assert not management_records(operator, collection_name=collection)


def assert_sdk_error(error, code, reason=None):
    # PyMilvus also uses IntEnum for client-side errors.
    assert isinstance(error, MilvusException), error
    assert isinstance(error.code, int) and not isinstance(error.code, bool) and error.code == code, error
    assert isinstance(error.message, str), error
    if reason is not None:
        assert reason in error.message, error


def assert_l2_baseline(result, row_count):
    (hits,) = result
    assert_search_group(hits, row_count)


def assert_search_group(hits, row_count, *, decode_id=sdk_int64, descending=False):
    assert len(hits) == TOPK
    assert all(isinstance(hit, dict) for hit in hits), "Malformed Search hit"
    if decode_id is not sdk_int64:
        assert all(hit.keys() == {"id", "distance"} for hit in hits), "Unexpected REST Search fields"
    ids = [decode_id(hit["id"]) for hit in hits]
    assert len(set(ids)) == TOPK and all(0 <= pk < row_count for pk in ids), ids
    scores = [search_distance(hit) for hit in hits]
    assert min(scores) >= 0 and scores == sorted(scores, reverse=descending), scores
    return ids, scores


def l2_rank_slack(cutoff):
    # Allow near ties across float32 accumulation orders, independently of wire score tolerance.
    return 64 * np.spacing(np.float32(cutoff))


def l2_ranks_ordered(distances):
    # Adjacent near ties can still hide a larger inversion across a block of IDs.
    return np.all(np.maximum.accumulate(distances, axis=-1) <= distances + l2_rank_slack(distances))


def assert_completed_search(vectors, groups, *, path, row_count, decode_id=sdk_int64):
    assert path in ("flat", "ivf")
    try:
        ids = np.empty((len(vectors), TOPK), dtype=np.int64)
        scores = np.empty_like(ids, dtype=np.float64)
        for slot, (_, hits) in enumerate(zip(vectors, groups, strict=True)):
            ids[slot], scores[slot] = assert_search_group(hits, row_count, decode_id=decode_id)

        # FLAT and IVF_FLAT with nprobe == nlist both cover every row. Center the
        # vectors before expanding squared L2 to reduce float32 cancellation.
        rng = np.random.default_rng(13 if path == "ivf" else 1113)
        probes = np.asarray(vectors, dtype=np.float32) - 0.5
        norms = np.einsum("ij,ij->i", probes, probes)
        expected = np.empty_like(scores)
        nearest_unseen = np.full(len(probes), np.inf)
        for start in range(0, row_count, 5000):
            stored = rng.random((min(5000, row_count - start), DIM), dtype=np.float32)
            if path == "ivf":
                stored = stored.astype(np.float64).round(6).astype(np.float32)
            stored -= 0.5
            stored_norms = np.einsum("ij,ij->i", stored, stored)
            for first in range(0, len(probes), 256):
                batch = slice(first, first + 256)
                distances = np.dot(probes[batch], stored.T)
                distances *= -2
                distances += norms[batch, None]
                distances += stored_norms
                local = ids[batch] - start
                slot, rank = np.nonzero((local >= 0) & (local < len(stored)))
                selected = slot, local[slot, rank]
                expected[first + slot, rank] = distances[selected]
                distances[selected] = np.inf
                nearest_unseen[batch] = np.minimum(nearest_unseen[batch], distances.min(axis=1))
                del distances  # Release this matrix before allocating the next block.
        np.testing.assert_allclose(scores, expected, rtol=1e-5, atol=1e-5)
        assert l2_ranks_ordered(expected), "L2 rank inversion"
        cutoff = expected.max(axis=1)
        missing = np.flatnonzero(nearest_unseen < cutoff - l2_rank_slack(cutoff))
        assert not missing.size, f"Search omitted a closer row for probes {missing[:10]}"
    finally:
        # A retained pytest traceback must not pin the distance buffers, including views.
        ids = scores = probes = norms = expected = nearest_unseen = stored = distances = None


def assert_sparse_scores(actual, by_id, expected, *, start=0):
    # Each IP is 1 + one product in [0, 1]. Allow for FP32 fusion and JSON rounding.
    # Compare the IDs directly to the winning scores so two tolerances cannot hide an omission.
    slack = 2 * np.finfo(np.float32).eps
    context = f"Sparse IP batch starting at {start}"
    assert np.all(np.diff(by_id, axis=-1) <= slack), context
    np.testing.assert_allclose(by_id, expected, rtol=0, atol=slack, err_msg=context)
    np.testing.assert_allclose(actual, by_id, rtol=0, atol=slack, err_msg=context)
    np.testing.assert_allclose(actual, expected, rtol=0, atol=slack, err_msg=context)


def assert_exact_topk(hits, distances, *, odd_ids=False, descending=False):
    """Check the returned scores and the nearest eligible rows independently of the SDK baseline."""
    keys, scores = assert_search_group(hits, len(distances) * (2 if odd_ids else 1), descending=descending)
    ids = np.asarray(keys)
    if odd_ids:
        assert np.all(ids % 2 == 1), ids
        ids = ids // 2  # Only odd-ID rows are stored in this candidate array.
    ranked = np.sort(distances)
    expected = ranked[-TOPK:][::-1] if descending else ranked[:TOPK]
    if descending:
        assert_sparse_scores(scores, distances[ids], expected)
    else:
        np.testing.assert_allclose(scores, distances[ids], rtol=1e-5, atol=1e-5)
        np.testing.assert_allclose(scores, expected, rtol=1e-5, atol=1e-5)
        assert np.all(np.abs(distances[ids] - expected) <= l2_rank_slack(expected)), ids
        assert l2_ranks_ordered(distances[ids]), ids


def management_snapshot(row):
    """Project an SDK request onto the fields shared with REST management snapshots."""
    assert_live_request(row)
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


def initial_dql_rows(read, *, rest=False):
    """Retain the first identity if a single DQL completes during registration confirmation."""
    rows = read(initial_list=True)
    if not rows:
        return rows, False
    (first,) = rows
    elapsed = first["elapsedMs"] if rest else first.elapsed_ms
    if elapsed >= 0:
        return rows, False
    owner = first["proxy"] if rest else first.proxy_id
    confirmed = read(expected_owners={owner})
    if not confirmed:
        # Only the caller can validate the original result before another attempt.
        return rows, True
    (current,) = confirmed
    if rest:
        assert_management_progress(first, current)
    else:
        assert_request_continuity(first, current)
    return confirmed, False


def assert_complete_cancel_nodes(result, owners):
    # An unreachable Proxy makes unmatched IDs undetermined, even if the known owners answered.
    nodes = result.node_results
    assert isinstance(nodes, list) and nodes, result
    node_ids = {answered_node_id(node) for node in nodes}
    assert owners <= node_ids and len(nodes) == len(node_ids), nodes


class TestRunningRequestsLifecycle:
    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L0)
    def test_list_and_cancel_search_on_single_proxy(
        self, single_proxy_client, management_clients, running_requests_endpoint, clean_lifecycle_dataset, token
    ):
        app, node_id = single_proxy_client
        _, operator = management_clients
        collection, vectors, probe_distances = clean_lifecycle_dataset
        database = running_requests_database(running_requests_endpoint)
        filters = {"collection_name": collection, "db_name": database}
        trace_id = uuid4().hex

        def records(*, observing=None):
            return management_records(
                operator, expected_owners={node_id}, single_node=True, observing=observing, **filters
            )

        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        reason = f"single-proxy-{uuid4().hex}"

        def search(data, *, client_request_id=None):
            return app.search(
                collection,
                data,
                anns_field="vector",
                filter=expr,
                client_request_id=client_request_id,
                limit=TOPK,
                search_params={"metric_type": "L2"},
                timeout=90,
            )

        with dql_rpc_attempts(app):
            baseline = search(vectors[:1])
        assert_l2_baseline(baseline, LIFECYCLE_ROWS)
        assert_exact_topk(baseline[0], probe_distances[0])
        with dql_rpc_attempts(app) as attempts, RpcPool(max_workers=1) as pool:
            call = pool.submit(search, vectors[:CANCEL_SEARCH_NQ], client_request_id=trace_id)
            deadline = monotonic() + 30
            poll = ListPoll(0.02)
            while monotonic() < deadline:
                matches = records(observing=())
                if matches:
                    assert len(matches) == 1, matches
                    row = matches[0]
                    break
                if call.done():
                    call.result()
                    pytest.fail("Search completed before List captured it")
                poll.pause()
            else:
                pytest.fail("List did not capture the Search within 30 seconds")

            assert row.type == "Search" and row.collection_name == collection, row
            assert row.db_name == database and row.proxy_id == node_id, row
            assert row.trace_id == trace_id, row
            assert_live_request(row, expected_user=request_user(running_requests_endpoint, token))
            assert_sdk_peer(running_requests_endpoint, row.client_addr)
            assert (row.expr, row.nq, row.topk) == (expr, CANCEL_SEARCH_NQ, TOPK), row
            data = row.to_dict()
            assert data["request_id"] == row.request_id
            assert type(data["elapsed_ms"]) is int
            assert isinstance(data["task_ids"], list)
            assert all(type(task) is int for task in data["task_ids"])
            request_id = row.request_id
            require_in_flight("Search completed before Cancel", call)
            rpc_start = monotonic()
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert_sdk_snapshots(canceled.canceled, rpc_start)
            assert len(canceled.node_results) == 1, canceled
            node = canceled.node_results[0]
            assert answered_node_id(node) == node_id, node
            assert canceled.not_found == canceled.undetermined == [], canceled
            (snapshot,) = canceled.canceled
            assert_request_progress(row, snapshot)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert_sdk_error(error.value, 3002, reason)
            assert sum(attempts.values()) == 1, attempts

        remaining = records()
        assert not remaining, remaining
        with dql_rpc_attempts(app) as control_attempts:
            control = search(vectors[:1])
            assert sum(control_attempts.values()) == 1, "Control Search must use one RPC"
        assert len(control) == len(baseline) == 1
        for actual, expected in zip(control, baseline):
            assert [sdk_int64(hit["id"]) for hit in actual] == [hit["id"] for hit in expected]
            assert [search_distance(hit) for hit in actual] == pytest.approx([hit["distance"] for hit in expected])

    @pytest.mark.tags(CaseLabel.L1)
    def test_list_empty_result_and_cancel_unknown_id(self, single_proxy_client):
        app, node_id = single_proxy_client
        missing = f"unknown_{uuid4().hex}"
        rpc_start = monotonic()
        result = app.list_running_requests(collection_name=missing, timeout=10)
        assert not validate_management_records(result, rpc_start, expected_owners={node_id}), result
        assert len(result.node_results) == 1, result
        rpc_start = monotonic()
        canceled = app.cancel_requests([missing], timeout=10)
        assert_sdk_snapshots(canceled.canceled, rpc_start)
        assert len(canceled.node_results) == 1, canceled
        node = canceled.node_results[0]
        assert answered_node_id(node) == node_id, node
        assert canceled.not_found == [missing], canceled
        assert canceled.canceled == canceled.undetermined == [], canceled

    @pytest.mark.tags(CaseLabel.L1)
    def test_cancel_empty_ids_without_rpc(self, single_proxy_client, monkeypatch):
        app, _ = single_proxy_client
        rpc = Mock(side_effect=AssertionError("Invalid IDs reached CancelRequests RPC"))
        monkeypatch.setattr(app._get_connection()._stub, "CancelRequests", rpc)
        for ids in ([], None):
            with pytest.raises(ParamError) as error:
                app.cancel_requests(ids, timeout=10)
            assert_sdk_error(error.value, 1)
        rpc.assert_not_called()

    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L1)
    def test_list_filters_on_configured_endpoint(
        self, management_clients, running_requests_endpoint, clean_lifecycle_dataset, token
    ):
        app, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        observations = {}
        request_users = {}
        task_owners = {}
        missed_reasons = []
        for attempt in range(2):
            if attempt:
                # Adjust only after a proven normal completion, within the NQ limit.
                vectors = np.resize(vectors, (16_384, DIM))
            if self._cancel_filtered_search(
                app,
                operator,
                collection,
                vectors,
                running_requests_endpoint,
                token,
                observations=observations,
                request_users=request_users,
                task_owners=task_owners,
                missed_reasons=missed_reasons,
            ):
                return
        pytest.fail("Search completed normally before the filter checks finished on both attempts")

    def _cancel_filtered_search(
        self,
        app,
        operator,
        collection,
        vectors,
        running_requests_endpoint,
        token,
        *,
        observations,
        request_users,
        task_owners,
        missed_reasons,
    ):
        expr = "id >= 0"
        trace_id = uuid4().hex
        database = running_requests_database(running_requests_endpoint)
        rejected_reason = f"wrong-user-{trace_id}"

        caller = request_user(running_requests_endpoint, token)
        with dql_rpc_attempts(app) as attempts, RpcPool(max_workers=1) as pool:
            call, response_deadline = pool.submit_dql(
                search_for_management, app, collection, vectors, expr, client_request_id=trace_id
            )

            def require_normal_completion(*, owner=None):
                # The Proxy unregisters Search before the SDK finishes decoding it.
                # Never wait for a still-live request to turn a bad miss into a pass.
                rows = management_records(
                    operator,
                    collection_name=collection,
                    expected_owners={owner} if owner is not None else (),
                    owners=task_owners,
                )
                assert not rows, ("Search still registered", rows)
                hits = call.result(timeout=max(0, response_deadline - monotonic()))
                assert_completed_search(vectors, hits, path="flat", row_count=LIFECYCLE_ROWS)
                assert attempts == {expr: 1}, attempts

            def read(**options):
                return management_records(operator, collection_name=collection, owners=task_owners, **options)

            deadline = monotonic() + 30
            poll = ListPoll(0.02)
            while monotonic() < deadline:
                matches, disappeared = initial_dql_rows(read)
                live = checked_live_requests(
                    matches,
                    collection,
                    "Search",
                    {expr: (trace_id, len(vectors), TOPK)},
                    database,
                    caller,
                    {},
                    registered_then_gone=disappeared,
                )
                if live:
                    target = live[expr]
                    assert_sdk_peer(running_requests_endpoint, target.client_addr)
                    assert target.request_id not in observations, target
                    record_request_attempt(request_users, target.request_id, target.user)
                if disappeared or call.done():
                    require_normal_completion(owner=live[expr].proxy_id if live else None)
                    return False
                if live:
                    break
                poll.pause()
            else:
                pytest.fail("List did not capture Search before the filter checks")
            previous = target
            request_id = target.request_id
            combined = {
                "db_name": database,
                "collection_name": collection,
                "user": target.user,
                "min_elapsed_ms": max(1, target.elapsed_ms),
            }

            def filtered_ids(filters):
                nonlocal previous
                records = management_records(operator, expected_owners={target.proxy_id}, owners=task_owners, **filters)
                for row in records:
                    for field in ("db_name", "collection_name", "user"):
                        if filters.get(field):
                            assert getattr(row, field) == filters[field], (filters, row)
                    if filters.get("min_elapsed_ms", 0) > 0:
                        assert row.elapsed_ms >= filters["min_elapsed_ms"], (filters, row)
                    # Broad filters may include other collections. This dataset has only one live call.
                    if (row.db_name, row.collection_name) == (database, collection) or row.trace_id == trace_id:
                        assert row.request_id == request_id, (filters, row)
                    if row.request_id == request_id:
                        assert_request_progress(previous, row)
                        previous = row
                    else:
                        assert_live_request(row, background=True)
                        assert row.request_id not in request_users, ("Completed Search reappeared", row)
                        was_running = False
                        if row.request_id in observations:
                            previous_row, was_running = observations[row.request_id]
                            assert_request_continuity(previous_row, row, was_running=was_running)
                        # Canceling can hide a previously observed Running state with zero queue time.
                        observations[row.request_id] = row, was_running or row.state == "Running"
                return [row.request_id for row in records]

            for filters in (
                {"db_name": database},
                {"collection_name": collection},
                {"user": target.user},
                {"min_elapsed_ms": 0},
            ):
                ids = filtered_ids(filters)
                if request_id not in ids:
                    require_normal_completion(owner=target.proxy_id)
                    return False
                assert ids.count(request_id) == 1, filters
            for key, value in {
                "db_name": f"missing_{uuid4().hex}",
                "collection_name": f"missing_{uuid4().hex}",
                "min_elapsed_ms": 90_000,
            }.items():
                filters = {**combined, key: value}
                assert not filtered_ids(filters), filters

            # Only the authenticated RBAC suite controls the grants of non-root users.
            # PyMilvus also accepts an opaque API key in the URI when --token is empty.
            if caller == "root" or not (token or urlsplit(running_requests_endpoint).username):
                wrong_user = f"missing_{uuid4().hex}"
                assert not filtered_ids({"db_name": database, "collection_name": collection, "user": wrong_user})
                missed = operator.cancel_requests([request_id], user=wrong_user, reason=rejected_reason, timeout=10)
                assert_complete_cancel_nodes(missed, {target.proxy_id})
                assert missed.not_found == [request_id] and missed.canceled == missed.undetermined == [], missed
                missed_reasons.append(rejected_reason)
            surviving = filtered_ids(combined)
            assert surviving in ([], [request_id]), surviving
            if not surviving or call.done():
                require_normal_completion(owner=target.proxy_id)
                return False
            reason = f"filters-{uuid4().hex}"
            rpc_start = monotonic()
            canceled = operator.cancel_requests([request_id], user=target.user, reason=reason, timeout=10)
            assert_sdk_snapshots(canceled.canceled, rpc_start, owners=task_owners)
            assert_running_request_owner_answer(canceled, target.proxy_id)
            if canceled.not_found == [request_id] and canceled.canceled == canceled.undetermined == []:
                assert_complete_cancel_nodes(canceled, {target.proxy_id})
                missed_reasons.append(reason)
                require_normal_completion(owner=target.proxy_id)
                return False
            assert canceled.not_found == canceled.undetermined == [], canceled
            (snapshot,) = canceled.canceled
            assert_request_progress(previous, snapshot)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert_sdk_error(error.value, 3002, reason)
            for missed_reason in missed_reasons:
                assert missed_reason not in error.value.message
            assert attempts == {expr: 1}, attempts
            assert not management_records(
                operator, expected_owners={target.proxy_id}, owners=task_owners, collection_name=collection
            )
            return True

    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L1)
    def test_cancel_batch_classifies_live_completed_and_unknown_ids(
        self, management_clients, clean_lifecycle_dataset, running_requests_endpoint, token
    ):
        database = running_requests_database(running_requests_endpoint)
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
            with dql_rpc_attempts(app):
                results = search_for_management(app, collection, probes, expr)
            assert len(results) == 2
            expected = []
            for hits, distances in zip(results, probe_distances, strict=True):
                assert_l2_baseline([hits], LIFECYCLE_ROWS)
                ids = [hit["id"] for hit in hits]
                if expr == control_expr:
                    assert_exact_topk(hits, distances[1::2], odd_ids=True)
                else:
                    assert_exact_topk(hits, distances)
                expected.append((ids, pytest.approx([hit["distance"] for hit in hits])))
            assert expected[0][0] != expected[1][0], "The two probes must distinguish query slots"
            return expected

        def check_batch(results, expected, nq):
            assert len(results) == nq
            for index, hits in enumerate(results):
                ids, scores = expected[index % len(probes)]
                assert [sdk_int64(hit["id"]) for hit in hits] == ids, index
                assert [search_distance(hit) for hit in hits] == scores, index

        def completed_probe():
            completed_baseline = baselines(completed_expr)
            completed_vectors = probes[np.arange(512) % len(probes)]
            for _ in range(3):
                completed_trace = uuid4().hex
                with dql_rpc_attempts(app) as completed_attempts, RpcPool(max_workers=2) as pool:
                    observation_ready = Event()
                    completed = None

                    def read(**options):
                        return management_records(operator, collection_name=collection, db_name=database, **options)

                    def observe_completed():
                        deadline = monotonic() + 30
                        observation_ready.set()
                        poll = ListPoll(0.01)
                        while monotonic() < deadline:
                            matches, disappeared = initial_dql_rows(read)
                            if matches:
                                (row,) = matches
                                assert_live_request(
                                    row,
                                    expected_user=request_user(running_requests_endpoint, token),
                                    background=disappeared,
                                )
                                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                                assert row.db_name == database and row.collection_name == collection, row
                                assert (row.type, row.expr, row.trace_id) == (
                                    "Search",
                                    completed_expr,
                                    completed_trace,
                                ), row
                                assert (row.nq, row.topk) == (len(completed_vectors), TOPK), row
                                if disappeared and (completed is None or not completed.done()):
                                    # A later successful result cannot rule out a transient List omission.
                                    assert not read(expected_owners={row.proxy_id}), "Completed probe still registered"
                                return row
                            if completed is not None and completed.done():
                                completed.result()
                                return None
                            poll.pause()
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
                    return completed_row
            pytest.fail("List did not capture any of three successful completed-ID probes")

        completed_row = completed_probe()
        completed_id = completed_row.request_id
        task_owners = {}
        check_task_owners(task_owners, completed_row.proxy_id, completed_id, completed_row.task_ids)
        assert not management_records(operator, expected_owners={completed_row.proxy_id}, collection_name=collection), (
            "The completed Search left a request registered"
        )
        control_baseline = baselines(control_expr)
        # The control runs to completion. Keep the targets larger so List
        # can observe both before they finish.
        target_nq, control_nq = 4096, 2048
        control_vectors = probes[np.arange(control_nq) % len(probes)]
        start = Barrier(len(expressions))

        control_timeout = 180

        traces = {expr: uuid4().hex for expr in expressions}

        def live_search(expr):
            if expr != control_expr:
                return search_for_management(app, collection, vectors[:target_nq], expr, client_request_id=traces[expr])
            started = monotonic()
            try:
                return search_for_management(
                    app, collection, control_vectors, expr, timeout=control_timeout, client_request_id=traces[expr]
                )
            finally:
                print(f"Batch cancel control Search elapsed: {monotonic() - started:.3f}s")

        with dql_rpc_attempts(app, start_barrier=start) as attempts, RpcPool(max_workers=len(expressions)) as pool:
            calls = {expr: pool.submit(live_search, expr) for expr in expressions}
            expected = {
                expr: (traces[expr], control_nq if expr == control_expr else target_nq, TOPK) for expr in expressions
            }
            live = wait_for_requests(
                operator,
                collection,
                calls,
                expected_user=request_user(running_requests_endpoint, token),
                expected=expected,
                db_name=database,
            )
            observed_ids = {row.request_id for row in live.values()}
            assert len(observed_ids) == len(expressions) and completed_id not in observed_ids
            for row in live.values():
                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                assert (row.user, row.db_name) == (completed_row.user, completed_row.db_name), row
                check_task_owners(task_owners, row.proxy_id, row.request_id, row.task_ids)
            targets = {live[expr].request_id: live[expr] for expr in live_exprs}
            live_ids = targets.keys()
            require_in_flight("Search completed before batch Cancel", *calls.values())
            rpc_start = monotonic()
            canceled = operator.cancel_requests(
                [completed_id, *sorted(live_ids), missing_id], reason=reason, timeout=10
            )
            assert_sdk_snapshots(canceled.canceled, rpc_start, owners=task_owners)
            assert_complete_cancel_nodes(canceled, {completed_row.proxy_id, *(row.proxy_id for row in live.values())})
            assert len(canceled.canceled) == len(live_ids), canceled
            assert {row.request_id for row in canceled.canceled} == live_ids, canceled
            for snapshot in canceled.canceled:
                assert_request_progress(targets[snapshot.request_id], snapshot)
            assert len(canceled.not_found) == 2 and set(canceled.not_found) == {completed_id, missing_id}, canceled
            assert canceled.undetermined == [], canceled
            for expr in live_exprs:
                with pytest.raises(MilvusException) as error:
                    calls[expr].result(timeout=60)
                assert_sdk_error(error.value, 3002, reason)
            control_results = calls[control_expr].result(timeout=control_timeout)
            assert attempts == dict.fromkeys(expressions, 1), attempts
            check_batch(control_results, control_baseline, control_nq)

        owners = {row.proxy_id for row in live.values()}
        assert not management_records(operator, collection_name=collection, expected_owners=owners)

    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_duplicate_live_cancel_id_and_post_exit_retry(
        self, running_requests_endpoint, transport, management_clients, token, clean_lifecycle_dataset
    ):
        app, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        expr = "id >= 0"
        expected_user = request_user(running_requests_endpoint, token)
        reason = f"duplicate-{uuid4().hex}"
        unknown = f"unknown_{uuid4().hex}"

        def cancel(ids, owner):
            if transport == "python":
                rpc_start = monotonic()
                result = operator.cancel_requests(ids, reason=reason, timeout=10)
                assert_sdk_snapshots(result.canceled, rpc_start)
                assert_complete_cancel_nodes(result, {owner})
                return result.canceled, result.not_found, result.undetermined
            result = rest_management_call(
                running_requests_endpoint, token, "cancel", expected_user=expected_user, ids=ids, reason=reason
            )
            assert owner in result["nodes"], result
            return result["rows"], result["not_found"], result["undetermined"]

        trace = uuid4().hex
        with (
            dql_rpc_attempts(app) as attempts,
            RpcPool(max_workers=1) as pool,
        ):
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace)
            row = wait_for_requests(
                operator,
                collection,
                {expr: call},
                expected_user=expected_user,
                expected={expr: (trace, len(vectors), TOPK)},
                db_name=running_requests_database(running_requests_endpoint),
            )[expr]
            assert_sdk_peer(running_requests_endpoint, row.client_addr)
            require_in_flight("Search completed before duplicate-ID Cancel", call)
            request_id = row.request_id
            canceled, not_found, undetermined = cancel([request_id, request_id, unknown], row.proxy_id)
            assert not_found == [unknown] and undetermined == [], (not_found, undetermined)
            (snapshot,) = canceled
            if transport == "python":
                assert_request_progress(row, snapshot)
            else:
                assert_management_progress(management_snapshot(row), snapshot)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert_sdk_error(error.value, 3002, reason)
            assert attempts == {expr: 1}, attempts
            assert not management_records(operator, expected_owners={row.proxy_id}, collection_name=collection)
            assert cancel([request_id, request_id], row.proxy_id) == ([], [request_id], [])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "exit_kind",
        ["deadline", pytest.param("disconnect", marks=pytest.mark.xdist_group("running_request_lifecycle"))],
    )
    def test_client_exit_removes_running_request(
        self, exit_kind, management_clients, monkeypatch, request, running_requests_endpoint, token
    ):
        _, operator = management_clients
        if exit_kind == "deadline":
            collection = f"running_requests_client_exit_{uuid4().hex}"
            # The larger deadline workload can take longer to drop on distributed CI.
            dataset = search_collection(operator, collection, rows=150_000, drop_timeout=120)
        else:
            collection, shared_vectors, _ = request.getfixturevalue("clean_lifecycle_dataset")
            dataset = nullcontext(shared_vectors)

        with dataset as vectors:
            deadline_seconds = 3 if exit_kind == "deadline" else 90
            request_users = {}
            task_owners = {}
            for _ in range(2):
                completed_in = self._check_client_exit(
                    management_clients,
                    collection,
                    vectors,
                    running_requests_endpoint,
                    token,
                    monkeypatch,
                    exit_kind,
                    deadline_seconds,
                    request_users=request_users,
                    task_owners=task_owners,
                )
                if completed_in is None:
                    return
                # Leave enough time to observe the RPC, but expire before its measured completion.
                deadline_seconds = max(0.1, completed_in * 0.75)
            pytest.fail("Search completed normally before both client deadlines")

    def _check_client_exit(
        self,
        management_clients,
        collection,
        vectors,
        running_requests_endpoint,
        token,
        monkeypatch,
        exit_kind,
        deadline_seconds,
        *,
        request_users=None,
        task_owners=None,
    ) -> float | None:
        """Return the wire duration only when a normal Search beat the deadline."""
        if request_users is None:
            request_users = {}
        if task_owners is None:
            task_owners = {}
        database = running_requests_database(running_requests_endpoint)
        app, operator = management_clients
        expr = "id >= 0"
        trace_id = uuid4().hex
        handler = app._get_connection()
        original = handler._stub.Search
        ready = Event()
        calls = []
        rpc_timings = []

        def capture(request, *args, **kwargs):
            rpc_timeout = args[0] if args else kwargs.get("timeout")
            started = monotonic()
            call = original.future(request, *args, **kwargs)
            calls.append(call)
            ready.set()
            try:
                return call.result()
            finally:
                rpc_timings.append((rpc_timeout, monotonic() - started))

        with monkeypatch.context() as patch:
            patch.setattr(handler._stub, "Search", capture)
            # Observe the wire status before the SDK retries, including when List fails first.
            with dql_rpc_attempts(app, disconnect=exit_kind == "disconnect"), RpcPool(max_workers=1) as pool:
                search = pool.submit(
                    search_for_management,
                    app,
                    collection,
                    vectors,
                    expr,
                    client_request_id=trace_id,
                    timeout=deadline_seconds,
                )
                search.add_done_callback(lambda _: ready.set())
                assert ready.wait(30), "Search RPC was not issued"
                if not calls:
                    search.result()
                    pytest.fail("Search completed without issuing an RPC")
                if exit_kind == "deadline":
                    observed_owners = set()
                    observed_live = False
                    attempt_request_id = None

                    def read(**options):
                        return management_records(operator, collection_name=collection, owners=task_owners, **options)

                    observation_deadline = monotonic() + deadline_seconds
                    poll = ListPoll(0.02)
                    while monotonic() < observation_deadline and not search.done():
                        matches, disappeared = initial_dql_rows(read) if attempt_request_id is None else (read(), False)
                        if matches:
                            (row,) = matches
                            assert_live_request(
                                row,
                                expected_user=request_user(running_requests_endpoint, token),
                                background=disappeared,
                            )
                            assert_sdk_peer(running_requests_endpoint, row.client_addr)
                            assert (row.type, row.expr, row.collection_name, row.db_name) == (
                                "Search",
                                expr,
                                collection,
                                database,
                            ), row
                            assert (row.trace_id, row.nq, row.topk) == (trace_id, len(vectors), TOPK), row
                            if attempt_request_id is None:
                                record_request_attempt(request_users, row.request_id, row.user)
                                attempt_request_id = row.request_id
                            else:
                                assert row.request_id == attempt_request_id, (row, attempt_request_id)
                                assert row.user == request_users[attempt_request_id], row
                            observed_owners.add(row.proxy_id)
                            if disappeared:
                                if not search.done():
                                    assert not read(expected_owners=observed_owners), "Search still registered"
                                break
                            if not calls[0].done():
                                observed_live = True
                                break
                        poll.pause(observed=attempt_request_id is not None)
                    # A normal return is not evidence of a deadline. Only this path
                    # may use a fresh trace and a shorter deadline on the same table.
                    error = search.exception(timeout=95)
                    if error is None:
                        (wire_call,) = calls
                        wire_response = wire_call.result()
                        check_status(wire_response.status)
                        assert_search_response_shape(wire_response, len(vectors))
                        assert_completed_search(vectors, search.result(), path="flat", row_count=150_000)
                        ((rpc_timeout, elapsed),) = rpc_timings
                        assert rpc_timeout == deadline_seconds and elapsed < deadline_seconds, rpc_timings
                        assert not management_records(
                            operator,
                            collection_name=collection,
                            expected_owners=observed_owners,
                            owners=task_owners,
                        )
                        return elapsed
                    # Report a failed Search or response check before diagnosing an unobserved deadline.
                    if isinstance(error, grpc.RpcError):
                        assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED, error
                    elif isinstance(error, MilvusException):
                        assert_sdk_error(error, 10001)
                        assert "context deadline exceeded" in str(error).lower(), error
                    else:
                        raise error
                    assert observed_live, f"Search was not observed live before the deadline: {error}"
                else:
                    row = wait_for_requests(
                        operator,
                        collection,
                        {expr: search},
                        expected_user=request_user(running_requests_endpoint, token),
                        expected={expr: (trace_id, len(vectors), TOPK)},
                    )[expr]
                    assert_sdk_peer(running_requests_endpoint, row.client_addr)
                    assert row.db_name == database, row
                    record_request_attempt(request_users, row.request_id, row.user)
                if exit_kind == "disconnect":
                    original_call = calls[0]
                    if original_call.done():
                        check_status(original_call.result().status)
                        pytest.fail("Original Search RPC ended before disconnect")
                    app.close()
                    with pytest.raises((grpc.RpcError, grpc.FutureCancelledError)) as disconnected:
                        original_call.result(timeout=10)
                    if isinstance(disconnected.value, grpc.RpcError):
                        assert disconnected.value.code() == grpc.StatusCode.CANCELLED, disconnected.value

                if exit_kind == "deadline":
                    # The server can report the propagated deadline just before gRPC closes the call.
                    try:
                        wire_response = calls[0].result(timeout=10)
                    except grpc.RpcError as wire_failure:
                        assert wire_failure.code() == grpc.StatusCode.DEADLINE_EXCEEDED, wire_failure
                    else:
                        with pytest.raises(MilvusException) as wire_failure:
                            check_status(wire_response.status)
                        assert_sdk_error(wire_failure.value, 10001)
                        assert "context deadline exceeded" in wire_failure.value.message.lower(), wire_failure.value
                    ((rpc_timeout, elapsed),) = rpc_timings
                    assert rpc_timeout == deadline_seconds, (
                        f"Search RPC timeout was {rpc_timeout!r}, expected the {deadline_seconds}s client deadline"
                    )
                    assert elapsed >= deadline_seconds - 0.05, (
                        f"Search ended after {elapsed:.3f}s, before the {deadline_seconds}s client deadline"
                    )
                else:
                    with pytest.raises((grpc.RpcError, grpc.FutureCancelledError, MilvusException)) as failure:
                        search.result(timeout=95)
                    error = failure.value
                    if isinstance(error, MilvusException):
                        assert_sdk_error(error, 1)
                        error = error.__cause__
                    if isinstance(error, grpc.RpcError):
                        assert error.code() == grpc.StatusCode.CANCELLED, error
                    else:
                        assert isinstance(error, grpc.FutureCancelledError) or (
                            isinstance(error, ValueError) and "Channel closed" in str(error)
                        ), error
            if exit_kind != "disconnect":
                assert len(calls) == 1
            # A disconnect can trigger an SDK retry. Each observed RPC can own at most one ID.
            observed = {row.request_id: row}
            check_task_owners(task_owners, row.proxy_id, row.request_id, row.task_ids)
            deadline = monotonic() + 10
            while monotonic() < deadline:
                remaining = management_records(
                    operator, expected_owners={row.proxy_id}, owners=task_owners, collection_name=collection
                )
                if not remaining:
                    break
                for current in remaining:
                    if current.request_id in observed:
                        assert_request_progress(observed[current.request_id], current)
                    else:
                        assert len(observed) < len(calls), current
                        assert_live_request(current, expected_user=row.user)
                        assert_sdk_peer(running_requests_endpoint, current.client_addr)
                        for field in ("trace_id", "type", "db_name", "collection_name", "expr", "nq", "topk"):
                            assert getattr(current, field) == getattr(row, field), (field, current)
                    check_task_owners(task_owners, current.proxy_id, current.request_id, current.task_ids)
                    observed[current.request_id] = current
                sleep(0.02)
            else:
                pytest.fail(
                    f"Requests remained registered after {exit_kind}: {[item.request_id for item in remaining]}"
                )
        return None

    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L1)
    def test_asyncio_search_cancellation_removes_running_request(
        self, management_clients, running_requests_endpoint, token, clean_lifecycle_dataset, monkeypatch
    ):
        _, operator = management_clients
        collection, vectors, _ = clean_lifecycle_dataset
        expression = "id >= 0"
        trace_id = uuid4().hex

        async def records(**kwargs):
            lookup = pool.submit(copy_context().run, management_records, operator, collection_name=collection, **kwargs)
            return await asyncio.wrap_future(lookup)

        async def exercise(vectors):
            caller = AsyncMilvusClient(uri=running_requests_endpoint, token=token, dedicated=True)
            async with close_client_on_exit(caller):
                stub = (await caller._get_connection())._async_stub
                calls = AsyncSearchCalls(stub, monkeypatch)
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
                        poll = ListPoll(0.02)
                        while True:
                            rows = await records(observing=())
                            if search.done():
                                await search
                                pytest.fail("Search finished before asyncio cancellation")
                            if rows:
                                (row,) = rows
                                assert row.trace_id == trace_id and row.db_name == running_requests_database(
                                    running_requests_endpoint
                                ), row
                                assert row.collection_name == collection and row.type == "Search", row
                                assert row.request_id and row.expr == expression, row
                                assert_live_request(row, expected_user=request_user(running_requests_endpoint, token))
                                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                                assert (row.nq, row.topk) == (len(vectors), TOPK), row
                                break
                            await asyncio.sleep(poll.delay())
                    assert calls.count == 1
                    original_rpc = calls.last
                    if original_rpc.done():
                        check_status((await original_rpc).status)
                        pytest.fail("Search RPC finished before asyncio cancellation")
                    assert search.cancel(), "Search finished before asyncio cancellation"
                    async with asyncio.timeout(10):
                        with pytest.raises(asyncio.CancelledError):
                            await search
                        # A canceled Python task can leave a shielded RPC running until it succeeds.
                        assert await original_rpc.code() == grpc.StatusCode.CANCELLED
                        assert calls.count == 1
                        assert (await caller._get_connection())._async_stub is stub
                        while True:
                            remaining = await records(expected_owners={row.proxy_id})
                            if not remaining:
                                break
                            (current,) = remaining
                            assert_request_progress(row, current)
                            row = current
                            await asyncio.sleep(0.02)
                finally:
                    await calls.finish(search, sys.exc_info()[1])

        # Timing out the await does not stop the synchronous List RPC.
        with RpcPool(max_workers=1) as pool:
            asyncio.run(exercise(vectors))


def assert_rest_canceled(outcome, reason):
    assert isinstance(reason, str) and reason
    assert_rest_code(outcome, 3002, reason=reason)


def read_rest_management(uri, action, payload, headers, *, observing=None, max_targets=1, initial_list=False, **checks):
    observe = action == "list" and observing is not None
    previous = None
    while True:
        started = monotonic()
        response = post_running_requests_rest(
            uri, f"requests/running/{action}", json=payload, headers=headers, timeout=10
        )
        window_ms = (monotonic() - started) * 1000 if observe or (initial_list and action == "list") else 0
        response.raise_for_status()
        data = checked_rest_management_data(
            response.json(),
            action,
            started,
            window_ms=window_ms,
            expect_int64=headers.get("Accept-Type-Allow-Int64") == "true",
            **checks,
        )
        if not observe:
            return data
        rows = data["requests"]
        raced = any(row["elapsedMs"] < 0 for row in rows)
        if previous is None and not raced:
            return data
        # Every previously observed ID must survive, including when another ID races on this read.
        if previous is None:
            previous = {row["requestId"]: row for row in observing}
        current = {row["requestId"]: row for row in rows}
        assert len(rows) <= max_targets, rows
        assert_poll_progress(previous, current, assert_rest_request_progress)
        if not raced:
            return data
        previous = current


def checked_rest_management_data(
    body, action, started, *, expected_user, expected_owners=(), task_owners=None, window_ms=0, expect_int64=False
):
    """Check raw REST snapshots before interpreting an empty or filtered result."""
    assert_rest_code(body)
    data = body["data"]
    nodes = data["nodeResults"]
    assert isinstance(nodes, list) and nodes, data
    node_ids = set()
    for node in nodes:
        node_id = node["nodeId"]
        assert type(node_id) is int and node_id > 0 and node_id not in node_ids, nodes
        assert_rest_code(node)
        assert node["message"] == "" and node["unimplemented"] is False, node
        node_ids.add(node_id)
    assert set(expected_owners) <= node_ids, data
    rows = data["requests" if action == "list" else "canceled"]
    assert isinstance(rows, list), data
    decode_task = sdk_int64 if expect_int64 else rest_int64_decoder()
    seen = set()
    proxy_starts = {}
    if task_owners is None:
        task_owners = {}
    for row in rows:
        request_id = row["requestId"]
        assert_request_owner(request_id, row["proxyId"], proxy_starts)
        assert request_id not in seen, row
        seen.add(request_id)
        for field in ("type", "dbName", "collectionName", "user", "clientAddr", "traceId", "expr"):
            assert isinstance(row[field], str), (field, row)
        assert row["proxyId"] in node_ids, (row, nodes)
        if expected_user is AUTHENTICATED_USER:
            assert row["user"], row
        elif expected_user is not None:
            assert row["user"] == expected_user, (row["user"], expected_user)
        assert row["cancellable"] is True and row["state"] in {"Queued", "Running", "Canceling"}, row
        assert type(row["elapsedMs"]) is int and row["elapsedMs"] >= -window_ms, row
        for field in ("nq", "topk", "queuedMs"):
            assert type(row[field]) is int and row[field] >= 0, (field, row)
        assert type(row["startTimeMs"]) is int and 10**12 <= row["startTimeMs"] < 10**13, row
        assert_queue_time(row["queuedMs"], row["elapsedMs"], started)
        if row["state"] == "Queued":
            assert row["queuedMs"] == 0, row
        tasks = row["taskIds"]
        assert isinstance(tasks, list), row
        task_ids = {decode_task(task) for task in tasks}
        assert len(task_ids) == len(tasks) and all(task > 0 for task in task_ids), row
        check_task_owners(task_owners, row["proxyId"], request_id, task_ids)
        if row["state"] == "Running":
            assert task_ids, row
    return data


def rest_management_call(
    uri,
    token,
    action,
    *,
    expected_user,
    collection="",
    ids=(),
    reason="",
    db="",
    task_owners=None,
    observing=None,
    initial_list=False,
):
    headers = {"Accept-Type-Allow-Int64": "true", **rest_auth_headers(token)}
    payload = {"collectionName": collection} if action == "list" else {"requestIds": list(ids), "reason": reason}
    if action == "list" and db:
        payload["dbName"] = db

    data = read_rest_management(
        uri,
        action,
        payload,
        headers,
        expected_user=expected_user,
        task_owners=task_owners,
        observing=observing,
        initial_list=initial_list,
    )
    rows = []
    for row in data["requests" if action == "list" else "canceled"]:
        if action == "list":
            assert not collection or row["collectionName"] == collection, row
            assert not db or row["dbName"] == db, row
        assert row["type"] in {"Search", "HybridSearch", "Query"}, row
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
        rows=rows,
        nodes={node["nodeId"] for node in data["nodeResults"]},
        not_found=not_found,
        undetermined=undetermined,
    )


def rest_management_records(
    uri,
    token,
    collection,
    database,
    *,
    expected_user,
    expected_owners=(),
    task_owners=None,
    observing=None,
    initial_list=False,
):
    result = rest_management_call(
        uri,
        token,
        "list",
        collection=collection,
        db=database,
        observing=observing,
        initial_list=initial_list,
        expected_user=expected_user,
        task_owners=task_owners,
    )
    assert set(expected_owners) <= result["nodes"], result
    return result["rows"]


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
    assert snapshot["elapsedMs"] >= max(0, row["elapsedMs"]), (row, snapshot)
    assert set(map(int, row["taskIds"])) <= set(map(int, snapshot["taskIds"])), (row, snapshot)
    if row["state"] == "Running":
        assert snapshot["state"] == "Running" and snapshot["queuedMs"] == row["queuedMs"], (row, snapshot)


class TestRunningRequestsDatabaseScope:
    @pytest.mark.xdist_group("running_request_lifecycle")
    @pytest.mark.tags(CaseLabel.L1)
    def test_rest_list_database_scope_with_same_named_collections(
        self, running_requests_endpoint, management_clients, clean_lifecycle_dataset, token
    ):
        default, operator = management_clients
        uri = running_requests_endpoint
        db = f"running_requests_db_{uuid4().hex}"
        collection, first_vectors, _ = clean_lifecycle_dataset
        expr = "id >= 0"
        source_db = running_requests_database(uri)
        traces = {name: uuid4().hex for name in (source_db, db)}
        reasons = {name: f"db-scope-{trace}" for name, trace in traces.items()}
        headers = rest_auth_headers(token)

        task_owners = {}

        def records(payload, *, header_db=None, expected_owners=(), observing=None):
            request_headers = {**headers, **({"DB-Name": header_db} if header_db else {})}

            result = read_rest_management(
                uri,
                "list",
                {"collectionName": collection, **payload},
                request_headers,
                observing=observing,
                max_targets=len(traces),
                expected_owners=expected_owners,
                expected_user=request_user(uri, token),
                task_owners=task_owners,
            )
            return result["requests"]

        owner = uuid4().hex
        attempted = False
        created = False

        def mark_attempted():
            nonlocal attempted
            attempted = True

        def clear_attempted():
            nonlocal attempted
            attempted = False

        def owned_database_exists(timeout):
            # ListDatabases can hide an existing database after a privilege change.
            try:
                info = default.describe_database(db, timeout=min(timeout, 10) if created else timeout)
            except MilvusException as error:
                if error.code == 800:  # Database not found.
                    return False
                raise
            if info.get("name") != db or info.get("running_requests_owner") != owner:
                raise RuntimeError(f"Refusing to drop database {db} without a matching name and test owner marker")
            return True

        confirmed_children = set()

        def cleanup_database():
            if not attempted:
                return
            drop_owned_resource(
                owned_database_exists,
                lambda timeout: ddl_once(default, "drop_database", db, timeout),
                resource=db,
                uncertain=not created,
                timeout=30,
                lookup_timeout=30,
                children=confirmed_children,
            )

        with cleanup_on_exit(cleanup_database):
            ddl_once(
                default,
                "create_database",
                db,
                properties={"running_requests_owner": owner},
                timeout=30,
                on_send=mark_attempted,
                on_reject=clear_attempted,
            )
            created = True
            other = MilvusClient(uri=uri, token=token, db_name=db, dedicated=True)
            with cleanup_on_exit(other.close):
                with (
                    search_collection(
                        other, collection, rows=LIFECYCLE_ROWS, database=db, db_children=confirmed_children
                    ) as second_vectors,
                    dql_rpc_attempts(default) as source_attempts,
                    dql_rpc_attempts(other) as other_attempts,
                    RpcPool(max_workers=2) as pool,
                ):
                    barrier = Barrier(2, timeout=10)

                    def invoke(client, vectors, trace_id):
                        barrier.wait()
                        return client.search(
                            collection,
                            vectors[:CANCEL_SEARCH_NQ],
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
                    latest = {}
                    poll = ListPoll(0.02)
                    while monotonic() < deadline:
                        rows = records({}, observing=latest.values())
                        for row in rows:
                            assert row["type"] == "Search" and row["collectionName"] == collection, row
                            assert_sdk_peer(uri, row["clientAddr"])
                            assert row["state"] in {"Queued", "Running"}, row
                            assert (row["expr"], row["nq"], row["topk"]) == (expr, CANCEL_SEARCH_NQ, TOPK), row
                            assert row["dbName"] in traces and row["traceId"] == traces[row["dbName"]], row
                        current = {row["dbName"]: row for row in rows}
                        assert len(current) == len(rows), rows
                        require_in_flight(
                            "Search completed before both databases appeared in the same List", *calls.values()
                        )
                        assert_poll_progress(latest, current, assert_rest_request_progress)
                        latest = current
                        if len(latest) == len(calls):
                            assert latest[source_db]["user"] == latest[db]["user"]
                            break
                        poll.pause()
                    else:
                        pytest.fail("Unscoped List did not find both same-name collections")
                    ids = {row["dbName"]: row["requestId"] for row in rows}
                    assert len(set(ids.values())) == 2
                    owners_by_db = {row["dbName"]: row["proxyId"] for row in rows}
                    owners = set(owners_by_db.values())
                    for name, header_db in ((source_db, None), (db, source_db)):
                        scoped = records({"dbName": name}, header_db=header_db, expected_owners=owners)
                        require_in_flight("Both searches must overlap during scoped List", *calls.values())
                        assert len(scoped) == 1, scoped
                        current = scoped[0]
                        assert_rest_request_progress(latest[name], current)
                        latest[name] = current
                    require_in_flight("Both searches must overlap before Cancel", *calls.values())

                    for name, request_id in ids.items():
                        require_in_flight(f"Search in {name} completed before Cancel", calls[name])
                        rpc_start = monotonic()
                        cancel = operator.cancel_requests([request_id], reason=reasons[name], timeout=10)
                        assert_sdk_snapshots(cancel.canceled, rpc_start, owners=task_owners)
                        assert_running_request_owner_answer(cancel, owners_by_db[name])
                        assert cancel.not_found == cancel.undetermined == [], cancel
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
                        assert (snapshot.nq, snapshot.topk) == (CANCEL_SEARCH_NQ, TOPK)
                        assert (snapshot.user, snapshot.start_time_ms) == (previous["user"], previous["startTimeMs"])
                        assert snapshot.client_addr == previous["clientAddr"]
                        assert snapshot.elapsed_ms >= previous["elapsedMs"]
                        assert set(map(int, previous["taskIds"])) <= set(snapshot.task_ids)
                        if previous["state"] == "Running":
                            assert snapshot.state == "Running" and snapshot.queued_ms == previous["queuedMs"]
                    for name, call in calls.items():
                        with pytest.raises(MilvusException) as failure:
                            call.result(timeout=90)
                        assert_sdk_error(failure.value, 3002, reasons[name])
                        for other_db, other_reason in reasons.items():
                            if other_db != name:
                                assert other_reason not in failure.value.message
                    assert source_attempts == {expr: 1}, source_attempts
                    assert other_attempts == {expr: 1}, other_attempts
                    assert not records({}, expected_owners=owners)


def ivf_distances(probe, *, seed, row_count, rounded=False):
    # Both IVF_FLAT fixtures probe every list. Replay one probe in bounded blocks.
    rng = np.random.default_rng(seed)
    distances = np.empty(row_count, dtype=np.float64)
    probe = np.asarray(probe, dtype=np.float32)
    for first in range(0, row_count, 1024):
        batch = slice(first, first + 1024)
        block = rng.random((len(distances[batch]), DIM), dtype=np.float32)
        if rounded:
            # The REST-compatible fixture rounds before float32 encoding.
            block = block.astype(np.float64).round(6).astype(np.float32)
        distances[batch] = flat_l2_distances(block, probe)
    return distances


class TestRunningRequestsDQL:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        ("request_type", "index_type"),
        [
            pytest.param("HybridSearch", "FLAT", id="hybrid"),
            pytest.param("Query", "FLAT", id="query", marks=pytest.mark.xdist_group("running_request_lifecycle")),
            pytest.param("Search", "FLAT", id="flat", marks=pytest.mark.xdist_group("running_request_lifecycle")),
            pytest.param("Search", "IVF_FLAT", id="ivf-flat"),
        ],
    )
    def test_cancel_dql_on_configured_endpoint(
        self, management_clients, request_type, index_type, request, running_requests_endpoint, token
    ):
        app, operator = management_clients
        fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
        if request_type == "HybridSearch":
            query_limit = 12_000
            target_nq, control_nq = 512, 256
        elif index_type == "IVF_FLAT":
            query_limit = 5_000
            target_nq, control_nq = 4096, 2048
        else:
            query_limit = LIFECYCLE_ROWS // 2
            target_nq, control_nq = (2048, 1024) if request_type == "Search" else (4096, 2048)
        reason = f"dql-{uuid4().hex}"
        target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))

        if index_type == "FLAT" and request_type != "HybridSearch":
            collection, shared_vectors, _, expected_vectors = request.getfixturevalue("shared_flat_dataset")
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
                rows=2 * query_limit,
                on_insert=capture_branches if request_type == "HybridSearch" else None,
            )

        with dataset as vectors:
            nlist = 128 if index_type == "IVF_FLAT" else None
            if nlist:
                assert_indexed_segments(
                    app, collection, index_type, row_count=2 * query_limit, metric_type="L2", nlist=nlist
                )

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
                    search_params={"metric_type": "L2", "params": {"nprobe": nlist} if nlist else {}},
                    timeout=180 if index_type == "IVF_FLAT" and expr == control_expr and trace_id is not None else 90,
                    **options,
                )

            if request_type != "Query":
                control_baselines = []
                for probe in (vectors[:1], vectors[1:2]):
                    baseline_probes = {control_expr: probe} if request_type == "HybridSearch" else None
                    with dql_rpc_attempts(app, expected_nprobe=nlist, hybrid_probes=baseline_probes):
                        result = execute(app, control_expr, probe)
                    if request_type == "Search":
                        assert_l2_baseline(result, 2 * query_limit)
                        if index_type == "FLAT":
                            distances = flat_l2_distances(expected_vectors[:query_limit], probe[0])
                            assert_exact_topk(result[0], distances, odd_ids=True)
                        elif index_type == "IVF_FLAT":
                            distances = ivf_distances(probe[0], seed=1113, row_count=2 * query_limit)
                            assert_exact_topk(result[0], distances[1::2], odd_ids=True)
                    (baseline,) = result
                    assert len(baseline) == TOPK
                    expected_ids = [sdk_int64(hit["id"]) for hit in baseline]
                    assert len(set(expected_ids)) == TOPK, expected_ids
                    assert all(0 <= pk < 2 * query_limit and pk % 2 == 1 for pk in expected_ids), expected_ids
                    if request_type == "HybridSearch":
                        fused = {}
                        for field in fields:
                            with dql_rpc_attempts(app, search_target=(field, "L2")):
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
                            assert_exact_topk(branch, distances, odd_ids=True)
                            for rank, hit in enumerate(branch, start=1):
                                pk = hit["id"]
                                fused[pk] = fused.get(pk, 0.0) + 1.0 / (60 + rank)
                        ranked = sorted(fused, key=lambda pk: (-fused[pk], pk))[:TOPK]
                        assert expected_ids == ranked, baseline
                        assert [hit["distance"] for hit in baseline] == pytest.approx([fused[pk] for pk in ranked])
                    expected_scores = [search_distance(hit) for hit in baseline]
                    if request_type == "HybridSearch":
                        assert expected_scores == sorted(expected_scores, reverse=True)
                    control_baselines.append((expected_ids, pytest.approx(expected_scores)))
                assert control_baselines[0][0] != control_baselines[1][0], "Control probes must have different results"
            control_data = vectors[np.arange(control_nq) % 2]
            hybrid_probes = None
            if request_type == "HybridSearch":
                branch_vectors.clear()
                hybrid_probes = {target_expr: vectors[:target_nq], control_expr: control_data}
            start = Barrier(2)
            traces = {expr: uuid4().hex for expr in (target_expr, control_expr)}

            projection = ("id", "vector") if request_type == "Query" else None
            with (
                dql_rpc_attempts(
                    app,
                    start_barrier=start,
                    expected_fields=projection,
                    expected_nprobe=nlist,
                    hybrid_probes=hybrid_probes,
                ) as attempts,
                RpcPool(max_workers=3) as pool,
            ):
                observation_ready = Event()
                calls = {}

                database = running_requests_database(running_requests_endpoint)
                expected = {
                    expr: (traces[expr], 0, query_limit)
                    if request_type == "Query"
                    else (traces[expr], nq * len(fields), TOPK)
                    for expr, nq in ((target_expr, target_nq), (control_expr, control_nq))
                }

                expected_user = request_user(running_requests_endpoint, token)

                def observe_live():
                    live = {}
                    deadline = monotonic() + 30
                    observation_ready.set()
                    poll = ListPoll(0.005)
                    while monotonic() < deadline:
                        rows = management_records(
                            operator, collection_name=collection, observing=live.values(), max_targets=len(expected)
                        )
                        require_in_flight(
                            f"{request_type} completed before List captured all expected requests", *calls.values()
                        )
                        live = checked_live_requests(
                            rows, collection, request_type, expected, database, expected_user, live
                        )
                        if len(live) == len(expected):
                            for row in live.values():
                                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                            return live
                        poll.pause()
                    pytest.fail("List did not capture all expected requests within 30 seconds")

                observer = pool.submit(observe_live)
                assert observation_ready.wait(timeout=5)
                for expr, data in ((target_expr, vectors[:target_nq]), (control_expr, control_data)):
                    calls[expr] = pool.submit(execute, app, expr, data, trace_id=traces[expr])
                live = observer.result(timeout=35)
                target, control = live[target_expr], live[control_expr]
                assert target.request_id != control.request_id
                assert target.user == control.user, (target, control)
                require_in_flight("Both calls must be in flight before Cancel", *calls.values())

                rpc_start = monotonic()
                canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
                assert_sdk_snapshots(canceled.canceled, rpc_start, previous=live.values())
                assert canceled.not_found == canceled.undetermined == [], canceled
                assert_running_request_owner_answer(canceled, target.proxy_id)
                (snapshot,) = canceled.canceled
                assert_request_progress(target, snapshot)
                with pytest.raises(MilvusException) as error:
                    calls[target_expr].result(timeout=60)
                assert_sdk_error(error.value, 3002, reason)

                result = calls[control_expr].result(timeout=180 if index_type == "IVF_FLAT" else 90)
                assert attempts == dict.fromkeys(calls, 1), attempts
                if request_type == "Query":
                    ids = [sdk_int64(row["id"]) for row in result]
                    assert sorted(ids) == list(range(1, 2 * query_limit, 2))
                    np.testing.assert_array_equal(
                        [row["vector"] for row in result], expected_vectors[np.asarray(ids) // 2]
                    )
                else:
                    assert len(result) == control_nq
                    for slot, hits in enumerate(result):
                        expected_ids, expected_scores = control_baselines[slot % 2]
                        assert [sdk_int64(hit["id"]) for hit in hits] == expected_ids
                        scores = [search_distance(hit) for hit in hits]
                        assert scores == sorted(scores, reverse=request_type == "HybridSearch")
                        assert scores == expected_scores

            assert not management_records(
                operator, collection_name=collection, expected_owners={target.proxy_id, control.proxy_id}
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_search_dimension_does_not_leave_registered_requests(self, management_clients):
        """A server-rejected Search through the public SDK leaves no registration."""
        app, operator = management_clients
        collection = f"running_requests_invalid_search_{uuid4().hex}"
        options = {"anns_field": "vector", "search_params": {"metric_type": "L2"}, "limit": 1, "timeout": 20}

        def list_snapshot():
            rpc_start = monotonic()
            result = operator.list_running_requests(collection_name=collection, timeout=10)
            assert not validate_management_records(result, rpc_start), result
            return {node.node_id for node in result.node_results}

        with search_collection(app, collection, rows=2) as vectors:
            probe = vectors[0].tolist()
            with dql_rpc_attempts(app):
                positive = app.search(collection, data=[probe], **options)
            assert len(positive) == 1 and len(positive[0]) == 1, positive
            expected_nodes = list_snapshot()

            with pytest.raises(MilvusException) as error:
                app.search(collection, data=[probe + [0.0]], **options)
            assert_sdk_error(error.value, 1100)
            assert 'vector dimension mismatch for field "vector"' in error.value.message, error.value
            assert f"expected dimension {DIM} (" in error.value.message, error.value
            assert list_snapshot() == expected_nodes


@pytest.fixture(scope="class")
def dataset_owner(request):
    track_dataset_fixture(request)
    endpoint, token = connection_arguments(request.config)
    owner = MilvusClient(uri=endpoint, token=token, dedicated=True)
    request.addfinalizer(owner.close)
    return owner


@pytest.fixture(scope="class")
def external_dataset(request, dataset_owner, minio_env):
    def prepare(setup, kind):
        return prepare_running_request_external_collection(setup, dataset_owner, minio_env, kind)

    def sensitive(detail):
        values = tuple(minio_env[1].get(key) for key in ("access_key", "secret_key"))
        # Check the original text and up to two layers of URL escaping.
        for depth in range(3):
            if depth:
                if "%" not in detail:
                    break
                detail = unquote(detail)
            for value in values:
                if not value:
                    continue
                if value in detail or json.dumps(value)[1:-1] in detail:
                    return True
                # Match standard and URL-safe Base64, including omitted padding.
                encoded = b64encode(value.encode("utf-8")).decode("ascii")
                if len(encoded) >= 8:
                    encoded = encoded.rstrip("=")
                if encoded in detail or encoded.replace("+", "-").replace("/", "_") in detail:
                    return True
                if len(value) >= 12 and (value[:8] in detail or value[-8:] in detail):
                    return True
                # Require an explicit truncation marker for short fragments.
                if "..." not in detail and "…" not in detail:
                    continue
                marked = detail.replace("…", "...")
                for size in range(4, min(12, len(value))):
                    if re.search(r"(?<!\w)" + re.escape(value[:size]) + r"\.\.\.", marked) or re.search(
                        r"\.\.\." + re.escape(value[-size:]) + r"(?!\w)", marked
                    ):
                        return True
        return False

    @contextmanager
    def protect_logs():
        # The SDK logs before reraising. Limit filtering to this synchronous operation.
        thread = get_ident()

        def redact(record):
            if record.thread == thread and sensitive(logging.Formatter().format(record)):
                record.msg = "External storage diagnostic redacted"
                record.args = ()
                record.exc_info = record.exc_text = record.stack_info = None
            return True

        with ExitStack() as stack:
            for name in ("pymilvus.decorators", "ci_test"):
                logger = logging.getLogger(name)
                logger.addFilter(redact)
                stack.callback(logger.removeFilter, redact)
            yield

    def redact_exception(error):
        pending = [error]
        seen = set()
        while pending:
            current = pending.pop()
            if current is None or id(current) in seen:
                continue
            seen.add(id(current))
            # SDK frames can include the full external schema in pytest --showlocals.
            traceback.clear_frames(current.__traceback__)
            pending.extend((current.__cause__, current.__context__))
            # Keep the SDK exception, status, retry flags and chain for the resource ledger.
            if hasattr(current, "__notes__"):
                current.__notes__ = [
                    "<redacted>" if isinstance(note, str) and sensitive(note) else note for note in current.__notes__
                ]
            # format_exception_only tolerates exceptions with a broken __str__.
            if not sensitive("".join(traceback.format_exception_only(current))):
                continue
            summary = f"{rpc_error_summary(current)}: <redacted>"
            if isinstance(getattr(current, "_message", None), str):
                current._message = summary
            if current.args:
                current.args = tuple(arg if isinstance(arg, (int, float)) else summary for arg in current.args)
            if isinstance(current, OSError):
                if current.strerror:
                    current.strerror = summary
                for field in ("filename", "filename2"):
                    name = getattr(current, field, None)
                    if name and sensitive(str(name)):
                        setattr(current, field, "<redacted>")

    def guard_cleanup(setup):
        cleanup = setup.cleanup
        if cleanup is None:
            return

        def run():
            try:
                with protect_logs():
                    cleanup()
            except Exception as error:
                # Keep the resource ledger and classification from the original callback.
                redact_exception(error)
                raise
            finally:
                # A reconciled Drop may leave only the Parquet cleanup armed.
                if setup.cleanup is not None and setup.cleanup is not run:
                    guard_cleanup(setup)

        setup.cleanup = run

    def build(setup, kind):
        try:
            with protect_logs():
                return prepare(setup, kind)
        except Exception as error:
            redact_exception(error)
            raise
        finally:
            guard_cleanup(setup)

    return cached_dataset(request.addfinalizer, build, request=request)


class TestRunningRequestsExternalCollection:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        ("kind", "transport"),
        [
            pytest.param(
                "Search",
                "python",
                id="search-sdk-management-sdk",
                marks=pytest.mark.xdist_group("running_request_external_search"),
            ),
            pytest.param(
                "Query",
                "python",
                id="query-sdk-management-sdk",
                marks=pytest.mark.xdist_group("running_request_external_query"),
            ),
            pytest.param(
                "Search",
                "rest",
                id="search-sdk-management-rest",
                marks=pytest.mark.xdist_group("running_request_external_search"),
            ),
            pytest.param(
                "Query",
                "rest",
                id="query-rest-management-rest",
                marks=pytest.mark.xdist_group("running_request_external_query"),
            ),
        ],
    )
    def test_cancel_external_dql(
        self,
        running_requests_endpoint,
        kind,
        transport,
        external_dataset,
        management_clients,
        token,
    ):
        app, operator = management_clients
        collection, vectors = external_dataset(kind)
        assert not management_records(operator, collection_name=collection)
        expr = "id >= 0"
        reason = f"external-cancel-{uuid4().hex}"
        headers = rest_auth_headers(token)

        def post(action, payload):
            return read_rest_management(
                running_requests_endpoint, action, payload, headers, observing=(), expected_user=expected_user
            )

        # REST management still uses the SDK for external Search.
        rest_query = transport == "rest" and kind == "Query"
        expected_user = request_user(running_requests_endpoint, token, rest=rest_query)
        database = running_requests_database(running_requests_endpoint)
        target_nq, target_limit = (8192, 1) if kind == "Search" else (0, 16_000)

        def invoke(client, nq, filter_expr=expr, *, trace_id=None, query_limit=target_limit):
            if rest_query:
                response = post_running_requests_rest(
                    running_requests_endpoint,
                    "entities/query",
                    headers=headers,
                    trace_id=trace_id,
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

        def check_search_result(result):
            ((hit,),) = result
            entity = hit.get("entity")
            assert entity is not None and "id" in entity and sdk_int64(entity["id"]) == 0, hit
            distance = search_distance(hit)
            assert distance >= 0 and distance == pytest.approx(0, abs=1e-5), hit
            # Hit["id"] falls back to the projected field. Hit.id reads the actual primary key.
            return sdk_int64(hit.id)

        # Use an interior range so the unfiltered first page cannot satisfy the control.
        control_ids = range(12_000, 16_000)

        def check_query_result(rows):
            decode_id = rest_int64_decoder() if rest_query else sdk_int64
            if rest_query:
                allowed = {"id", "embedding", "__virtual_pk__"}
                assert all(row.keys() <= allowed for row in rows), "Unexpected external Query fields"
            ids = [decode_id(row["id"]) for row in rows]
            assert len(ids) == len(control_ids) and set(ids) == set(control_ids)
            virtual_ids = {decode_id(row["__virtual_pk__"]) for row in rows if "__virtual_pk__" in row}
            assert not virtual_ids or len(virtual_ids) == len(ids), "Missing or duplicate external primary key"
            assert all(key & 0xFFFFFFFF < len(vectors) for key in virtual_ids), "Invalid external row offset"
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
            # A source-ID query and both searches can project the same wrong virtual key.
            # Resolve the key back to the original Parquet row instead.
            with dql_rpc_attempts(operator, search_target=("embedding", "L2")):
                expected_virtual_id = check_search_result(invoke(operator, 1, control_filter))
                assert expected_virtual_id & 0xFFFFFFFF < len(vectors), expected_virtual_id
                (mapping,) = operator.get(
                    collection,
                    ids=[expected_virtual_id],
                    output_fields=["id", "__virtual_pk__", "embedding"],
                    timeout=30,
                )
            assert sdk_int64(mapping["__virtual_pk__"]) == expected_virtual_id, mapping
            assert sdk_int64(mapping["id"]) == 0, mapping
            np.testing.assert_array_equal(mapping["embedding"], vectors[0])
        else:
            with nullcontext() if rest_query else dql_rpc_attempts(operator):
                check_query_result(invoke(operator, 1, control_filter, query_limit=len(control_ids)))

        projection = ("id", "embedding") if kind == "Query" else ("id",)
        with (
            nullcontext()
            if rest_query
            else dql_rpc_attempts(app, expected_fields=projection, search_target=("embedding", "L2")) as attempts,
            RpcPool(max_workers=1) as pool,
        ):
            trace_id = uuid4().hex
            call = pool.submit(invoke, app, target_nq, trace_id=trace_id)
            if transport == "rest":
                deadline = monotonic() + 30
                poll = ListPoll(0.02)
                while monotonic() < deadline:
                    listed = post("list", {"collectionName": collection, "dbName": database})
                    rows = listed["requests"]
                    if rows:
                        assert len(rows) == 1, rows
                        if not rest_query:
                            assert_sdk_peer(running_requests_endpoint, rows[0]["clientAddr"])
                        assert (rows[0]["expr"], rows[0]["type"]) == (expr, kind), rows
                        assert (rows[0]["collectionName"], rows[0]["dbName"]) == (collection, database), rows
                        assert (rows[0]["nq"], rows[0]["topk"]) == (target_nq, target_limit), rows
                        assert rows[0]["traceId"] == trace_id, rows
                        request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
                        break
                    if call.done():
                        call.result()
                        pytest.fail("External request completed before REST List captured it")
                    poll.pause()
                else:
                    pytest.fail("REST List did not capture the external request")
                require_in_flight("External DQL completed before REST Cancel", call)
                canceled = post("cancel", {"requestIds": [request_id], "reason": reason})
                owners = [node for node in canceled["nodeResults"] if node["nodeId"] == owner]
                assert len(owners) == 1, canceled
                assert canceled["notFound"] == canceled["undetermined"] == [], canceled
                (first,) = canceled["canceled"]
                assert_rest_request_progress(rows[0], first)
            else:
                row = wait_for_requests(
                    operator,
                    collection,
                    {expr: call},
                    kind,
                    expected_user=expected_user,
                    expected={expr: (trace_id, target_nq, target_limit)},
                    db_name=database,
                )[expr]
                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                request_id, owner = row.request_id, row.proxy_id
                require_in_flight("External DQL completed before SDK Cancel", call)
                rpc_start = monotonic()
                canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert_sdk_snapshots(canceled.canceled, rpc_start)
                assert_running_request_owner_answer(canceled, owner)
                assert canceled.not_found == canceled.undetermined == [], canceled
                (snapshot,) = canceled.canceled
                assert_request_progress(row, snapshot)

            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert_sdk_error(error.value, 3002, reason)

            if attempts is not None:
                assert sum(attempts.values()) == 1, f"Canceled external {kind} must use one RPC: {attempts}"

        remaining = management_records(operator, expected_owners={owner}, collection_name=collection)
        assert not remaining, remaining
        with (
            nullcontext()
            if rest_query
            else dql_rpc_attempts(operator, search_target=("embedding", "L2")) as control_attempts
        ):
            if kind == "Search":
                assert check_search_result(invoke(operator, 1, control_filter)) == expected_virtual_id
            else:
                check_query_result(invoke(operator, 1, control_filter, query_limit=len(control_ids)))
            if control_attempts is not None:
                assert sum(control_attempts.values()) == 1, (
                    f"Control external {kind} must use one RPC: {control_attempts}"
                )


def assert_bm25_matches(probes, *results, partitioned, decode_id=sdk_int64):
    # IDF and average length use the entire collection, before the ID filter.
    # Both common terms occur once in every row. Only even IDs contain "search".
    rows = INDEXED_BM25_ROWS
    common_idf = log1p(0.5 / (rows + 0.5))
    search_idf = log1p(1.0)  # Document frequency is exactly half the corpus.
    k1, b, avg_length = 1.2, 0.75, 2.5

    def score(idf_sum, length):
        return idf_sum * (k1 + 1) / (1 + k1 * (1 - b + b * length / avg_length))

    expected = {
        "request cancellation": (1, score(2 * common_idf, 2)),
        "request cancellation search": (0, score(2 * common_idf + search_idf, 3)),
    }
    # The winning documents are tied. Check each result independently, allowing
    # any distinct eligible IDs and float32 rounding even for tiny common-term scores.
    for groups in results:
        for slot, (text, hits) in enumerate(zip(probes, groups, strict=True)):
            parity, want = expected[text]
            ids, scores = assert_search_group(hits, rows, decode_id=decode_id, descending=True)
            for pk, actual in zip(ids, scores):
                assert pk % 2 == parity, (slot, text, pk)
                assert not partitioned or pk % 4 >= 2, (slot, text, pk)
                assert isclose(actual, want, rel_tol=1e-6), (slot, text, pk, actual, want)


def assert_completed_indexed_search(path, vectors, outcome, transport):
    if transport == "rest":
        data = outcome["data"]
        groups = (data[start : start + TOPK] for start in range(0, len(data), TOPK))
        decode_id = rest_int64_decoder()
    else:
        groups = outcome
        decode_id = sdk_int64
    if path == "bm25":
        assert_bm25_matches(vectors, groups, partitioned=False, decode_id=decode_id)
    elif path == "binary":
        assert_binary_topk(vectors, groups, partitioned=False, decode_id=decode_id)
    elif path == "sparse":
        assert_sparse_topk(vectors, list(groups), partitioned=False, decode_id=decode_id)
    else:
        assert path == "ivf"
        assert_completed_search(vectors, groups, path=path, row_count=INDEXED_ROWS, decode_id=decode_id)


def assert_binary_topk(probes, *results, partitioned, decode_id=sdk_int64):
    # The 128-bit vectors fit in two words. Score one probe at a time to bound memory.
    stored = np.random.default_rng(13).integers(0, 256, (INDEXED_ROWS, 16), dtype=np.uint8).view(np.uint64)
    eligible = stored[np.arange(INDEXED_ROWS) % 4 >= 2] if partitioned else stored
    for slot, (probe, *pages) in enumerate(zip(probes, *results, strict=True)):
        words = np.frombuffer(probe, dtype=np.uint64)
        distances = np.bitwise_count(eligible[:, 0] ^ words[0]) + np.bitwise_count(eligible[:, 1] ^ words[1])
        distances.partition(TOPK - 1)
        expected = np.sort(distances[:TOPK])
        for hits in pages:
            ids, scores = assert_search_group(hits, INDEXED_ROWS, decode_id=decode_id)
            assert not partitioned or all(pk % 4 >= 2 for pk in ids), (slot, ids)
            # Different IDs are valid at a tied cutoff. Check both the ID/score pairs and the full TopK.
            actual = np.bitwise_count(stored[ids] ^ words).sum(axis=1)
            np.testing.assert_array_equal(actual, expected, err_msg=f"binary slot {slot}")
            np.testing.assert_array_equal(scores, expected, err_msg=f"binary slot {slot}")


def sparse_index_data():
    # Match the fixture's batch draws. Every stored vector has weight 1 at dimension 0 and one random weight.
    rng = np.random.default_rng(13)
    dims = np.empty(INDEXED_ROWS, dtype=np.uint8)
    weights = np.empty(INDEXED_ROWS, dtype=np.float32)
    for first in range(0, INDEXED_ROWS, 5000):
        size = min(5000, INDEXED_ROWS - first)
        dims[first : first + size] = rng.integers(1, 64, size)
        weights[first : first + size] = rng.random(size)
    # Sparse IP postings store FP16 weights. Query weights stay in FP32.
    return dims, weights.astype(np.float16).astype(np.float32)


def assert_sparse_topk(probes, *results, partitioned, decode_id=sdk_int64):
    dims, weights = sparse_index_data()
    eligible = np.arange(INDEXED_ROWS)
    if partitioned:
        eligible = eligible[eligible % 4 >= 2]
    # Each row has the same dimension-0 contribution and one other nonnegative term.
    # Within each dimension only the TOPK largest weights can affect the global TopK scores.
    candidates = []
    for dim in range(1, 64):
        group = weights[eligible[dims[eligible] == dim]]
        candidates.append(np.partition(group, -TOPK)[-TOPK:])
    candidates = np.asarray(candidates)
    assert all(len(result) == len(probes) for result in results)
    for start in range(0, len(probes), 256):
        batch = slice(start, start + 256)
        values = np.asarray([[probe[i] for i in range(64)] for probe in probes[batch]], dtype=np.float32)
        assert np.all(values >= 0)
        scores = (values[:, 1:, None] * candidates).reshape(len(values), -1)
        scores += values[:, :1]
        scores.partition(-TOPK, axis=1)
        expected = np.sort(scores[:, -TOPK:])[:, ::-1]
        for result in results:
            pairs = [
                assert_search_group(hits, INDEXED_ROWS, decode_id=decode_id, descending=True) for hits in result[batch]
            ]
            keys, actual = zip(*pairs)
            ids = np.asarray(keys)
            assert not partitioned or np.all(ids % 4 >= 2), start
            by_id = values[:, :1] + weights[ids] * np.take_along_axis(values, dims[ids], axis=1)
            assert_sparse_scores(actual, by_id, expected, start=start)


INDEXED_SEARCH_METRICS = {"binary": "HAMMING", "sparse": "IP", "bm25": "BM25", "ivf": "L2"}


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
    def test_cancel_search_on_specialized_index(self, indexed_search, running_requests_endpoint, token):
        database = running_requests_database(running_requests_endpoint)
        path, collection, app, operator, vectors, search = indexed_search
        search_target = ("vector", INDEXED_SEARCH_METRICS[path])
        # Each partition retains both even- and odd-ID BM25 text samples.
        target_expr, control_expr = "id % 4 < 2", "id % 4 >= 2"
        reason = f"indexed-cancel-{uuid4().hex}"
        queries = {target_expr: vectors, control_expr: vectors[:4096]}
        with dql_rpc_attempts(app, search_target=search_target):
            baseline = search(app, queries[control_expr], filter_expr=control_expr)
        probes = queries[control_expr]
        assert len(baseline) == len(probes)
        first_scores = [hit["distance"] for hit in baseline[0]]
        assert any([hit["distance"] for hit in hits] != first_scores for hits in baseline[1:]), path
        traces = {expr: uuid4().hex for expr in queries}
        start = Barrier(2)

        def invoke(expr):
            start.wait(timeout=10)
            return search(app, queries[expr], filter_expr=expr, client_request_id=traces[expr])

        with dql_rpc_attempts(app, search_target=search_target) as attempts, RpcPool(max_workers=2) as pool:
            calls = {expr: pool.submit(invoke, expr) for expr in (target_expr, control_expr)}
            expected = {expr: (traces[expr], len(queries[expr]), TOPK) for expr in calls}
            rows = wait_for_requests(
                operator,
                collection,
                calls,
                expected_user=request_user(running_requests_endpoint, token),
                expected=expected,
                db_name=database,
            )
            target, control = rows[target_expr], rows[control_expr]
            for row in (target, control):
                assert_sdk_peer(running_requests_endpoint, row.client_addr)
            assert target.user == control.user, (target, control)
            assert target.request_id != control.request_id

            require_in_flight("Both indexed searches must overlap before Cancel", *calls.values())

            rpc_start = monotonic()
            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            assert_sdk_snapshots(canceled.canceled, rpc_start, previous=rows.values())
            assert_running_request_owner_answer(canceled, target.proxy_id)
            assert canceled.not_found == canceled.undetermined == [], canceled
            (snapshot,) = canceled.canceled
            assert_request_progress(target, snapshot)
            with pytest.raises(MilvusException) as error:
                calls[target_expr].result(timeout=60)
            assert_sdk_error(error.value, 3002, reason)
            control_hits = calls[control_expr].result(timeout=90)
            assert attempts == dict.fromkeys(calls, 1), attempts
            # Compute the independent expectations once, outside the cancellation window.
            if path == "binary":
                assert_binary_topk(probes, baseline, control_hits, partitioned=True)
            elif path == "bm25":
                assert_bm25_matches(probes, baseline, control_hits, partitioned=True)
            else:
                assert path == "sparse"
                assert_sparse_topk(probes, baseline, control_hits, partitioned=True)
                assert_ranked_control(
                    control_hits,
                    baseline,
                    probes,
                    descending=True,
                    eligible=lambda pk: 0 <= pk < INDEXED_ROWS and pk % 4 >= 2,
                )

        assert not management_records(
            operator, collection_name=collection, db_name=database, expected_owners={target.proxy_id, control.proxy_id}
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
        path, collection, app, _, vectors, search = indexed_search
        search_target = ("vector", INDEXED_SEARCH_METRICS[path])
        nlist = INDEXED_IVF_NLIST if path == "ivf" else None
        expected_user = request_user(running_requests_endpoint, token, rest=query_transport == "rest")
        uri = running_requests_endpoint
        database = running_requests_database(uri)
        expr = "id >= 0"

        def rest_search(data, *, trace_id=None):
            if path == "binary":
                data = [b64encode(value).decode("ascii") for value in data]
            response = post_running_requests_rest(
                uri,
                "entities/search",
                trace_id=trace_id,
                headers=rest_auth_headers(token),
                json={
                    "collectionName": collection,
                    "annsField": "vector",
                    "data": data,
                    "filter": expr,
                    "limit": TOPK,
                    "searchParams": {"params": {"nprobe": nlist} if nlist else {}},
                },
                timeout=DQL_TIMEOUT,
            )
            response.raise_for_status()
            return response.json()

        request_users = {}
        task_owners = {}
        missed_reasons = []

        def try_cancel(pool, attempts):
            trace_id = uuid4().hex
            reason = f"rest-indexed-cancel-{uuid4().hex}"
            call, response_deadline = (
                pool.submit_dql(rest_search, vectors, trace_id=trace_id)
                if query_transport == "rest"
                else pool.submit_dql(search, app, vectors, filter_expr=expr, client_request_id=trace_id)
            )

            def assert_removed(owners):
                remaining = rest_management_records(
                    uri,
                    token,
                    collection,
                    database,
                    expected_user=expected_user,
                    expected_owners=owners,
                    task_owners=task_owners,
                )
                assert not remaining, remaining

            def require_normal_completion():
                outcome = call.result(timeout=max(0, response_deadline - monotonic()))
                if query_transport == "rest":
                    assert_rest_code(outcome)
                    topks = outcome["topks"]
                    assert isinstance(topks, list) and len(topks) == len(vectors)
                    assert all(type(k) is int and k == TOPK for k in topks)
                    assert isinstance(outcome["data"], list) and len(outcome["data"]) == len(vectors) * TOPK
                else:
                    assert attempts == {expr: 1}, attempts
                    assert len(outcome) == len(vectors)
                assert_completed_indexed_search(path, vectors, outcome, query_transport)

            def read(**options):
                return rest_management_records(
                    uri, token, collection, database, expected_user=expected_user, task_owners=task_owners, **options
                )

            rows = []
            disappeared = False
            deadline = monotonic() + 30
            poll = ListPoll(0.02)
            while monotonic() < deadline:
                rows, disappeared = initial_dql_rows(read, rest=True)
                if rows:
                    assert len(rows) == 1, rows
                    if query_transport == "python":
                        assert_sdk_peer(uri, rows[0]["address"])
                    assert rows[0]["state"] in ("Queued", "Running"), rows
                    assert (rows[0]["expr"], rows[0]["kind"]) == (expr, "Search"), rows
                    assert rows[0]["trace"] == trace_id, rows
                    assert (rows[0]["nq"], rows[0]["topk"]) == (len(vectors), TOPK), rows
                    request_id = rows[0]["id"]
                    record_request_attempt(request_users, request_id, rows[0]["user"])
                    owning_proxy_id = rows[0]["proxy"]
                    break
                if call.done():
                    break
                poll.pause()

            if disappeared or call.done():
                assert_removed({owning_proxy_id} if rows else set())
                require_normal_completion()
                return False
            assert rows, "REST List did not capture indexed Search"
            canceled = rest_management_call(
                uri,
                token,
                "cancel",
                expected_user=expected_user,
                ids=[request_id],
                reason=reason,
                task_owners=task_owners,
            )
            assert owning_proxy_id in canceled["nodes"], canceled
            if canceled["not_found"] == [request_id] and canceled["rows"] == canceled["undetermined"] == []:
                # Check before waiting for a response in transit. A live miss must never be retried.
                assert_removed({owning_proxy_id})
                require_normal_completion()
                missed_reasons.append(reason)
                return False
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            (snapshot,) = canceled["rows"]
            assert_management_progress(rows[0], snapshot)
            if query_transport == "rest":
                outcome = call.result(timeout=95)
                assert_rest_canceled(outcome, reason)
                message = outcome["message"]
            else:
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=95)
                assert_sdk_error(error.value, 3002, reason)
                message = error.value.message
                assert attempts == {expr: 1}, f"Canceled indexed Search must use one RPC: {attempts}"
            for missed_reason in missed_reasons:
                assert missed_reason not in message
            assert_removed({owning_proxy_id})
            return True

        with dql_rpc_attempts(app, expected_nprobe=nlist, search_target=search_target):
            baseline = search(app, vectors[:1], filter_expr=expr)
        for _ in range(2):
            with (
                nullcontext()
                if query_transport == "rest"
                else dql_rpc_attempts(app, expected_nprobe=nlist, search_target=search_target) as attempts,
                RpcPool(max_workers=1) as pool,
            ):
                if try_cancel(pool, attempts):
                    break
        else:
            pytest.fail("Indexed Search completed normally before REST Cancel on both attempts")
        if query_transport == "rest":
            result = rest_search(vectors[:1])
            assert_rest_code(result)
            assert result["topks"] == [TOPK] and type(result["topks"][0]) is int, result
            assert all(
                hit.keys() == {"id", "distance"} and type(hit["distance"]) in (int, float) for hit in result["data"]
            ), result
            decode_id = rest_int64_decoder()
            actual = [[{"id": decode_id(hit["id"]), "distance": hit["distance"]} for hit in result["data"]]]
        else:
            with dql_rpc_attempts(app, expected_nprobe=nlist, search_target=search_target) as control_attempts:
                actual = search(app, vectors[:1], filter_expr=expr)
                assert control_attempts == {expr: 1}, f"Indexed control Search must use one RPC: {control_attempts}"
        if path == "bm25":
            assert_bm25_matches(vectors[:1], baseline, actual, partitioned=False)
            return
        if path == "binary":
            assert_binary_topk(vectors[:1], baseline, actual, partitioned=False)
            return

        # A baseline and a recovery search can both omit the same better candidates.
        probe = vectors[0]
        if path == "sparse":
            dims, weights = sparse_index_data()
            values = np.asarray([probe[i] for i in range(64)], dtype=np.float32)
            scores = values[0] + weights * values[dims]
        else:
            assert path == "ivf"
            scores = ivf_distances(probe, seed=13, row_count=INDEXED_ROWS, rounded=True)
        for (hits,) in (baseline, actual):
            assert_exact_topk(hits, scores, descending=path == "sparse")
        assert_ranked_control(
            actual,
            baseline,
            vectors[:1],
            descending=path == "sparse",
            eligible=lambda pk: 0 <= pk < INDEXED_ROWS,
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


def assert_search_iterator_page(actual, actual_ids, expected, batch_size, oracle, *, previous_ids=(), lower_bound=0.0):
    offset = len(previous_ids)
    by_id, ranked = oracle
    row_count = len(by_id)
    expected_ids = iterator_page_ids(expected, "Search", batch_size, row_count)
    distances = list(actual.distances())
    expected_distances = list(expected.distances())
    assert len(distances) == len(expected_distances) == batch_size
    assert distances[0] >= lower_bound, (distances[0], lower_bound)
    assert set(actual_ids) == set(expected_ids)
    page_ranks = ranked[offset : offset + batch_size]
    for ids, scores in ((actual_ids, distances), (expected_ids, expected_distances)):
        assert np.isfinite(scores).all(), "Non-finite L2 distance in iterator page"
        assert all(left <= right for left, right in zip(scores, scores[1:])), "L2 page is out of order"
        reconstructed = by_id[ids]
        np.testing.assert_allclose(scores, reconstructed, rtol=1e-5, atol=1e-5)
        np.testing.assert_allclose(scores, page_ranks, rtol=1e-5, atol=1e-5)
        assert l2_ranks_ordered(reconstructed), "Iterator L2 rank inversion"
        assert np.all(np.abs(reconstructed - page_ranks) <= l2_rank_slack(page_ranks)), "Iterator L2 rank mismatch"
    # A shared omission can shift a dense run of scores by one rank within tolerance.
    # Every row clearly closer than the cutoff must occur in the pages read so far.
    unseen = np.ones(row_count, dtype=bool)
    unseen[list(previous_ids)] = False
    unseen[actual_ids] = False
    nearest_unseen = by_id[unseen].min(initial=np.inf)
    cutoff = by_id[actual_ids].max()
    assert nearest_unseen >= cutoff - l2_rank_slack(cutoff), (nearest_unseen, cutoff)
    assert dict(zip(actual_ids, distances)) == pytest.approx(dict(zip(expected_ids, expected_distances)))
    return distances[-1]


def assert_query_iterator_page(page, ids, start, batch_size, inserted_vectors):
    assert ids == list(range(start, start + batch_size))
    np.testing.assert_array_equal([row["vector"] for row in page], inserted_vectors[start : start + batch_size])


@pytest.fixture(scope="class")
def iterator_dataset(request):
    track_dataset_fixture(request)
    endpoint, token = connection_arguments(request.config)
    collection = CleanupFailures.new_dataset_collection(request, "iterator")
    row_count = 40_000
    inserted_vectors = np.empty((row_count, DIM), dtype=np.float32)

    def capture_vectors(batch):
        for row in batch:
            inserted_vectors[row["id"]] = row["vector"]

    with ExitStack() as resources:
        owner = MilvusClient(uri=endpoint, token=token, dedicated=True)
        resources.enter_context(cleanup_on_exit(owner.close))
        vectors = resources.enter_context(
            search_collection(owner, collection, rows=row_count, on_insert=capture_vectors)
        )
        yield collection, vectors, row_count, inserted_vectors


@pytest.mark.xdist_group("running_request_iterator")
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
        expected_user = request_user(running_requests_endpoint, token)
        assert not management_records(operator, collection_name=collection)
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"

        database = running_requests_database(running_requests_endpoint)
        batch_size = 12_288 if kind == "Search" else 16_384
        # next() sends one page, after the synchronous one-row initialization probe.
        expected_metadata = (1 if kind == "Search" else 0, batch_size)
        collection_ids = set()
        if kind == "Search":
            by_id = flat_l2_distances(inserted_vectors, vectors[0])
            oracle = (by_id, np.sort(by_id))

        def check_page_shape(response, size):
            # The SDK can discard extra Search groups or cache surplus Query rows.
            if kind == "Search":
                result = response.results
                groups = result.num_queries, len(result.topks)
                assert groups == (1, 1), groups
                assert result.topks[0] == size, (result.topks[0], size)
                counts = len(result.ids.int_id.data), len(result.scores)
                assert counts == (size, size), (counts, size)
            else:
                names = [field.field_name for field in response.fields_data]
                # The one-row snapshot probe does not request the vector.
                expected = ["id"] if size == 1 else ["id", "vector"]
                assert sorted(names) == expected, names
                for field in response.fields_data:
                    # Neither column is nullable. The iterator can cache a trailing
                    # NULL row even when the physical payload has exactly size rows.
                    valid = field.valid_data or field.scalars.valid_data or field.vectors.valid_data
                    if valid:
                        assert len(valid) == size and all(valid), (field.field_name, len(valid), size)
                    if field.field_name == "id":
                        count = len(field.scalars.long_data.data)
                        assert count == size, (field.field_name, count, size)
                    elif field.field_name == "vector":
                        count = len(field.vectors.float_vector.data)
                        assert count == size * DIM, (field.field_name, count, size * DIM)

        @contextmanager
        def observe_page(client, trace, snapshot, *, previous=None):
            # List describes ordinary DQL and iterator pages alike. Check the actual page RPC.
            stub = client._get_connection()._stub
            size = batch_size if snapshot else 1
            page = {}
            with dql_rpc_attempts(client, iterator=True) as attempts, monkeypatch.context() as patch:
                send = getattr(stub, kind)

                def checked_send(request, *args, **kwargs):
                    metadata = kwargs["metadata"]
                    # The Proxy also accepts the underscore spelling and gives it precedence.
                    assert {v for k, v in metadata if k in ("client-request-id", "client_request_id")} == {trace}
                    assert {v or "default" for k, v in metadata if k == "dbname"} == {database}
                    assert request.collection_name == collection
                    query = kind == "Query"
                    # A canceled page has no result columns to verify. The snapshot probe requests none.
                    expected_fields = ["id", "vector"] if query and snapshot else []
                    assert sorted(request.output_fields) == expected_fields, request.output_fields
                    pairs = request.query_params if query else request.search_params
                    params = {pair.key: pair.value for pair in pairs}
                    # The Proxy reads the first value. A later duplicate must not mask it.
                    assert all(params[p.key] == p.value for p in pairs), "Conflicting iterator parameters"
                    assert params.get("iterator") == "True", params
                    # The Proxy parses these numbers with base zero, so a leading zero can change their value.
                    assert params["limit" if query else "topk"] == str(size), params
                    assert params.get("offset", "0") == "0", params
                    page.update(collection_id=int(params["collection_id"]), timestamp=request.guarantee_timestamp)
                    assert params["collection_id"] == str(page["collection_id"]), params
                    assert page["collection_id"] > 0 and page["timestamp"] == snapshot, page
                    collection_ids.add(page["collection_id"])
                    assert len(collection_ids) == 1, collection_ids
                    if query:
                        expected_expr = expr if previous is None else f"id > {previous['last_id']} and ({expr})"
                        assert request.expr == expected_expr, request.expr
                    else:
                        assert request.dsl == expr and request.nq == 1
                        assert params.get("search_iter_v2") == "True", params
                        assert params["search_iter_batch_size"] == str(size), params
                        if previous is None:
                            assert (
                                not {"search_iter_id", "search_iter_cursor", "search_iter_last_bound"} & params.keys()
                            )
                        else:
                            assert params["search_iter_id"] == previous["token"]
                            assert params["search_iter_cursor"] == previous["cursor"]
                            assert float(params["search_iter_last_bound"]) == previous["bound"]
                    response = send(request, *args, **kwargs)
                    # Let the SDK report the original error before checking page metadata.
                    if response.status.code or response.status.error_code:
                        return response
                    check_page_shape(response, size)
                    if snapshot:
                        assert response.session_ts in (0, snapshot), (response.session_ts, snapshot)
                    else:
                        # The SDK discards the one-row probe after pinning its snapshot.
                        assert response.session_ts > 0, response.session_ts
                        page["session"] = response.session_ts
                        if query:
                            # The zero-offset probe uses the same PK order and full-range filter as page one.
                            pk = response.fields_data[0].scalars.long_data.data[0]
                            assert pk == 0, pk
                        else:
                            pk = response.results.ids.int_id.data[0]
                            assert 0 <= pk < row_count, pk
                            nearest = oracle[1][0]
                            assert by_id[pk] <= nearest + l2_rank_slack(nearest), pk
                            assert response.results.scores[0] == pytest.approx(by_id[pk], rel=1e-5, abs=1e-5)
                    if not query:
                        info = response.results.search_iterator_v2_results
                        assert info.token and info.cursor
                        assert response.results.scores and info.last_bound == response.results.scores[-1]
                        if previous is not None:
                            assert info.token == previous["token"]
                            assert info.cursor != previous["cursor"]
                        page.update(token=info.token, cursor=info.cursor, bound=info.last_bound)
                    return response

                patch.setattr(stub, kind, checked_send)
                yield page, attempts
                assert page and sum(attempts.values()) == 1, (kind, attempts)

        with ExitStack() as resources:

            def create_iterator(client, client_request_id):
                if kind == "Search":
                    return client.search_iterator(
                        collection,
                        data=vectors[:1].tolist(),
                        anns_field="vector",
                        batch_size=batch_size,
                        client_request_id=client_request_id,
                        limit=3 * batch_size,
                        filter=expr,
                        search_params={"metric_type": "L2"},
                        timeout=DQL_TIMEOUT,
                    )
                return client.query_iterator(
                    collection,
                    batch_size=batch_size,
                    client_request_id=client_request_id,
                    limit=3 * batch_size,
                    filter=expr,
                    output_fields=["id", "vector"],
                    timeout=DQL_TIMEOUT,
                )

            def iterator(stack, client):
                # PyMilvus falls back to a client timestamp when the one-row
                # probe returns zero. Check the server snapshot before paging.
                trace = uuid4().hex
                with observe_page(client, trace, 0) as (probe, _):
                    it = create_iterator(client, trace)
                    stack.enter_context(cleanup_on_exit(it.close))
                return it, trace, probe["session"]

            reference, control_trace, control_session = iterator(resources, operator)

            with observe_page(operator, control_trace, control_session) as (first_page, _):
                first = reference.next()
            first_ids = iterator_page_ids(first, kind, batch_size, row_count)
            if kind == "Search":
                with ExitStack() as baseline_resources:
                    baseline, baseline_trace, baseline_session = iterator(baseline_resources, operator)
                    with observe_page(operator, baseline_trace, baseline_session) as (baseline_page, _):
                        baseline_first = baseline.next()
                    with observe_page(operator, baseline_trace, baseline_session, previous=baseline_page):
                        baseline_next = baseline.next()

                first_page_max = assert_search_iterator_page(first, first_ids, baseline_first, batch_size, oracle)
            else:
                first_page["last_id"] = first_ids[-1]
                assert_query_iterator_page(first, first_ids, 0, batch_size, inserted_vectors)
            del first  # Only IDs and the independent search baseline are needed below.

            request_users = {}
            task_owners = {}
            missed_reasons = []

            def cancel_page(target, trace_id, target_page, attempts, pool):
                def records(expected_owners=(), *, initial_list=False):
                    if transport == "rest":
                        return rest_management_records(
                            running_requests_endpoint,
                            token,
                            collection,
                            database,
                            expected_user=expected_user,
                            expected_owners=expected_owners,
                            task_owners=task_owners,
                            initial_list=initial_list,
                        )
                    return management_records(
                        operator,
                        collection_name=collection,
                        db_name=database,
                        expected_owners=expected_owners,
                        owners=task_owners,
                        initial_list=initial_list,
                    )

                call, response_deadline = pool.submit_dql(target.next)
                deadline = monotonic() + 30
                owner = None
                poll = ListPoll(0.005)
                while monotonic() < deadline:
                    rows, disappeared = initial_dql_rows(records, rest=transport == "rest")
                    if rows:
                        (row,) = rows
                        if transport == "rest":
                            assert row["state"] in {"Queued", "Running"}, row
                            assert (row["expr"], row["kind"], row["trace"]) == (expr, kind, trace_id), row
                            assert (row["nq"], row["topk"]) == expected_metadata, row
                            owner, request_id, user = row["proxy"], row["id"], row["user"]
                            assert_sdk_peer(running_requests_endpoint, row["address"])
                        else:
                            checked_live_requests(
                                rows,
                                collection,
                                kind,
                                {expr: (trace_id, *expected_metadata)},
                                database,
                                expected_user,
                                {},
                                registered_then_gone=disappeared,
                            )
                            owner, request_id, user = row.proxy_id, row.request_id, row.user
                            assert_sdk_peer(running_requests_endpoint, row.client_addr)
                        record_request_attempt(request_users, request_id, user)
                        break
                    if call.done():
                        break
                    poll.pause()
                else:
                    pytest.fail(f"{transport} List did not capture iterator request within 30 seconds")

                def completed_page():
                    # A missing live ID is a failure even if the response arrives shortly afterwards.
                    assert not records({owner} if owner is not None else ()), "Iterator page still registered"
                    page = call.result(timeout=max(0, response_deadline - monotonic()))
                    ids = iterator_page_ids(page, kind, batch_size, row_count)
                    if kind == "Search":
                        assert_search_iterator_page(page, ids, baseline_first, batch_size, oracle)
                    else:
                        assert_query_iterator_page(page, ids, 0, batch_size, inserted_vectors)
                    return False

                if call.done() and call.exception() is not None:
                    call.result()
                assert attempts == {expr: 1}, attempts
                assert target_page["collection_id"] == first_page["collection_id"]
                if disappeared or call.done():
                    return completed_page()
                assert owner is not None
                reason = f"iterator-batch-{trace_id}"
                if transport == "rest":
                    result = rest_management_call(
                        running_requests_endpoint,
                        token,
                        "cancel",
                        expected_user=expected_user,
                        ids=[request_id],
                        reason=reason,
                        task_owners=task_owners,
                    )
                    assert owner in result["nodes"], result
                    assert not result["undetermined"], result
                    if not result["rows"]:
                        assert result["not_found"] == [request_id], result
                        missed_reasons.append(reason)
                        return completed_page()
                    assert not result["not_found"], result
                    (snapshot,) = result["rows"]
                    assert_management_progress(row, snapshot)
                else:
                    rpc_start = monotonic()
                    canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
                    assert_sdk_snapshots(canceled.canceled, rpc_start, owners=task_owners)
                    assert_running_request_owner_answer(canceled, owner)
                    if not canceled.canceled:
                        assert_complete_cancel_nodes(canceled, {owner})
                        assert canceled.not_found == [request_id] and canceled.undetermined == [], canceled
                        missed_reasons.append(reason)
                        return completed_page()
                    assert canceled.not_found == canceled.undetermined == [], canceled
                    (snapshot,) = canceled.canceled
                    assert_request_progress(row, snapshot)
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert_sdk_error(error.value, 3002, reason)
                for missed_reason in missed_reasons:
                    assert missed_reason not in error.value.message
                assert not management_records(
                    operator, expected_owners={owner}, owners=task_owners, collection_name=collection
                )
                return True

            for _ in range(2):
                with ExitStack() as attempt:
                    target, trace_id, target_session = iterator(attempt, app)
                    with (
                        observe_page(app, trace_id, target_session) as (target_page, attempts),
                        RpcPool(max_workers=1) as pool,
                    ):
                        if cancel_page(target, trace_id, target_page, attempts, pool):
                            break
            else:
                pytest.fail(f"{kind} iterator completed normally before cancellation on both attempts")
            with observe_page(operator, control_trace, control_session, previous=first_page):
                following = reference.next()
            following_ids = iterator_page_ids(following, kind, batch_size, row_count)
            assert set(first_ids).isdisjoint(following_ids)
            if kind == "Search":
                assert_search_iterator_page(
                    following,
                    following_ids,
                    baseline_next,
                    batch_size,
                    oracle,
                    previous_ids=first_ids,
                    lower_bound=first_page_max,
                )
            else:
                assert_query_iterator_page(following, following_ids, batch_size, batch_size, inserted_vectors)

        assert not management_records(operator, collection_name=collection)


@pytest.fixture(scope="class")
def readonly_schema_dataset(request, dataset_owner):
    # Both transports reuse the same completed build and rollback state for each variant.
    datasets = {}

    def prepare(variant, build):
        if variant not in datasets:
            datasets[variant] = cached_dataset(request.addfinalizer, build, request=request)
        return datasets[variant](variant)

    return prepare


class TestRunningRequestsSchema:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "variant",
        [
            pytest.param("mmap", marks=pytest.mark.xdist_group("running_request_schema_mmap")),
            pytest.param("nullable", marks=pytest.mark.xdist_group("running_request_schema_nullable")),
            pytest.param("add-field", marks=pytest.mark.xdist_group("running_request_schema_add_field")),
        ],
    )
    @pytest.mark.parametrize("transport", ["python", "rest"])
    def test_cancel_search_on_evolved_or_mapped_schema(
        self,
        running_requests_endpoint,
        variant,
        transport,
        management_clients,
        dataset_owner,
        readonly_schema_dataset,
        token,
    ):
        app, operator = management_clients
        sdk_search = transport == "python"
        expected_user = request_user(running_requests_endpoint, token, rest=not sdk_search)

        def build(setup, variant):
            assert variant in {"mmap", "nullable", "add-field"}
            # Insert and flush the original rows before evolving the schema.
            collection, vectors = prepare_running_request_schema_collection(setup, dataset_owner, variant)
            explicit_vector = None
            if variant == "add-field":
                field = dataset_owner.create_field_schema("extra", DataType.INT64, nullable=True, default_value=7)
                ddl_once(dataset_owner, "add_collection_field", collection, timeout=60, field_schema=field)
                explicit_vector = np.full(vectors.shape[1], 8, dtype=np.float32)
                insert_checked_batch(
                    dataset_owner, collection, [{"id": len(vectors), "vector": explicit_vector.tolist(), "extra": 9}]
                )
                dataset_owner.flush(collection, timeout=60)
            load_running_request_schema_collection(dataset_owner, collection, variant)
            if variant == "add-field":
                with dql_rpc_attempts(dataset_owner):
                    (count,) = dataset_owner.query(
                        collection, filter="", output_fields=["count(*)"], consistency_level="Strong", timeout=30
                    )
                assert sdk_int64(count["count(*)"]) == len(vectors) + 1, (collection, count)
            return collection, vectors, explicit_vector

        collection, vectors, explicit_vector = readonly_schema_dataset(variant, build)
        assert not management_records(operator, collection_name=collection)
        explicit_expr = "extra == 9"
        expr = f"id >= -{int(uuid4().hex[:7], 16)}"
        if variant == "nullable":
            expr += " and extra is null"
        database = running_requests_database(running_requests_endpoint)
        fields = ["extra"] if variant != "mmap" else []
        reason = f"schema-cancel-{uuid4().hex}"
        headers = rest_auth_headers(token)

        def post(path, payload, timeout=10, *, trace_id=None):
            response = post_running_requests_rest(
                running_requests_endpoint, path, headers=headers, json=payload, timeout=timeout, trace_id=trace_id
            )
            response.raise_for_status()
            return response.json()

        def manage(action, payload):
            return read_rest_management(
                running_requests_endpoint, action, payload, headers, observing=(), expected_user=expected_user
            )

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

        def search(client, data, filter_expr=expr, *, trace_id=None):
            if sdk_search:
                return client.search(
                    collection,
                    data,
                    anns_field="vector",
                    filter=filter_expr,
                    client_request_id=trace_id,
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
                trace_id=trace_id,
            )

        def check_hit(result, expected_pk, distance, *, tolerance=distance_tolerance):
            if sdk_search:
                assert len(result) == len(result[0]) == 1, result
                hit = result[0][0]
                entity = hit.get("entity", {})
            else:
                assert_rest_code(result)
                assert len(result["data"]) == 1, result
                assert result["topks"] == [1] and type(result["topks"][0]) is int, result
                hit = entity = result["data"][0]
                assert hit.keys() == {"id", "distance", *fields}, hit.keys()
                assert type(hit["distance"]) in (int, float), hit
            pk = hit["id"]
            assert (type(pk) is int and pk == expected_pk) or (
                not sdk_search and type(pk) is str and pk == str(expected_pk)
            ), hit
            actual = search_distance(hit)
            assert actual >= 0 and actual == pytest.approx(distance, abs=tolerance), hit
            return entity

        def check_control():
            entity = check_hit(search(operator, probe[None, :]), expected_id, expected_distance)
            if variant == "nullable":
                assert entity["extra"] is None
            if variant == "add-field":
                difference = probe.astype(np.float64) - explicit_vector
                distance = np.dot(difference, difference)
                assert distance > 0
                explicit = check_hit(
                    search(operator, probe[None, :], explicit_expr), len(vectors), distance, tolerance=1e-2
                )
                for row, expected in ((entity, 7), (explicit, 9)):
                    wire_type = int if sdk_search else type(row["id"])
                    value = row["extra"]
                    assert type(value) is wire_type and value == wire_type(expected), row

        with dql_rpc_attempts(operator) if sdk_search else nullcontext():
            check_control()
        with (
            dql_rpc_attempts(app, expected_fields=tuple(fields)) if sdk_search else nullcontext() as attempts,
            RpcPool(max_workers=1) as pool,
        ):
            target_vectors = vectors[:8192] if sdk_search else vectors[:6144]
            trace_id = uuid4().hex
            call = pool.submit(search, app, target_vectors, trace_id=trace_id)
            if sdk_search:
                row = wait_for_requests(
                    operator,
                    collection,
                    {expr: call},
                    expected_user=expected_user,
                    expected={expr: (trace_id, len(target_vectors), 1)},
                    db_name=database,
                )[expr]
                assert_sdk_peer(running_requests_endpoint, row.client_addr)
                request_id, owner = row.request_id, row.proxy_id
                require_in_flight("Search completed before SDK Cancel", call)
                rpc_start = monotonic()
                result = operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert_sdk_snapshots(result.canceled, rpc_start)
                assert_running_request_owner_answer(result, owner)
                assert result.not_found == result.undetermined == [], result
                (snapshot,) = result.canceled
                assert_request_progress(row, snapshot)
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert_sdk_error(error.value, 3002, reason)
                assert attempts == {expr: 1}, f"Canceled schema Search must use one RPC: {attempts}"
            else:
                deadline = monotonic() + 30
                poll = ListPoll(0.02)
                while monotonic() < deadline:
                    listed = manage("list", {"collectionName": collection, "dbName": database})
                    rows = listed["requests"]
                    if rows:
                        assert len(rows) == 1 and rows[0]["type"] == "Search" and rows[0]["expr"] == expr, rows
                        assert (rows[0]["nq"], rows[0]["topk"]) == (len(target_vectors), 1), rows
                        assert (rows[0]["collectionName"], rows[0]["dbName"]) == (collection, database), rows
                        assert rows[0]["traceId"] == trace_id, rows
                        request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
                        break
                    require_in_flight("Search completed before REST List captured it", call, rest=True)
                    poll.pause()
                else:
                    pytest.fail("REST List did not capture Search")
                require_in_flight("Search completed before REST Cancel", call, rest=True)
                result = manage("cancel", {"requestIds": [request_id], "reason": reason})
                assert sum(node["nodeId"] == owner for node in result["nodeResults"]) == 1, result
                assert result["notFound"] == result["undetermined"] == [], result
                (first,) = result["canceled"]
                assert_rest_request_progress(rows[0], first)
                outcome = call.result(timeout=95)
                assert_rest_canceled(outcome, reason)
        remaining = management_records(operator, expected_owners={owner}, collection_name=collection)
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


@pytest.mark.xdist_group("running_request_expression_prefix")
class TestRunningRequestsSnapshots:
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("boundary", [255, 256, 257, "utf8-at-254", "utf8-at-255"])
    def test_running_request_expression_prefix(self, running_requests_endpoint, boundary, token, request):
        app, operator, collection, vectors, _, _ = request.getfixturevalue("expression_collection")
        if isinstance(boundary, int):
            expr = "id >= 0".ljust(boundary)
            assert len(expr.encode("utf-8")) == boundary
        else:
            offset = int(boundary.rsplit("-", 1)[1])
            # Keep the complete first character and truncate only the second one at the byte limit.
            padding_width = offset - len('"\u2014'.encode())
            expr = "id >= 0 and ".ljust(padding_width) + '"\u2014\u2026" == "\u2014\u2026"'
            assert expr.encode("utf-8").index("\u2026".encode()) == offset
        expected = expr.encode("utf-8")[:256].decode("utf-8", errors="ignore")
        # The 256- and 257-byte cases share a prefix and collection. Identify the actual call by trace.
        trace_id = uuid4().hex
        expected_user = request_user(running_requests_endpoint, token)
        reason = f"expression-prefix-{uuid4().hex}"

        with dql_rpc_attempts(app) as attempts, RpcPool(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr, client_request_id=trace_id)
            row = wait_for_requests(
                operator,
                collection,
                {expected: call},
                expected_user=expected_user,
                expected={expected: (trace_id, len(vectors), TOPK)},
            )[expected]
            assert_sdk_peer(running_requests_endpoint, row.client_addr)
            expected_db = running_requests_database(running_requests_endpoint)
            assert row.db_name == expected_db, row
            listed = rest_management_call(
                running_requests_endpoint,
                token,
                "list",
                expected_user=expected_user,
                collection=collection,
                db=expected_db,
            )
            assert row.proxy_id in listed["nodes"], listed
            require_in_flight("Search completed before REST List in expression-prefix check", call)
            (record,) = listed["rows"]
            assert_management_progress(management_snapshot(row), record)
            assert record["kind"] == "Search" and record["state"] in {"Queued", "Running"}, record
            assert record["expr"] == expected and len(record["expr"].encode("utf-8")) <= 256, record

            require_in_flight("Search completed before expression-prefix cancellation", call)
            rpc_start = monotonic()
            result = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
            assert_sdk_snapshots(result.canceled, rpc_start)
            assert_running_request_owner_answer(result, row.proxy_id)
            assert result.not_found == result.undetermined == [], result
            (snapshot,) = result.canceled
            assert_request_progress(row, snapshot)
            assert_management_progress(record, management_snapshot(snapshot))
            assert snapshot.expr == expected and len(snapshot.expr.encode("utf-8")) <= 256, snapshot
            with pytest.raises(MilvusException) as error:
                call.result(timeout=60)
            assert_sdk_error(error.value, 3002, reason)
            # A client-side truncation would produce the same snapshot as a server-side truncation.
            assert attempts == {expr: 1}, attempts
            assert not management_records(operator, expected_owners={row.proxy_id}, collection_name=collection)

    @pytest.mark.tags(CaseLabel.L1)
    def test_async_list_and_cancel_search_without_retry(self, running_requests_endpoint, token, request, monkeypatch):
        _, observer, collection, vectors, probe, distances = request.getfixturevalue("expression_collection")
        assert not management_records(observer, collection_name=collection)
        reason = f"async-cancel-{uuid4().hex}"
        trace_id = uuid4().hex
        uri = running_requests_endpoint

        async def exercise(vectors):
            async with AsyncExitStack() as resources:
                connection_options = dict(
                    uri=uri, token=token, dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1}
                )
                caller = AsyncMilvusClient(**connection_options)
                await resources.enter_async_context(close_client_on_exit(caller))
                operator = AsyncMilvusClient(**connection_options)
                await resources.enter_async_context(close_client_on_exit(operator))

                caller_handler = await caller._get_connection()
                operator_handler = await operator._get_connection()
                assert caller_handler is not operator_handler

                def unexpected_cancel_rpc(*_args, **_kwargs):
                    pytest.fail("Empty IDs must be rejected before issuing a Cancel RPC")

                with monkeypatch.context() as patch:
                    patch.setattr(operator_handler._async_stub, "CancelRequests", unexpected_cancel_rpc)
                    with pytest.raises(ParamError) as invalid:
                        await operator.cancel_requests([], timeout=10)
                assert_sdk_error(invalid.value, 1)

                options = dict(anns_field="vector", limit=TOPK, search_params={"metric_type": "L2"})
                search_stub = caller_handler._async_stub
                calls = AsyncSearchCalls(search_stub, monkeypatch)

                async def search_probe():
                    before = calls.count
                    calls.first_failure = None
                    try:
                        result = await caller.search(collection, probe, timeout=90, **options)
                        assert calls.count - before == 1, "Async probe must use one Search RPC"
                        assert (await caller._get_connection())._async_stub is search_stub
                    except Exception as error:
                        calls.note_first_failure(error)
                        raise
                    assert_search_response_shape(await calls.last, 1)
                    return result

                baseline = await search_probe()
                assert_l2_baseline(baseline, ROWS)
                assert_exact_topk(baseline[0], distances)
                target_before = calls.count
                calls.last = None

                async def read_records(*, expected_owners=()):
                    rpc_start = monotonic()
                    result = await operator.list_running_requests(collection_name=collection, timeout=10)
                    finished = monotonic()
                    return (
                        validate_management_records(result, rpc_start, expected_owners=expected_owners),
                        rpc_start,
                        finished,
                    )

                async def records(*, expected_owners=()):
                    rows, started, finished = await read_records(expected_owners=expected_owners)
                    if not expected_owners and registration_race(rows, started, finished):
                        confirmed, _, _ = await read_records()
                        check_registration_progress(rows, confirmed)
                        return confirmed
                    return rows

                response_deadline = monotonic() + DQL_TIMEOUT
                search = asyncio.create_task(
                    caller.search(
                        collection,
                        vectors[:CANCEL_SEARCH_NQ],
                        anns_field="vector",
                        limit=TOPK,
                        search_params={"metric_type": "L2"},
                        timeout=DQL_TIMEOUT,
                        client_request_id=trace_id,
                    )
                )
                try:
                    deadline = asyncio.get_running_loop().time() + 30
                    poll = ListPoll(0.02)
                    while asyncio.get_running_loop().time() < deadline:
                        rows = await records()
                        if search.done():
                            await search
                            pytest.fail("Search completed before async Cancel")
                        if rows:
                            assert len(rows) == 1, rows
                            break
                        await asyncio.sleep(poll.delay())
                    else:
                        pytest.fail("Async List did not capture the Search")

                    owning_proxy_id = rows[0].proxy_id
                    row = rows[0].to_dict()
                    assert rows[0].trace_id == trace_id and rows[0].collection_name == collection, row
                    assert rows[0].db_name == running_requests_database(uri), row
                    assert_live_request(rows[0], expected_user=request_user(running_requests_endpoint, token))
                    assert_sdk_peer(running_requests_endpoint, rows[0].client_addr)
                    assert rows[0].expr == "", row
                    require_in_flight("Search completed before async Cancel", search)
                    request_id = row["request_id"]
                    assert isinstance(request_id, str) and request_id == rows[0].request_id, row
                    assert row["type"] == "Search" and row["nq"] == CANCEL_SEARCH_NQ and row["topk"] == TOPK
                    assert type(row["nq"]) is int and type(row["topk"]) is int, row
                    assert type(row["elapsed_ms"]) is int and row["elapsed_ms"] >= 0
                    assert isinstance(row["task_ids"], list) and all(type(task) is int for task in row["task_ids"])
                    rpc_start = monotonic()
                    canceled = await operator.cancel_requests([request_id], reason=reason, timeout=10)
                    assert_sdk_snapshots(canceled.canceled, rpc_start)
                    assert_running_request_owner_answer(canceled, owning_proxy_id)
                    if request_id in canceled.not_found:
                        # Let an in-transit RPC failure reach the task before teardown cancels it.
                        await asyncio.wait({search}, timeout=max(0, response_deadline - monotonic()))
                        if search.done() and not search.cancelled() and search.exception() is not None:
                            search.result()
                        pytest.fail(f"Async Cancel missed the observed Search {request_id}")
                    assert canceled.not_found == canceled.undetermined == [], canceled
                    (snapshot,) = canceled.canceled
                    assert_request_progress(rows[0], snapshot)
                    with pytest.raises(MilvusException) as error:
                        await search
                    assert_sdk_error(error.value, 3002, reason)
                    assert calls.count - target_before == 1
                    assert (await caller._get_connection())._async_stub is search_stub, (
                        "SDK replaced the monitored async stub during target Search"
                    )
                    remaining = await records(expected_owners={owning_proxy_id})
                    assert not remaining, remaining
                    control = await search_probe()
                    assert_l2_baseline(control, ROWS)
                    for actual, expected in zip(control, baseline):
                        assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
                        assert [search_distance(hit) for hit in actual] == pytest.approx(
                            [hit["distance"] for hit in expected]
                        )
                finally:
                    await calls.finish(search, sys.exc_info()[1])

        asyncio.run(exercise(vectors))
        assert not management_records(observer, collection_name=collection)


def assert_struct_search_hits(hits, probe, embeddings, *, decode_int64=sdk_int64):
    if decode_int64 is not sdk_int64:
        assert all(hit.keys() == {"id", "distance"} for hit in hits), "Unexpected REST StructArray Search fields"
    ids = [decode_int64(hit["id"]) for hit in hits]
    assert len(ids) == len(set(ids)) == TOPK, ids
    assert all(0 <= pk < len(embeddings) and pk % 2 == 0 for pk in ids), ids
    scores = [search_distance(hit) for hit in hits]
    assert scores == sorted(scores, reverse=True), scores
    vectors = embeddings[ids].astype(np.float64)
    probe = np.asarray(probe, dtype=np.float64)
    similarity = (vectors @ probe) / (np.linalg.norm(vectors, axis=-1) * np.linalg.norm(probe))
    assert scores == pytest.approx(similarity.max(axis=1).tolist(), abs=1e-5)


@pytest.fixture(scope="class")
def struct_dataset(request, dataset_owner):
    track_dataset_fixture(request)
    return prepare_running_request_struct_collection(request, dataset_owner)


@pytest.mark.xdist_group("running_request_struct_array")
class TestRunningRequestsStructArray:
    SEARCH_NQ = 1536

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
        token,
    ):
        app, operator = management_clients
        collection, embeddings = request.getfixturevalue("struct_dataset")
        assert not management_records(operator, collection_name=collection)
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        target_nq, target_limit = (self.SEARCH_NQ, TOPK) if kind == "Search" else (0, STRUCT_ROWS // 2)
        expected_user = request_user(running_requests_endpoint, token)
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
                    limit=target_limit,
                    search_params={"metric_type": "MAX_SIM_COSINE", "params": {"ef": 64}},
                    timeout=90,
                    **options,
                )
            return app.query(
                collection, filter=expr, output_fields=["id", "chunks"], limit=target_limit, timeout=90, **options
            )

        search_target = ("chunks[embedding]", "MAX_SIM_COSINE")
        with dql_rpc_attempts(app, search_target=search_target):
            baseline = invoke(1)
        if kind == "Search":
            (baseline_hits,) = baseline
            assert_struct_search_hits(baseline_hits, probe, embeddings)
        else:
            assert_struct_query_rows(baseline, list(range(0, STRUCT_ROWS, 2)), embeddings)

        projection = ("id", "chunks") if kind == "Query" else None
        with (
            dql_rpc_attempts(app, expected_fields=projection, search_target=search_target) as attempts,
            RpcPool(max_workers=1) as pool,
        ):
            call = pool.submit(invoke, target_nq, client_request_id=trace_id)
            row = wait_for_requests(
                operator,
                collection,
                {expr: call},
                kind,
                expected_user=expected_user,
                expected={expr: (trace_id, target_nq, target_limit)},
            )[expr]
            assert_sdk_peer(running_requests_endpoint, row.client_addr)
            assert row.db_name == database, row
            if transport == "rest":
                uri = running_requests_endpoint
                listed = rest_management_call(
                    uri, token, "list", expected_user=expected_user, collection=collection, db=database
                )
                assert row.proxy_id in listed["nodes"], listed
                require_in_flight("StructArray DQL completed before REST List", call)
                (listed_row,) = listed["rows"]
                assert_management_progress(management_snapshot(row), listed_row)
                require_in_flight("StructArray DQL completed before Cancel", call)
                result = rest_management_call(
                    uri, token, "cancel", expected_user=expected_user, ids=[listed_row["id"]], reason=reason
                )
                assert row.proxy_id in result["nodes"], result
                assert result["not_found"] == result["undetermined"] == [], result
                (canceled_row,) = result["rows"]
                assert_management_progress(listed_row, canceled_row)
            else:
                require_in_flight("StructArray DQL completed before SDK Cancel", call)
                rpc_start = monotonic()
                canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                assert_sdk_snapshots(canceled.canceled, rpc_start)
                assert_running_request_owner_answer(canceled, row.proxy_id)
                assert canceled.not_found == canceled.undetermined == [], canceled
                (snapshot,) = canceled.canceled
                assert_request_progress(row, snapshot)
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert_sdk_error(error.value, 3002, reason)
            assert sum(attempts.values()) == 1, f"Canceled StructArray {kind} must use one RPC: {attempts}"
        remaining = management_records(operator, expected_owners={row.proxy_id}, collection_name=collection)
        assert not remaining, remaining

        with dql_rpc_attempts(app, search_target=search_target) as control_attempts:
            actual = invoke(1)
            assert sum(control_attempts.values()) == 1, (
                f"Control StructArray {kind} must use one RPC: {control_attempts}"
            )
        if kind == "Search":
            (actual_hits,) = actual
            assert_struct_search_hits(actual_hits, probe, embeddings)
            assert [hit["id"] for hit in actual[0]] == [hit["id"] for hit in baseline[0]]
            assert [hit["distance"] for hit in actual[0]] == pytest.approx([hit["distance"] for hit in baseline[0]])
        else:
            assert_struct_query_rows(actual, list(range(0, STRUCT_ROWS, 2)), embeddings)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("kind", ["Search", "Query"])
    def test_rest_cancel_struct_array_dql(self, running_requests_endpoint, kind, request, management_clients, token):
        collection, embeddings = request.getfixturevalue("struct_dataset")
        _, operator = management_clients
        assert not management_records(operator, collection_name=collection)
        uri = running_requests_endpoint
        expected_user = request_user(running_requests_endpoint, token, rest=True)
        expr = "MATCH_ANY(chunks, $[value] == 0)"
        target_nq, target_limit = (self.SEARCH_NQ, TOPK) if kind == "Search" else (0, STRUCT_ROWS // 2)
        database = running_requests_database(uri)
        trace_id = uuid4().hex
        reason = f"rest-struct-cancel-{uuid4().hex}"
        vector = np.random.default_rng(14).random(STRUCT_DIM).tolist()

        def invoke(control=False):
            payload = {"collectionName": collection, "filter": expr}
            if kind == "Search":
                payload.update(
                    data=[[vector]] * (1 if control else target_nq),
                    annsField="chunks[embedding]",
                    limit=target_limit,
                    searchParams={"params": {"ef": 64}},
                )
            else:
                payload.update(outputFields=["id", "chunks"], limit=3 if control else target_limit)
                if control:
                    # Keep an ineligible row in the candidate set to exercise MATCH_ANY.
                    payload["filter"] = f"id in [0, 1, 2] and {expr}"
            headers = rest_auth_headers(token)
            response = post_running_requests_rest(
                uri,
                f"entities/{kind.lower()}",
                headers=headers,
                trace_id=None if control else trace_id,
                json=payload,
                timeout=90,
            )
            if response.status_code != 200:
                raise requests.HTTPError(f"Unexpected HTTP {response.status_code} for {kind}", response=response)
            return response.json()

        def control_result():
            body = invoke(control=True)
            assert_rest_code(body)
            if kind == "Search":
                assert body["topks"] == [TOPK] and type(body["topks"][0]) is int and len(body["data"]) == TOPK, body
                assert_struct_search_hits(body["data"], vector, embeddings, decode_int64=rest_int64_decoder())
            else:
                assert_struct_query_rows(body["data"], [0, 2], embeddings, decode_int64=rest_int64_decoder())
            return body["data"]

        baseline = control_result()
        with RpcPool(max_workers=1) as pool:
            call = pool.submit(invoke)
            deadline = monotonic() + 30
            poll = ListPoll(0.02)
            while monotonic() < deadline:
                matches = rest_management_records(
                    uri, token, collection, database, expected_user=expected_user, observing=()
                )
                if matches:
                    (listed_row,) = matches
                    assert (listed_row["expr"], listed_row["kind"]) == (expr, kind), listed_row
                    assert listed_row["trace"] == trace_id, listed_row
                    assert (listed_row["nq"], listed_row["topk"]) == (target_nq, target_limit), listed_row
                    request_id = listed_row["id"]
                    owner = listed_row["proxy"]
                    break
                require_in_flight("REST DQL finished before List captured it", call, rest=True)
                poll.pause()
            else:
                pytest.fail("REST List did not capture StructArray DQL")
            require_in_flight("REST StructArray DQL completed before Cancel", call, rest=True)
            canceled = rest_management_call(
                uri, token, "cancel", expected_user=expected_user, ids=[request_id], reason=reason
            )
            assert owner in canceled["nodes"], canceled
            assert canceled["not_found"] == canceled["undetermined"] == [], canceled
            (snapshot,) = canceled["rows"]
            assert_management_progress(listed_row, snapshot)
            outcome = call.result(timeout=95)
            assert_rest_canceled(outcome, reason)
        remaining = rest_management_records(
            uri, token, collection, database, expected_user=expected_user, expected_owners={owner}
        )
        assert not remaining, remaining
        actual = control_result()
        if kind == "Search":
            assert [int(hit["id"]) for hit in actual] == [int(hit["id"]) for hit in baseline]
            assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in baseline])
