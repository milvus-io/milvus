"""Cross-Proxy running-request coverage."""

import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from threading import Barrier
from time import monotonic, sleep, time
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    NQ,
    TOPK,
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from pymilvus import MilvusClient, MilvusException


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


@pytest.mark.tags(CaseLabel.L3)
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


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("entry", [0, 1], ids=["proxy-a", "proxy-b"])
def test_batch_cancel_targets_on_both_proxies(running_request_proxy_clients, entry):
    app_a, _, app_b = running_request_proxy_clients
    clients = (app_a, app_b)
    operator = clients[entry]
    name = f"running_requests_cluster_batch_{uuid4().hex}"
    reason = f"cluster-batch-{uuid4().hex}"
    expressions = {f"id >= -{i}": clients[(i - 1) % 2] for i in range(1, 5)}
    targets = {"id >= -1", "id >= -2"}
    controls = expressions.keys() - targets

    with search_collection(app_a, name) as vectors:
        expected = search_for_management(app_a, name, vectors[:1], "id >= 0")[0]
        assert len(expected) == TOPK
        expected_ids = [hit["id"] for hit in expected]
        expected_distances = pytest.approx([hit["distance"] for hit in expected])
        repeated = np.repeat(vectors[:1], NQ, axis=0)
        start = Barrier(len(expressions))

        def invoke(client, expr):
            start.wait(timeout=10)
            return search_for_management(client, name, repeated, expr)

        with ThreadPoolExecutor(max_workers=len(expressions)) as pool:
            calls = {expr: pool.submit(invoke, client, expr) for expr, client in expressions.items()}
            rows = wait_for_requests(operator, name, calls)
            proxy_a, proxy_b = rows["id >= -1"].proxy_id, rows["id >= -2"].proxy_id
            assert proxy_a > 0 and proxy_b > 0 and proxy_a != proxy_b, rows
            assert rows["id >= -3"].proxy_id == proxy_a and rows["id >= -4"].proxy_id == proxy_b, rows
            assert len({row.request_id for row in rows.values()}) == len(expressions), rows
            assert not any(call.done() for call in calls.values()), "All requests must be live before batch Cancel"

            target_ids = {rows[expr].request_id for expr in targets}
            canceled = operator.cancel_requests(sorted(target_ids), reason=reason, timeout=10)
            assert len(canceled.canceled) == len(target_ids), canceled
            assert {row.request_id for row in canceled.canceled} == target_ids, canceled
            assert not canceled.not_found and not canceled.undetermined, canceled
            assert {node.node_id for node in canceled.node_results} == {proxy_a, proxy_b}, canceled
            assert all(node.answered and not node.unimplemented for node in canceled.node_results), canceled
            for expr in targets:
                with pytest.raises(MilvusException) as error:
                    calls[expr].result(timeout=60)
                assert error.value.code == 3002 and reason in error.value.message
            for expr in controls:
                result = calls[expr].result(timeout=90)
                assert len(result) == NQ
                for hits in result:
                    assert [hit["id"] for hit in hits] == expected_ids
                    assert [hit["distance"] for hit in hits] == expected_distances

        remaining = management_records(operator, collection_name=name)
        assert {row.request_id for row in rows.values()}.isdisjoint(row.request_id for row in remaining)


@pytest.mark.tags(CaseLabel.L3)
def test_cross_proxy_running_snapshot_timing(running_request_proxy_clients):
    app, _, operator = running_request_proxy_clients
    collection = f"rr_snapshot_{uuid4().hex}"
    reason = f"snapshot-{uuid4().hex}"
    skew = float(environ.get("MILVUS_CLOCK_SKEW_MAX_MS", "5000"))
    assert 0 <= skew <= 60_000

    def records(client=operator):
        result = client.list_running_requests(collection_name=collection, timeout=10)
        assert result.complete and len(result.node_results) == 2, result
        return result.requests

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        submitted = time() * 1000
        call = pool.submit(search_for_management, app, collection, vectors, "")
        deadline = monotonic() + 30
        while monotonic() < deadline:
            first_start = monotonic()
            running = [row for row in records() if row.state == "Running" and row.task_ids]
            first_end = monotonic()
            observed = time() * 1000
            if running:
                (first,) = running
                break
            assert not call.done(), "Search ended before the Running snapshot"
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Running Search")
        assert first.type == "Search" and first.cancellable and first.db_name == "default", first
        assert first.collection_name == collection and first.nq == len(vectors) and first.topk == TOPK, first
        assert first.client_addr and first.expr == "" and re.fullmatch(r"[0-9a-f]{32}", first.trace_id), first
        assert all(type(task) is int and task > 0 for task in first.task_ids), first
        assert first.start_time_ms > 0 and first.elapsed_ms >= 0 and first.queued_ms >= 0, first
        assert submitted - skew <= first.start_time_ms <= observed + skew, first
        assert abs(observed - first.start_time_ms - first.elapsed_ms) <= skew + (first_end - first_start) * 1000 + 100

        sleep(0.2)
        later_start = monotonic()
        (later,) = records()
        later_end = monotonic()
        for field in (
            "request_id",
            "proxy_id",
            "user",
            "start_time_ms",
            "client_addr",
            "expr",
            "trace_id",
            "queued_ms",
        ):
            assert getattr(later, field) == getattr(first, field), field
        assert set(first.task_ids) <= set(later.task_ids), later
        delta = later.elapsed_ms - first.elapsed_ms
        assert delta > 0
        assert (later_start - first_end) * 1000 - 10 <= delta <= (later_end - first_start) * 1000 + 10

        result = operator.cancel_requests([first.request_id], reason=reason, timeout=10)
        assert len(result.node_results) == 2 and all(
            node.answered and not node.unimplemented for node in result.node_results
        ), result
        (canceled,) = result.canceled
        assert canceled.request_id == first.request_id and canceled.state == "Running", result
        assert not result.not_found and not result.undetermined, result
        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message
        assert not records()
        repeat = operator.cancel_requests([first.request_id], timeout=10)
        assert repeat.not_found == [first.request_id] and not repeat.canceled and not repeat.undetermined, repeat
