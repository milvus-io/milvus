"""Cross-Proxy running-request coverage."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import NQ, TOPK, search_collection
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
