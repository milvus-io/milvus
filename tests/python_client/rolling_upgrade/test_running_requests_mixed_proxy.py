"""Running-request behavior during the mixed-version phase of a rollout."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import grpc
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import NQ, TOPK, search_collection, search_for_management
from pymilvus import MilvusClient, MilvusException


@pytest.fixture
def mixed_running_request_clients(token):
    uris = environ.get("MILVUS_RUNNING_REQUEST_MIXED_PROXY_URIS", "").split()
    if not uris:
        pytest.skip("Requires MILVUS_RUNNING_REQUEST_MIXED_PROXY_URIS with new and old Proxy URIs in that order")
    assert len(uris) == len(set(uris)) == 2, uris
    with ExitStack() as resources:
        clients = []
        for uri in uris:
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
def test_mixed_proxy_lists_and_cancels_only_supported_requests(mixed_running_request_clients):
    new, old = mixed_running_request_clients
    collection = f"running_requests_mixed_{uuid4().hex}"
    target_expr, control_expr = "id >= -1", "id >= -2"
    reason = f"mixed-proxy-{uuid4().hex}"
    unknown = f"unknown_{uuid4().hex}"

    def check_nodes(result):
        nodes = result.node_results
        assert len(nodes) == 2 and len({node.node_id for node in nodes}) == 2, result
        assert sum(node.answered and not node.unimplemented for node in nodes) == 1, result
        assert sum(node.unimplemented for node in nodes) == 1, result
        return next(node.node_id for node in nodes if node.answered and not node.unimplemented)

    with pytest.raises((grpc.RpcError, MilvusException)) as failure:
        old.list_running_requests(timeout=10)
    error = failure.value
    code = error.code() if isinstance(error, grpc.RpcError) else error.code
    assert code in (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.UNIMPLEMENTED.value[0]), error

    probe = new.list_running_requests(collection_name=collection, timeout=10)
    new_id = check_nodes(probe)
    assert not probe.complete and not probe.requests, probe

    with search_collection(new, collection) as vectors:
        baseline = search_for_management(old, collection, vectors[:1], control_expr)[0]
        assert len(baseline) == TOPK
        start = Barrier(2, timeout=10)

        def invoke(app, inputs, expr):
            start.wait()
            return search_for_management(app, collection, inputs, expr)

        with ThreadPoolExecutor(max_workers=2) as pool:
            target = pool.submit(invoke, new, vectors[:-1], target_expr)
            control = pool.submit(invoke, old, vectors, control_expr)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                listed = new.list_running_requests(collection_name=collection, timeout=10)
                assert check_nodes(listed) == new_id
                assert not listed.complete
                if listed.requests:
                    assert len(listed.requests) == 1, listed
                    row = listed.requests[0]
                    assert row.expr == target_expr and row.proxy_id == new_id and row.nq == NQ - 1, row
                    break
                if target.done():
                    target.result()
                    pytest.fail("New Proxy Search completed before List captured it")
                sleep(0.02)
            else:
                pytest.fail("List did not capture the new Proxy Search")

            canceled = new.cancel_requests([row.request_id, unknown], reason=reason, timeout=10)
            assert check_nodes(canceled) == new_id
            assert [item.request_id for item in canceled.canceled] == [row.request_id], canceled
            assert canceled.not_found == [unknown] and not canceled.undetermined, canceled
            with pytest.raises(MilvusException) as error:
                target.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            actual = control.result(timeout=90)
            assert len(actual) == NQ
            for group in actual:
                assert [hit["id"] for hit in group] == [hit["id"] for hit in baseline]
                assert [hit["distance"] for hit in group] == pytest.approx([hit["distance"] for hit in baseline])

        remaining = new.list_running_requests(collection_name=collection, timeout=10)
        assert check_nodes(remaining) == new_id
        assert not remaining.requests, remaining
