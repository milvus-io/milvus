"""Natural T14 log smoke for Python, Go and REST management clients."""

from contextlib import ExitStack
from os import environ
from types import SimpleNamespace
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import search_collection
from milvus_client.running_requests_l3.running_requests_log_smoke import check_compute_cancellation_log_evidence
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import MilvusClient


class LogSmokeManager:
    def __init__(self, client, transport, uri, token, nodes):
        self.client = client
        self.transport = transport
        self.uri = uri
        self.token = token
        self.nodes = nodes

    def list_running_requests(self, timeout=10, **filters):
        result = self.client.list_running_requests(timeout=timeout, **filters)
        reply = management_call(
            self.transport,
            self.uri,
            self.token,
            "list",
            collection=filters.get("collection_name", ""),
            user=filters.get("user", ""),
        )
        assert reply["code"] == 0 and reply["nodes"] == self.nodes, reply
        sdk = {row.request_id: row for row in result.requests}
        assert {row["id"] for row in reply["rows"]} == set(sdk), (reply, result)
        for row in reply["rows"]:
            expected = sdk[row["id"]]
            assert (row["proxy"], row["user"], row["kind"], row["collection"], row["db"], row["cancellable"]) == (
                expected.proxy_id,
                expected.user,
                expected.type,
                expected.collection_name,
                expected.db_name,
                expected.cancellable,
            ), (row, expected)
        return result

    def cancel_requests(self, ids, *, reason, timeout=10):
        reply = management_call(self.transport, self.uri, self.token, "cancel", ids=ids, reason=reason)
        assert reply["code"] == 0 and reply["nodes"] == self.nodes, reply
        return SimpleNamespace(
            canceled=[SimpleNamespace(request_id=row["id"]) for row in reply["rows"]],
            not_found=reply["not_found"],
            undetermined=reply["undetermined"],
            node_results=[SimpleNamespace(node_id=node, answered=True, unimplemented=False) for node in reply["nodes"]],
        )


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("transport", ["python", "go", "rest"])
def test_natural_compute_cancellation_log_smoke(transport, token):
    uris = environ.get("MILVUS_RUNNING_REQUEST_PROXY_URIS", "").split()
    if not uris:
        pytest.skip("Requires two direct Proxy endpoints and live server log access")
    assert len(uris) == len(set(uris)) == 2, uris
    assert not environ.get("PYTEST_XDIST_WORKER"), "Natural cancellation evidence runs serially"
    with ExitStack() as cleanup:
        clients = [MilvusClient(uri, token=token, dedicated=True) for uri in uris]
        for client in clients:
            cleanup.callback(client.close)
        configured_ids = environ.get("MILVUS_RUNNING_REQUEST_PROXY_IDS", "").split()
        if not configured_ids:
            configured_ids = [environ.get("PROXY_A_ID"), environ.get("PROXY_B_ID")]
        if not all(configured_ids):
            pytest.skip("Requires Proxy IDs in endpoint order, as in the Jenkins deployment fixture")
        node_ids = [int(node) for node in configured_ids]
        assert len(node_ids) == len(set(node_ids)) == 2, node_ids
        for client in clients:
            result = client.list_running_requests(collection_name=f"missing_{uuid4().hex}", timeout=10)
            assert result.complete and {node.node_id for node in result.node_results} == set(node_ids), result
        endpoints = dict(zip(node_ids, uris))
        by_id = dict(zip(node_ids, clients))
        app, operator = clients
        manager = (
            operator if transport == "python" else LogSmokeManager(operator, transport, uris[1], token, set(node_ids))
        )
        collection = f"rr_natural_t14_{uuid4().hex}"
        vectors = cleanup.enter_context(search_collection(app, collection))
        credentials = token or "root:Milvus"
        user = credentials.split(":", 1)[0]
        check_compute_cancellation_log_evidence(
            (endpoints, token, user, by_id.__getitem__),
            (app, operator, collection, vectors),
            operator=manager,
        )
