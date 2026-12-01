"""TC-L0-01 for a dedicated Milvus test cluster with two proxies.

Set PROXY_A_URI, PROXY_B_URI, PROXY_A_ID, PROXY_B_ID, MILVUS_TOKEN, and
MILVUS_TEST_USER, and MILVUS_L0_COLLECTION. Run setup_running_requests_l0.py
once to prepare the collection and its Search baseline. Both URIs must
address individual proxies directly. Run serially on the dedicated
collection with the same MILVUS_L0_NQ and optional MILVUS_L0_BASELINE as setup.
"""

import os

from milvus_client.running_requests_l3.iterator_support.search_fixture import TOPK as TOPK
from milvus_client.running_requests_l3.iterator_support.search_fixture import VECTOR_DIMENSION as VECTOR_DIMENSION
from milvus_client.running_requests_l3.iterator_support.search_fixture import load_baseline as load_baseline
from milvus_client.running_requests_l3.iterator_support.search_fixture import search_hits as search_hits

LIST_WAIT_SECONDS = 60
SEARCH_TIMEOUT_SECONDS = 90


def assert_all_proxies_answered(result, proxy_ids):
    nodes = result.node_results
    assert len(nodes) == len(proxy_ids), nodes
    assert {node.node_id for node in nodes} == proxy_ids, nodes
    assert all(node.answered and (not node.unimplemented) for node in nodes), nodes


def search_clients(request, uri, token):
    from pymilvus import MilvusClient

    clients = []
    for _ in range(2):
        client = MilvusClient(uri=uri, token=token, dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1})
        request.addfinalizer(client.close)
        clients.append(client)
    return tuple(clients)


def search_vectors(default_nq=8192):
    import numpy as np

    nq = int(os.environ.get("MILVUS_L0_NQ", default_nq))
    return np.random.default_rng().random((nq, VECTOR_DIMENSION), dtype=np.float32)
