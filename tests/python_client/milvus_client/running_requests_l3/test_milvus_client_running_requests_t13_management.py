"""Native Go management for Python-originated T13 requests."""

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.test_milvus_client_running_requests_external import (
    external_prefix as external_prefix,
)
from milvus_client.test_milvus_client_running_requests_external import (
    minio_env as minio_env,
)
from milvus_client.test_milvus_client_running_requests_external import (
    running_request_external_collection as running_request_external_collection,
)
from milvus_client.test_milvus_client_running_requests_external import (
    test_cancel_external_dql as check_external,
)
from milvus_client.test_milvus_client_running_requests_indexes import (
    indexed_search as indexed_search,
)
from milvus_client.test_milvus_client_running_requests_indexes import (
    test_cancel_search_on_specialized_index as check_parallel_indexed_search,
)
from milvus_client.test_milvus_client_running_requests_iterator import (
    test_cancel_iterator_batch_preserves_independent_iterator as check_iterator,
)
from milvus_client.test_milvus_client_running_requests_schema import (
    running_request_schema_collection as running_request_schema_collection,
)
from milvus_client.test_milvus_client_running_requests_schema import (
    test_cancel_search_on_evolved_or_mapped_schema as check_schema,
)
from milvus_client.test_milvus_client_running_requests_struct import (
    running_request_struct_collection as running_request_struct_collection,
)
from milvus_client.test_milvus_client_running_requests_struct import (
    test_cancel_struct_array_dql as check_struct,
)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_go_manage_python_iterator(kind, management_clients, monkeypatch, host, port, token):
    check_iterator(kind, management_clients, monkeypatch, "go", host, port, token)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_go_manage_python_struct(kind, management_clients, running_request_struct_collection, host, port, token):
    check_struct(kind, management_clients, running_request_struct_collection, "go", host, port, token)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_go_manage_python_external(kind, running_request_external_collection, management_clients, host, port, token):
    check_external(kind, "go", running_request_external_collection, management_clients, host, port, token)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("variant", ["mmap", "nullable", "add-field"])
@pytest.mark.parametrize("transport", ["go", "rest-management"])
def test_manage_python_schema(
    variant, transport, running_request_schema_collection, management_clients, host, port, token
):
    check_schema(variant, transport, running_request_schema_collection, management_clients, host, port, token)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_rest_external_query_and_management(
    kind, running_request_external_collection, management_clients, host, port, token
):
    check_external(kind, "rest-query", running_request_external_collection, management_clients, host, port, token)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("indexed_search", ["binary", "sparse", "bm25", "ivf"], indirect=True)
@pytest.mark.parametrize("transport", ["go", "rest"])
def test_go_manage_python_indexed_search(indexed_search, host, port, token, transport):
    check_parallel_indexed_search(indexed_search, transport, host, port, token)
