"""Standard CI entry points; scenario implementations are shared with dedicated suites."""

import pytest
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_struct import check_cancel_struct_array_dql as check_cancel_struct_array_dql
from common.running_requests_struct import check_rest_cancel_struct_array_dql as check_rest_cancel_struct_array_dql
from common.running_requests_struct import running_request_struct_collection as running_request_struct_collection


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("transport", ["python", "rest"])
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_cancel_struct_array_dql(
    running_requests_endpoint, kind, management_clients, running_request_struct_collection, transport, host, port, token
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
    running_requests_endpoint, kind, running_request_struct_collection, host, port, token
):
    return check_rest_cancel_struct_array_dql(
        running_requests_endpoint=running_requests_endpoint,
        kind=kind,
        running_request_struct_collection=running_request_struct_collection,
        host=host,
        port=port,
        token=token,
    )
