"""Standard CI entry points; scenario implementations are shared with dedicated suites."""

import pytest
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_external import check_cancel_external_dql as check_cancel_external_dql
from common.running_requests_external import external_prefix as external_prefix
from common.running_requests_external import minio_env as minio_env
from common.running_requests_external import running_request_external_collection as running_request_external_collection


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("kind", ["Search", "Query"])
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_cancel_external_dql(
    running_requests_endpoint,
    kind,
    transport,
    running_request_external_collection,
    management_clients,
    host,
    port,
    token,
):
    return check_cancel_external_dql(
        running_requests_endpoint=running_requests_endpoint,
        kind=kind,
        transport=transport,
        running_request_external_collection=running_request_external_collection,
        management_clients=management_clients,
        host=host,
        port=port,
        token=token,
    )
