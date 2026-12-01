"""Standard CI entry points; scenario implementations are shared with dedicated suites."""

import pytest
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_schema import (
    check_cancel_search_on_evolved_or_mapped_schema as check_cancel_search_on_evolved_or_mapped_schema,
)
from common.running_requests_schema import running_request_schema_collection as running_request_schema_collection


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("variant", ["mmap", "nullable", "add-field"])
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_cancel_search_on_evolved_or_mapped_schema(
    running_requests_endpoint,
    variant,
    transport,
    running_request_schema_collection,
    management_clients,
    host,
    port,
    token,
):
    return check_cancel_search_on_evolved_or_mapped_schema(
        running_requests_endpoint=running_requests_endpoint,
        variant=variant,
        transport=transport,
        running_request_schema_collection=running_request_schema_collection,
        management_clients=management_clients,
        host=host,
        port=port,
        token=token,
    )
