"""Standard CI entry points; scenario implementations are shared with dedicated suites."""

import pytest
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_indexes import (
    check_cancel_search_on_specialized_index as check_cancel_search_on_specialized_index,
)
from common.running_requests_indexes import check_rest_manage_indexed_search as check_rest_manage_indexed_search
from common.running_requests_indexes import indexed_search as indexed_search


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("indexed_search", ["binary", "sparse", "bm25"], indirect=True)
def test_cancel_search_on_specialized_index(
    running_requests_endpoint, indexed_search, management_transport="python", host=None, port=None, token=None
):
    return check_cancel_search_on_specialized_index(
        running_requests_endpoint=running_requests_endpoint,
        indexed_search=indexed_search,
        management_transport=management_transport,
        host=host,
        port=port,
        token=token,
    )


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("indexed_search", ["binary", "sparse", "bm25", "ivf"], indirect=True)
@pytest.mark.parametrize("query_transport", ["python", "rest"])
def test_rest_manage_indexed_search(
    running_requests_endpoint, indexed_search, query_transport, host, port, token, management_transport="rest"
):
    return check_rest_manage_indexed_search(
        running_requests_endpoint=running_requests_endpoint,
        indexed_search=indexed_search,
        query_transport=query_transport,
        host=host,
        port=port,
        token=token,
        management_transport=management_transport,
    )
