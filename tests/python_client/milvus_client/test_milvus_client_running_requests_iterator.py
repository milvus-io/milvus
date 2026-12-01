"""Standard CI entry points; scenario implementations are shared with dedicated suites."""

import pytest
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_iterator import (
    check_cancel_iterator_batch_preserves_independent_iterator as check_cancel_iterator_batch_preserves_independent_iterator,
)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("transport", ["python", "rest"])
@pytest.mark.parametrize("kind", ["Search", "Query"], ids=["search-iterator", "query-iterator"])
def test_cancel_iterator_batch_preserves_independent_iterator(
    running_requests_endpoint,
    kind,
    management_clients,
    monkeypatch,
    transport,
    host,
    port,
    token,
    *,
    finish_checkpoint=None,
):
    return check_cancel_iterator_batch_preserves_independent_iterator(
        running_requests_endpoint=running_requests_endpoint,
        kind=kind,
        management_clients=management_clients,
        monkeypatch=monkeypatch,
        transport=transport,
        host=host,
        port=port,
        token=token,
    )
