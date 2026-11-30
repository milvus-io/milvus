"""New clients against the explicitly selected pre-List/Cancel server."""

from os import environ

import grpc
import pytest
import requests
from common.common_type import CaseLabel
from pymilvus import MilvusClient, MilvusException


@pytest.fixture
def running_requests_old_server(token):
    uri = environ.get("MILVUS_RUNNING_REQUEST_OLD_SERVER_URI")
    if not uri:
        pytest.skip("Requires MILVUS_RUNNING_REQUEST_OLD_SERVER_URI pointing to a pre-feature server")
    expected = environ.get("MILVUS_RUNNING_REQUEST_OLD_SERVER_VERSION", "3.0.6").removeprefix("v")
    app = MilvusClient(uri=uri, token=token, dedicated=True)
    try:
        version = app.get_server_version(timeout=10).removeprefix("v").split("-", 1)[0]
        assert version == expected, (version, expected)
        assert isinstance(app.list_collections(timeout=10), list)
        yield app, uri.rstrip("/")
    finally:
        app.close()


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("action", ["list", "cancel"])
def test_new_pymilvus_reports_unimplemented_management_on_old_server(action, running_requests_old_server):
    app, _ = running_requests_old_server
    with pytest.raises((grpc.RpcError, MilvusException)) as failure:
        if action == "list":
            app.list_running_requests(timeout=10)
        else:
            app.cancel_requests(["999-compat-unknown"], timeout=10)
    error = failure.value
    code = error.code() if isinstance(error, grpc.RpcError) else error.code
    assert code in (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.UNIMPLEMENTED.value[0]), error
    assert isinstance(app.list_collections(timeout=10), list)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("action", ["list", "cancel"])
def test_rest_management_route_absent_on_old_server(action, running_requests_old_server, token):
    _, uri = running_requests_old_server
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    root = f"{uri}/v2/vectordb"
    ordinary = requests.post(f"{root}/collections/list", json={}, headers=headers, timeout=10)
    assert ordinary.status_code == 200 and ordinary.json()["code"] == 0
    result = requests.post(
        f"{root}/requests/running/{action}",
        json={} if action == "list" else {"requestIds": ["999-compat-unknown"]},
        headers=headers,
        timeout=10,
    )
    assert result.status_code == 404, result.status_code
