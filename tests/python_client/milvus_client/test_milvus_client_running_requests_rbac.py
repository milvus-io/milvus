"""Access control for running-request operations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.RBAC)
def test_running_request_permissions_are_independent_on_configured_endpoint(host, port, token):
    # Use the existing auth-enabled CI lane and its standard test credentials.
    uri = f"http://{host}:{port}"
    suffix = uuid4().hex
    collection = f"running_requests_rbac_{suffix}"
    username, role = f"rr_user_{suffix}", f"rr_role_{suffix}"
    password = f"Rr_{suffix[:12]}!"
    unknown_id = f"unknown_{suffix}"
    with ExitStack() as resources:
        admin = MilvusClient(uri=uri, token=token or "root:Milvus", dedicated=True)
        resources.callback(admin.close)
        admin.create_role(role, timeout=10)
        resources.callback(admin.drop_role, role, timeout=10)
        admin.create_user(username, password, timeout=10)
        resources.callback(admin.drop_user, username, timeout=10)
        admin.grant_role(username, role, timeout=10)
        resources.callback(admin.revoke_role, username, role, timeout=10)
        operator = MilvusClient(uri=uri, token=f"{username}:{password}", dedicated=True)
        resources.callback(operator.close)

        with search_collection(admin, collection) as vectors:
            admin_name = (token or "root:Milvus").split(":", 1)[0]
            with pytest.raises(MilvusException) as denied:
                operator.list_running_requests(collection_name=collection, user=admin_name, timeout=10)
            assert denied.value.code == 1401

            admin.grant_privilege_v2(role, "ListRunningRequests", "*", "*", timeout=10)
            resources.callback(admin.revoke_privilege_v2, role, "ListRunningRequests", "*", "*", timeout=10)
            deadline = monotonic() + 30
            while True:
                try:
                    management_records(operator, collection_name=collection, user=admin_name)
                    break
                except MilvusException as error:
                    assert error.code == 1401 and monotonic() < deadline, error
                    sleep(0.25)

            expr = "id >= 0"
            with ThreadPoolExecutor(max_workers=1) as pool:
                call = pool.submit(search_for_management, admin, collection, vectors, expr)
                row = wait_for_requests(operator, collection, {expr: call})[expr]
                assert row.user == admin_name, row
                masked = operator.cancel_requests([row.request_id, unknown_id], timeout=10)
                assert set(masked.not_found) == {row.request_id, unknown_id}, masked
                assert not masked.canceled and not masked.undetermined, masked
                with pytest.raises(MilvusException) as denied:
                    operator.cancel_requests([row.request_id], user=admin_name, timeout=10)
                assert denied.value.code == 1401
                assert not call.done(), "The admin request must remain active after permission denial"
                canceled = admin.cancel_requests([row.request_id], timeout=10)
                assert [record.request_id for record in canceled.canceled] == [row.request_id], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=60)
                assert error.value.code == 3002
