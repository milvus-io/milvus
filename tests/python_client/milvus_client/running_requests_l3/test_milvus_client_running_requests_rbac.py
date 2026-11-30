"""Access control for running-request operations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize(
    ("can_list", "can_cancel", "revoke"),
    [(False, False, False), (True, False, False), (False, True, False), (True, True, False), (True, False, True)],
    ids=["neither", "list-only", "cancel-only", "both", "revoke-cancel"],
)
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_running_request_permissions_are_independent_on_configured_endpoint(
    host, port, token, can_list, can_cancel, revoke, transport
):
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
        operator_token = f"{username}:{password}"
        operator = MilvusClient(uri=uri, token=operator_token, dedicated=True)
        resources.callback(operator.close)

        def post(action, payload):
            reply = requests.post(
                f"{uri}/v2/vectordb/requests/running/{action}",
                headers={"Authorization": f"Bearer {operator_token}"},
                json=payload,
                timeout=10,
            )
            reply.raise_for_status()
            body = reply.json()
            if body["code"] != 0:
                raise MilvusException(code=body["code"], message=body["message"])
            data = body["data"]
            assert data["nodeResults"] and all(
                node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
            ), data
            return data

        def list_requests(user=""):
            if transport == "python":
                return management_records(operator, collection_name=collection, user=user)
            data = post("list", {"collectionName": collection, "user": user})
            return [SimpleNamespace(request_id=record["requestId"]) for record in data["requests"] or []]

        def cancel_requests(ids, user=""):
            if transport == "python":
                return operator.cancel_requests(ids, user=user, timeout=10)
            data = post("cancel", {"requestIds": ids, "user": user})
            return SimpleNamespace(
                canceled=[SimpleNamespace(request_id=record["requestId"]) for record in data["canceled"] or []],
                not_found=data["notFound"] or [],
                undetermined=data["undetermined"] or [],
            )

        with search_collection(admin, collection) as vectors:
            admin_name = (token or "root:Milvus").split(":", 1)[0]
            with pytest.raises(MilvusException) as denied:
                list_requests(admin_name)
            assert denied.value.code == 1401

            def cancel_admin():
                return cancel_requests([unknown_id], user=admin_name)

            for allowed, privilege, probe in (
                (can_list, "ListRunningRequests", lambda: list_requests(admin_name)),
                (can_cancel or revoke, "CancelRequests", cancel_admin),
            ):
                if not allowed:
                    with pytest.raises(MilvusException) as denied:
                        probe()
                    assert denied.value.code == 1401
                    continue
                admin.grant_privilege_v2(role, privilege, "*", "*", timeout=10)
                if not (revoke and privilege == "CancelRequests"):
                    resources.callback(admin.revoke_privilege_v2, role, privilege, "*", "*", timeout=10)
                deadline = monotonic() + 30
                while True:
                    try:
                        probe()
                        break
                    except MilvusException as error:
                        assert error.code == 1401 and monotonic() < deadline, error
                        sleep(0.25)

            if revoke:
                admin.revoke_privilege_v2(role, "CancelRequests", "*", "*", timeout=10)
                deadline = monotonic() + 30
                while True:
                    try:
                        cancel_admin()
                    except MilvusException as error:
                        assert error.code == 1401, error
                        break
                    assert monotonic() < deadline, "Cancel privilege revocation did not propagate"
                    sleep(0.25)
                list_requests(admin_name)

            expr = "id >= 0"
            with ThreadPoolExecutor(max_workers=1) as pool:
                call = pool.submit(search_for_management, admin, collection, vectors, expr)
                row = wait_for_requests(admin, collection, {expr: call})[expr]
                assert row.user == admin_name, row
                visible = list_requests()
                assert any(record.request_id == row.request_id for record in visible) is can_list, visible

                if can_cancel:
                    wrong_owner = cancel_requests([row.request_id], user=username)
                    assert wrong_owner.not_found == [row.request_id], wrong_owner
                    assert not wrong_owner.canceled and not wrong_owner.undetermined, wrong_owner
                    assert not call.done(), "Mismatched owner must leave the original request active"
                    canceled = cancel_requests([row.request_id], user=admin_name)
                else:
                    masked = cancel_requests([row.request_id, unknown_id])
                    assert set(masked.not_found) == {row.request_id, unknown_id}, masked
                    assert not masked.canceled and not masked.undetermined, masked
                    with pytest.raises(MilvusException) as denied:
                        cancel_requests([row.request_id], user=admin_name)
                    assert denied.value.code == 1401
                    assert not call.done(), "The admin request must remain active after permission denial"
                    canceled = admin.cancel_requests([row.request_id], timeout=10)
                assert [record.request_id for record in canceled.canceled] == [row.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=60)
                assert error.value.code == 3002
