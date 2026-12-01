"""Access control for running-request operations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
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
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize(
    ("can_list", "can_cancel", "revoke", "transport", "group"),
    [
        pytest.param(can_list, can_cancel, revoke, transport, None, id=f"{transport}-{name}")
        for transport in ("python", "rest", "go")
        for name, can_list, can_cancel, revoke in (
            ("neither", False, False, False), ("list-only", True, False, False),
            ("cancel-only", False, True, False), ("both", True, True, False),
            ("revoke-cancel", True, False, True),
        )
        if not (transport == "go" and revoke)
    ] + [
        pytest.param(True, can_cancel, False, transport, group, id=f"{transport}-{group}")
        for transport in ("go", "rest")
        for group, can_cancel in (
            ("ClusterReadOnly", False), ("ClusterReadWrite", True), ("ClusterAdmin", True)
        )
    ],
)
def test_running_request_permissions_are_independent_on_configured_endpoint(
    host, port, token, can_list, can_cancel, revoke, transport, group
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

        def go_call(action, **kwargs):
            result = management_call("go", uri, operator_token, action, **kwargs)
            if result["code"]:
                raise MilvusException(code=result["code"], message=result["message"])
            return result

        def list_requests(user=""):
            if transport == "python":
                return management_records(operator, collection_name=collection, user=user)
            if transport == "go":
                result = go_call("list", collection=collection, user=user)
                return [SimpleNamespace(request_id=row["id"]) for row in result["rows"]]
            data = post("list", {"collectionName": collection, "user": user})
            return [SimpleNamespace(request_id=record["requestId"]) for record in data["requests"] or []]

        def cancel_requests(ids, user=""):
            if transport == "python":
                return operator.cancel_requests(ids, user=user, timeout=10)
            if transport == "go":
                result = go_call("cancel", ids=ids, user=user)
                return SimpleNamespace(
                    canceled=[SimpleNamespace(request_id=row["id"]) for row in result["rows"]],
                    not_found=result["not_found"],
                    undetermined=result["undetermined"],
                )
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

            if group:
                catalog = {item["privilege_group"]: item["privileges"]
                           for item in admin.list_privilege_groups(timeout=10)}
                assert "ListRunningRequests" in catalog[group]
                assert ("CancelRequests" in catalog[group]) is can_cancel
                admin.grant_privilege_v2(role, group, "*", "*", timeout=10)
                resources.callback(admin.revoke_privilege_v2, role, group, "*", "*", timeout=10)

            for allowed, privilege, probe in (
                (can_list, "ListRunningRequests", lambda: list_requests(admin_name)),
                (can_cancel or revoke, "CancelRequests", cancel_admin),
            ):
                if not allowed:
                    with pytest.raises(MilvusException) as denied:
                        probe()
                    assert denied.value.code == 1401
                    continue
                if group is None:
                    admin.grant_privilege_v2(role, privilege, "*", "*", timeout=10)
                if group is None and not (revoke and privilege == "CancelRequests"):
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
            baseline = None
            if not can_cancel:
                baseline = search_for_management(admin, collection, vectors, expr)
            with ThreadPoolExecutor(max_workers=1) as pool:
                call = pool.submit(search_for_management, admin, collection, vectors, expr)
                row = wait_for_requests(admin, collection, {expr: call})[expr]
                assert row.user == admin_name, row
                if not can_list:
                    with pytest.raises(MilvusException) as denied:
                        list_requests(admin_name)
                    assert denied.value.code == 1401
                visible = list_requests(admin_name if can_list else "")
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
                    assert any(record.request_id == row.request_id for record in
                               management_records(admin, collection_name=collection))
                    actual = call.result(timeout=90)
                    assert [[hit["id"] for hit in hits] for hits in actual] == [
                        [hit["id"] for hit in hits] for hits in baseline
                    ]
                    assert not management_records(admin, collection_name=collection)
                    return
                assert [record.request_id for record in canceled.canceled] == [row.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=60)
                assert error.value.code == 3002
                assert not management_records(admin, collection_name=collection)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("optional", [
    pytest.param({}, id="omitted"),
    pytest.param({"user": ""}, id="empty-user"),
    pytest.param({"reason": ""}, id="empty-reason"),
    pytest.param({"user": None}, id="null-user"),
    pytest.param({"reason": None}, id="null-reason"),
    pytest.param(None, id="t03-list-default-and-null"),
])
def test_rest_optional_cancel_fields_are_self_scoped(host, port, token, optional):
    uri = f"http://{host}:{port}"
    app_uri = uri
    if optional is None:
        uris = environ.get("MILVUS_RUNNING_REQUEST_PROXY_URIS", "").split()
        if not uris:
            pytest.skip("Requires two direct authenticated Proxy URIs")
        assert len(uris) == len(set(uris)) == 2, uris
        app_uri, uri = uris
    admin_token = token or "root:Milvus"
    suffix = uuid4().hex
    collection, user, role = (f"rr_{key}_{suffix}" for key in ("coll", "user", "role"))
    password = f"Rr_{suffix[:12]}!"
    user_token = f"{user}:{password}"
    with ExitStack() as cleanup:
        admin = MilvusClient(uri=app_uri, token=admin_token, dedicated=True)
        cleanup.callback(admin.close)
        admin.create_role(role)
        cleanup.callback(admin.drop_role, role)
        admin.create_user(user, password)
        cleanup.callback(admin.drop_user, user)
        admin.grant_role(user, role)
        cleanup.callback(admin.revoke_role, user, role)
        app = MilvusClient(uri=app_uri, token=user_token, dedicated=True)
        cleanup.callback(app.close)
        with search_collection(admin, collection) as vectors:
            admin.grant_privilege_v2(role, "Search", collection, "default", timeout=10)
            try:
                expr = "id >= 0"
                control_expr = "id >= -1"
                baseline = search_for_management(admin, collection, vectors, control_expr)
                deadline = monotonic() + 30
                while True:
                    try:
                        search_for_management(app, collection, vectors[:1], expr)
                        break
                    except MilvusException as error:
                        assert error.code == 1401 and monotonic() < deadline, error
                        sleep(0.25)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    own = pool.submit(search_for_management, app, collection, vectors, expr)
                    other = pool.submit(search_for_management, admin, collection, vectors, control_expr)
                    rows = wait_for_requests(admin, collection, {expr: own, control_expr: other})
                    own_id, other_id = rows[expr].request_id, rows[control_expr].request_id
                    assert rows[expr].user == user and rows[control_expr].user != user
                    if optional is None:
                        filters = {"dbName": "default", "collectionName": collection, "user": user, "minElapsedMs": 0}
                        for field in filters:
                            for variant in ("omitted", None, 0 if field == "minElapsedMs" else ""):
                                payload = dict(filters)
                                if variant == "omitted":
                                    del payload[field]
                                else:
                                    payload[field] = variant
                                listed = requests.post(
                                    f"{uri}/v2/vectordb/requests/running/list",
                                    headers={"Authorization": f"Bearer {user_token}"}, json=payload, timeout=10,
                                )
                                listed.raise_for_status()
                                body = listed.json()
                                assert body["code"] == 0, body
                                data = body["data"]
                                assert len(data["nodeResults"]) == 2 and all(
                                    node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
                                ), data
                                assert [row["requestId"] for row in data["requests"]] == [own_id], (field, variant, data)
                                assert not own.done() and not other.done()
                    response = requests.post(
                        f"{uri}/v2/vectordb/requests/running/cancel",
                        headers={"Authorization": f"Bearer {user_token}"},
                        json={"requestIds": [own_id, other_id], **(optional or {})}, timeout=10,
                    )
                    response.raise_for_status()
                    body = response.json()
                    assert body["code"] == 0, body
                    data = body["data"]
                    assert [row["requestId"] for row in data["canceled"]] == [own_id], data
                    assert data["notFound"] == [other_id] and not data["undetermined"], data
                    assert data["nodeResults"] and all(
                        row["code"] == 0 and not row["unimplemented"] for row in data["nodeResults"]
                    ), data
                    with pytest.raises(MilvusException) as error:
                        own.result(timeout=90)
                    assert error.value.code == 3002 and "request canceled" in error.value.message
                    actual = other.result(timeout=90)
                    assert [[hit["id"] for hit in hits] for hits in actual] == [
                        [hit["id"] for hit in hits] for hits in baseline
                    ]
                assert not management_records(admin, collection_name=collection)
            finally:
                admin.revoke_privilege_v2(role, "Search", collection, "default", timeout=10)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("transport", ["go", "rest"])
def test_list_nondefault_database_permissions(host, port, token, transport):
    uris = environ.get("MILVUS_RUNNING_REQUEST_PROXY_URIS", "").split()
    if not uris:
        pytest.skip("Requires two direct authenticated Proxy URIs")
    assert len(uris) == len(set(uris)) == 2, uris
    app_uri, uri = uris
    admin_token = token or "root:Milvus"

    suffix = uuid4().hex
    database, collection, user, role = (f"rr_{key}_{suffix}" for key in ("db", "coll", "user", "role"))
    password = f"Rr_{suffix[:12]}!"
    with ExitStack() as cleanup:
        admin = MilvusClient(uri=uri, token=admin_token, dedicated=True)
        cleanup.callback(admin.close)
        admin.create_database(database)
        cleanup.callback(admin.drop_database, database)
        setup = MilvusClient(uri=app_uri, token=admin_token, db_name=database, dedicated=True)
        cleanup.callback(setup.close)
        owner, owner_role = f"rr_owner_{suffix}", f"rr_owner_role_{suffix}"
        admin.create_role(owner_role)
        cleanup.callback(admin.drop_role, owner_role)
        admin.create_user(owner, password)
        cleanup.callback(admin.drop_user, owner)
        admin.grant_role(owner, owner_role)
        cleanup.callback(admin.revoke_role, owner, owner_role)
        owner_token = f"{owner}:{password}"
        app = MilvusClient(uri=app_uri, token=owner_token, db_name=database, dedicated=True)
        cleanup.callback(app.close)
        admin.create_role(role)
        cleanup.callback(admin.drop_role, role)
        admin.create_user(user, password)
        cleanup.callback(admin.drop_user, user)
        admin.grant_role(user, role)
        cleanup.callback(admin.revoke_role, user, role)

        def listed(db):
            return management_call(
                transport, uri, f"{user}:{password}", "list",
                collection=collection, user=owner, db=db,
            )

        denied = listed(database)
        assert denied["code"] == 1401 and "PrivilegeListRunningRequests" in denied["message"], denied
        admin.grant_privilege_v2(role, "ListRunningRequests", "*", "*", timeout=10)
        cleanup.callback(admin.revoke_privilege_v2, role, "ListRunningRequests", "*", "*", timeout=10)
        deadline = monotonic() + 30
        while True:
            reply = listed(database)
            if reply["code"] == 0:
                assert not reply["rows"], reply
                break
            assert reply["code"] == 1401 and monotonic() < deadline, reply
            sleep(0.25)

        with search_collection(setup, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
            if transport == "rest":
                wrong_db = requests.post(
                    f"{app_uri}/v2/vectordb/entities/search",
                    headers={"Authorization": f"Bearer {owner_token}"},
                    json={"dbName": "default", "collectionName": collection, "annsField": "vector",
                          "data": vectors[:1].tolist(), "limit": 1},
                    timeout=10,
                )
                assert wrong_db.status_code == 403 and "PrivilegeSearch" in wrong_db.json()["message"]
            admin.grant_privilege_v2(owner_role, "Search", collection, database, timeout=10)
            expr = "id >= 0"
            deadline = monotonic() + 30
            while True:
                try:
                    search_for_management(app, collection, vectors[:1], expr)
                    break
                except MilvusException as error:
                    assert error.code == 1401 and monotonic() < deadline, error
                    sleep(0.25)
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                result = listed(database)
                assert result["code"] == 0, result
                if result["rows"]:
                    row, = result["rows"]
                    assert (row["kind"], row["user"], row["expr"], row["db"]) == ("Search", owner, expr, database), row
                    break
                assert not call.done(), "Search completed before scoped List observed it"
                sleep(0.02)
            else:
                pytest.fail("List did not find the Search in the non-default database")
            own = management_call(transport, uri, owner_token, "list", collection=collection, db=database)
            assert own["code"] == 0 and [item["id"] for item in own["rows"]] == [row["id"]], own
            default_result = listed("default")
            assert default_result["code"] == 0 and not default_result["rows"], default_result
            assert len(call.result(timeout=90)) == len(vectors)
            final = listed(database)
            assert final["code"] == 0 and not final["rows"], final
