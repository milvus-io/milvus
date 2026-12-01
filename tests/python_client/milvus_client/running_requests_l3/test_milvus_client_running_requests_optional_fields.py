"""Access control for running-request operations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from time import monotonic, sleep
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
    "optional",
    [
        pytest.param({}, id="omitted"),
        pytest.param({"user": ""}, id="empty-user"),
        pytest.param({"reason": ""}, id="empty-reason"),
        pytest.param({"user": None}, id="null-user"),
        pytest.param({"reason": None}, id="null-reason"),
        pytest.param(None, id="t03-list-default-and-null"),
        pytest.param("python-owner", id="t08-python-owner"),
    ],
)
def test_rest_optional_cancel_fields_are_self_scoped(host, port, token, optional):
    uri = f"http://{host}:{port}"
    app_uri = uri
    if optional is None or optional == "python-owner":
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
        owner_manager = MilvusClient(uri=uri, token=user_token, dedicated=True)
        cleanup.callback(owner_manager.close)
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
                                    headers={"Authorization": f"Bearer {user_token}"},
                                    json=payload,
                                    timeout=10,
                                )
                                listed.raise_for_status()
                                body = listed.json()
                                assert body["code"] == 0, body
                                data = body["data"]
                                assert len(data["nodeResults"]) == 2 and all(
                                    node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
                                ), data
                                assert [row["requestId"] for row in data["requests"]] == [own_id], (
                                    field,
                                    variant,
                                    data,
                                )
                                assert not own.done() and not other.done()
                    if optional == "python-owner":
                        visible = owner_manager.list_running_requests(collection_name=collection, timeout=10)
                        assert visible.complete and all(row.user == user for row in visible.requests), visible
                        assert [row.request_id for row in visible.requests] == [own_id], visible
                        canceled = owner_manager.cancel_requests([own_id], reason="self", timeout=10)
                        assert [row.request_id for row in canceled.canceled] == [own_id], canceled
                        assert not canceled.not_found and not canceled.undetermined, canceled
                        with pytest.raises(MilvusException) as error:
                            own.result(timeout=90)
                        assert error.value.code == 3002 and "self" in error.value.message
                        actual = other.result(timeout=90)
                        assert [[hit["id"] for hit in hits] for hits in actual] == [
                            [hit["id"] for hit in hits] for hits in baseline
                        ]
                        assert not management_records(admin, collection_name=collection)
                        return
                    response = requests.post(
                        f"{uri}/v2/vectordb/requests/running/cancel",
                        headers={"Authorization": f"Bearer {user_token}"},
                        json={"requestIds": [own_id, other_id], **(optional or {})},
                        timeout=10,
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
