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
    search_collection,
    search_for_management,
)
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import MilvusClient, MilvusException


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
                transport,
                uri,
                f"{user}:{password}",
                "list",
                collection=collection,
                user=owner,
                db=db,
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
                    json={
                        "dbName": "default",
                        "collectionName": collection,
                        "annsField": "vector",
                        "data": vectors[:1].tolist(),
                        "limit": 1,
                    },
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
                    (row,) = result["rows"]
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
