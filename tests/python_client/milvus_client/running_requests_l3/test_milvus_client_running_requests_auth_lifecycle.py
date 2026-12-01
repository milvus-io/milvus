"""T08: disable authorization on both Proxies and restore it after the test."""

import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import search_collection, search_for_management
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L3)
def test_running_requests_authorization_lifecycle(token):
    path = environ.get("MILVUS_RUNNING_REQUEST_AUTH_PLAN")
    if not path:
        pytest.skip("Requires a dedicated two-Proxy authorization lifecycle plan")
    assert not environ.get("PYTEST_XDIST_WORKER"), "Run the auth lifecycle serially"
    plan = json.loads(Path(path).read_text())
    assert plan["disposable_cluster"] is True
    namespace, configmap, key = (plan[name] for name in ("namespace", "configmap", "config_key"))
    uris, deployments = plan["proxy_uris"], plan["proxy_deployments"]
    assert namespace and configmap and key and len(set(uris)) == 2 and deployments
    assert environ.get("MILVUS_RUNNING_REQUEST_GO_MANAGEMENT"), "Go management worker is required"
    assert token

    def kubectl(*args, stdin=None, timeout=30):
        return subprocess.run(
            ["kubectl", "-n", namespace, *args],
            input=stdin,
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        ).stdout

    def configuration():
        return json.loads(kubectl("get", "configmap", configmap, "-o", "json"))["data"][key]

    def replace(expected, value):
        pointer = "/data/" + key.replace("~", "~0").replace("/", "~1")
        patch = [{"op": "test", "path": pointer, "value": expected}, {"op": "replace", "path": pointer, "value": value}]
        kubectl("patch", "configmap", configmap, "--type=json", "--patch-file=/dev/stdin", stdin=json.dumps(patch))
        assert configuration() == value

    def restart():
        kubectl("rollout", "restart", "deployment", *deployments)
        for deployment in deployments:
            kubectl("rollout", "status", f"deployment/{deployment}", "--timeout=300s", timeout=310)

    operator_resource = plan.get("milvus_resource")

    def operator_state():
        resource = json.loads(kubectl("get", "milvus", operator_resource, "-o", "json"))
        security = resource["spec"].get("config", {}).get("common", {}).get("security", {})
        return resource["metadata"]["resourceVersion"], security.get("authorizationEnabled")

    def set_operator_state(expected, value, rendered):
        version, current = operator_state()
        assert current is expected, "Operator authorization setting changed outside this test"
        patch = {
            "metadata": {"resourceVersion": version},
            "spec": {"config": {"common": {"security": {"authorizationEnabled": value}}}},
        }
        kubectl(
            "patch", "milvus", operator_resource, "--type=merge", "--patch-file=/dev/stdin", stdin=json.dumps(patch)
        )
        deadline = monotonic() + 180
        rendered_value = "true" if rendered else "false"
        while monotonic() < deadline:
            if re.search(rf"(?m)^\s*authorizationEnabled:\s*{rendered_value}[ \t]*(?:#.*)?$", configuration()):
                return
            sleep(1)
        pytest.fail(f"Operator did not render authorizationEnabled={rendered_value}")

    original = configuration()
    disabled, count = re.subn(
        r"(?m)^([ \t]*authorizationEnabled:[ \t]*)true([ \t]*(?:#.*)?)$", r"\g<1>false\2", original
    )
    assert count == 1, "Expected exactly one enabled authorization setting"
    original_operator_value = None
    if operator_resource:
        _, original_operator_value = operator_state()
        assert original_operator_value is None or original_operator_value is True
    suffix = uuid4().hex[:12]
    collection = f"running_requests_auth_{suffix}"
    owner, operator, role = (f"rr_{name}_{suffix}" for name in ("owner", "operator", "role"))
    password = f"Qa7{suffix}"
    owner_token, operator_token = f"{owner}:{password}", f"{operator}:{password}"
    reason = f"t08-{suffix}"

    def ready(enabled):
        deadline = monotonic() + 60
        while monotonic() < deadline:
            try:
                anonymous = [management_call("rest", uri, "", "list") for uri in uris]
                assert [reply["code"] for reply in anonymous] == ([401, 401] if enabled else [0, 0])
                views = [management_call("rest", uri, token if enabled else "", "list") for uri in uris]
                assert all(view["code"] == 0 and len(view["nodes"]) == 2 for view in views)
                assert views[0]["nodes"] == views[1]["nodes"]
                return views[0]["nodes"]
            except AssertionError:
                sleep(0.5)
        pytest.fail(f"Both Proxies did not converge to authorizationEnabled={enabled}")

    def denied(transport, uri, target):
        listed = management_call(transport, uri, operator_token, "list", collection=collection, user=owner)
        canceled = management_call(transport, uri, operator_token, "cancel", ids=[target], user=owner)
        assert listed["code"] == 1401 and "ListRunningRequests" in listed["message"]
        assert canceled["code"] == 1401 and "CancelRequests" in canceled["message"]

    def exercise(transport, enabled, nodes, vectors):
        def listed():
            reply = management_call(
                transport, uris[1], token if enabled else operator_token, "list", collection=collection, user=owner
            )
            assert reply["code"] == 0 and reply["nodes"] == nodes
            return reply["rows"]

        with closing(MilvusClient(uris[0], token=owner_token, dedicated=True)) as app, ThreadPoolExecutor(1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, "id >= 0")
            deadline = monotonic() + 30
            while monotonic() < deadline and not call.done():
                rows = listed()
                if rows:
                    assert len(rows) == 1 and rows[0]["kind"] == "Search" and rows[0]["user"] == owner
                    target = rows[0]["id"]
                    break
                sleep(0.02)
            else:
                pytest.fail("List did not capture the owner's request")
            if enabled:
                denied(transport, uris[1], target)
                assert len(call.result(timeout=90)) == len(vectors)
            else:
                reply = management_call(
                    transport, uris[1], operator_token, "cancel", ids=[target], user=owner, reason=reason
                )
                assert reply["nodes"] == nodes and [row["id"] for row in reply["rows"]] == [target]
                assert not reply["not_found"] and not reply["undetermined"]
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
            assert all(row["id"] != target for row in listed())

    with ExitStack() as stack:
        admin = stack.enter_context(closing(MilvusClient(uris[0], token=token, dedicated=True)))
        vectors = stack.enter_context(search_collection(admin, collection))
        admin.create_role(role, timeout=10)
        stack.callback(admin.drop_role, role, timeout=10)
        for name in (owner, operator):
            admin.create_user(name, password, timeout=10)
            stack.callback(admin.drop_user, name, timeout=10)
        admin.grant_role(owner, role, timeout=10)
        stack.callback(admin.revoke_role, owner, role, timeout=10)
        admin.grant_privilege_v2(role, "Search", collection, db_name="default", timeout=10)
        stack.callback(admin.revoke_privilege_v2, role, "Search", collection, db_name="default", timeout=10)
        nodes = ready(True)
        for transport in ("rest", "go"):
            exercise(transport, True, nodes, vectors)

        try:
            if operator_resource:
                set_operator_state(original_operator_value, False, rendered=False)
            else:
                replace(original, disabled)
            restart()
            nodes = ready(False)
            for transport in ("rest", "go"):
                exercise(transport, False, nodes, vectors)
        finally:
            if operator_resource:
                _, current = operator_state()
                assert current is False or current is original_operator_value
                set_operator_state(current, original_operator_value, rendered=True)
            else:
                current = configuration()
                if current == disabled:
                    replace(disabled, original)
                else:
                    assert current == original, "Authorization config changed outside this test"
            restart()
            ready(True)
            for transport in ("rest", "go"):
                for uri in uris:
                    denied(transport, uri, f"missing_{suffix}")
