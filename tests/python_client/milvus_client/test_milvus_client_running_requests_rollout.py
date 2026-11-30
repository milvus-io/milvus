"""Forward rollout and restart checks on a CI-provisioned, disposable cluster."""

import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import TOPK, search_collection, search_for_management, wait_for_requests
from pymilvus import MilvusClient, MilvusException


@pytest.fixture
def running_request_upgrade_plan():
    path = environ.get("MILVUS_RUNNING_REQUEST_UPGRADE_PLAN")
    if not path:
        pytest.skip("Requires MILVUS_RUNNING_REQUEST_UPGRADE_PLAN for a disposable cluster")
    plan = json.loads(Path(path).read_text())
    assert plan["disposable_cluster"] is True and plan["namespace"]
    assert plan["new_image"] and len(plan["proxies"]) == 2 and plan["core"]
    entries = [*plan["core"], *plan["proxies"]]
    assert len({item["deployment"] for item in entries}) == len(entries)
    assert len({item["uri"] for item in plan["proxies"]}) == 2
    return plan


@pytest.mark.tags(CaseLabel.ClusterOnly)
def test_running_requests_through_forward_rollout_and_proxy_restart(running_request_upgrade_plan, token):
    plan = running_request_upgrade_plan
    collection = f"running_requests_upgrade_{uuid4().hex}"
    expr = "id >= 0"

    def kubectl(*args, timeout=30):
        subprocess.run(["kubectl", "-n", plan["namespace"], *args], check=True, timeout=timeout)

    def rollout(item, *, restart=False):
        target = f"deployment/{item['deployment']}"
        if restart:
            kubectl("rollout", "restart", target)
        else:
            kubectl("set", "image", target, f"{item['container']}={plan['new_image']}")
        kubectl("rollout", "status", target, "--timeout=300s", timeout=310)

    def clients(resources):
        result = []
        for item in plan["proxies"]:
            app = MilvusClient(uri=item["uri"], token=token, dedicated=True)
            resources.callback(app.close)
            result.append(app)
        return tuple(result)

    def wait_nodes(app, old_count):
        deadline = monotonic() + 120
        while monotonic() < deadline:
            response = app.list_running_requests(collection_name=collection, timeout=10)
            nodes = response.node_results
            if (
                len(nodes) == 2
                and sum(node.unimplemented for node in nodes) == old_count
                and sum(node.answered and not node.unimplemented for node in nodes) == 2 - old_count
            ):
                assert response.complete == (old_count == 0)
                return {node.node_id for node in nodes}
            sleep(1)
        pytest.fail(f"Proxy membership did not converge with {old_count} old Proxy nodes")

    def cancel_search(app, operator, vectors, old_count):
        reason = f"rollout-cancel-{uuid4().hex}"
        expected_nodes = wait_nodes(operator, old_count)
        unknown = f"unknown_{uuid4().hex}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                snapshot = operator.list_running_requests(collection_name=collection, timeout=10)
                assert {node.node_id for node in snapshot.node_results} == expected_nodes, snapshot
                assert snapshot.complete == (old_count == 0), snapshot
                if snapshot.requests:
                    assert len(snapshot.requests) == 1 and snapshot.requests[0].expr == expr, snapshot
                    request = snapshot.requests[0]
                    assert request.type == "Search" and request.cancellable
                    break
                if call.done():
                    call.result()
                    pytest.fail("Search completed before upgrade-phase List captured it")
                sleep(0.02)
            else:
                pytest.fail("List did not capture the upgrade-phase Search")
            canceled = operator.cancel_requests([request.request_id, unknown], reason=reason, timeout=10)
            assert {node.node_id for node in canceled.node_results} == expected_nodes, canceled
            assert sum(node.unimplemented for node in canceled.node_results) == old_count, canceled
            assert [row.request_id for row in canceled.canceled] == [request.request_id], canceled
            assert canceled.not_found == [unknown] and not canceled.undetermined, canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
        assert not operator.list_running_requests(collection_name=collection, timeout=10).requests

    with ExitStack() as initial:
        setup, old_control = clients(initial)
        for app in (setup, old_control):
            version = app.get_server_version(timeout=10).removeprefix("v").split("-", 1)[0]
            assert version == plan["old_version"].removeprefix("v"), version

        with search_collection(setup, collection) as vectors:
            baseline = search_for_management(setup, collection, vectors[:1], expr)[0]
            assert len(baseline) == TOPK
            expected_ids = [hit["id"] for hit in baseline]
            expected_distances = pytest.approx([hit["distance"] for hit in baseline])

            def check_data(app):
                hits = search_for_management(app, collection, vectors[:1], expr)[0]
                assert [hit["id"] for hit in hits] == expected_ids
                assert [hit["distance"] for hit in hits] == expected_distances
                rows = app.query(collection, filter="id in [0, 1]", output_fields=["id"], timeout=30)
                assert sorted(row["id"] for row in rows) == [0, 1]

            for item in plan["core"]:
                rollout(item)
            rollout(plan["proxies"][0])
            with ExitStack() as mixed:
                new, old = clients(mixed)
                new.load_collection(collection, timeout=120)
                cancel_search(new, new, vectors, old_count=1)
                check_data(old)

            rollout(plan["proxies"][1])
            with ExitStack() as upgraded:
                a, b = clients(upgraded)
                a.load_collection(collection, timeout=120)
                check_data(a)
                check_data(b)
                cancel_search(a, b, vectors, old_count=0)
                cancel_search(b, a, vectors, old_count=0)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    prior = pool.submit(search_for_management, a, collection, vectors, expr)
                    old_id = wait_for_requests(b, collection, {expr: prior})[expr].request_id
                    rollout(plan["proxies"][0], restart=True)
                    try:
                        prior.result(timeout=90)
                    except MilvusException as error:
                        assert error.code != 3002, error
                wait_nodes(b, old_count=0)

            with ExitStack() as restarted:
                a, b = clients(restarted)
                wait_nodes(b, old_count=0)
                check_data(a)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    fresh = pool.submit(search_for_management, a, collection, vectors, expr)
                    current = wait_for_requests(b, collection, {expr: fresh})[expr]
                    assert current.request_id != old_id
                    result = b.cancel_requests([old_id], timeout=10)
                    assert not result.canceled and not result.undetermined and result.not_found == [old_id], result
                    hits = fresh.result(timeout=90)
                    assert len(hits) == len(vectors)
                    assert [hit["id"] for hit in hits[0]] == expected_ids
                    assert [hit["distance"] for hit in hits[0]] == expected_distances
