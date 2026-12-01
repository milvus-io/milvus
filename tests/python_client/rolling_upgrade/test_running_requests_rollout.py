"""Forward rollout and restart checks on a CI-provisioned, disposable cluster."""

import importlib
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
import requests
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


@pytest.mark.tags(CaseLabel.L3)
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

    def cancel_search(app, operator, all_vectors, old_count, control=None, control_gate=None):
        vectors = all_vectors[:-1] if control is not None else all_vectors
        reason = f"rollout-cancel-{uuid4().hex}"
        expected_nodes = wait_nodes(operator, old_count)
        unknown = f"unknown_{uuid4().hex}"
        with ThreadPoolExecutor(max_workers=2) as pool, control_gate or nullcontext() as gate:
            peer = None
            if control is not None:
                peer = pool.submit(search_for_management, control, collection, all_vectors, "id > -1")
                if gate is not None:
                    gate.wait_started(timeout=20)
            call = pool.submit(search_for_management, app, collection, vectors, expr)
            deadline = monotonic() + 30
            while monotonic() < deadline:
                snapshot = operator.list_running_requests(collection_name=collection, timeout=10)
                assert {node.node_id for node in snapshot.node_results} == expected_nodes, snapshot
                assert snapshot.complete == (old_count == 0), snapshot
                if old_count:
                    assert all(row.expr == expr for row in snapshot.requests), snapshot
                expected = {expr, "id > -1"} if peer is not None and not old_count else {expr}
                by_expr = {row.expr: row for row in snapshot.requests}
                if set(by_expr) == expected:
                    assert len(snapshot.requests) == len(expected), snapshot
                    request = by_expr[expr]
                    assert request.type == "Search" and request.cancellable
                    if peer is not None:
                        assert not peer.done(), "Control finished before cancellation"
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
            assert canceled.complete == (old_count == 0), canceled
            assert sum(node.answered and not node.unimplemented for node in canceled.node_results) == 2 - old_count, (
                canceled
            )
            assert [row.request_id for row in canceled.canceled] == [request.request_id], canceled
            assert canceled.not_found == [unknown] and not canceled.undetermined, canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            if gate is not None:
                gate.assert_held()
                gate.release()
            if peer is not None:
                hits = peer.result(timeout=90)
                assert len(hits) == len(all_vectors)
                for group in hits:
                    assert [hit["id"] for hit in group] == expected_ids
                    assert [hit["distance"] for hit in group] == expected_distances
        assert not operator.list_running_requests(collection_name=collection, timeout=10).requests

    ledger = {}
    ledger_name = f"{collection}_ledger"

    def check_ledger(app, phase, vector):
        def verify():
            rows = app.query(
                ledger_name, filter="id >= 0", output_fields=["id", "vector"], consistency_level="Strong", timeout=30
            )
            assert {row["id"]: row["vector"] for row in rows} == ledger, phase

        verify()
        key = max(ledger, default=-1) + 1
        result = app.insert(ledger_name, [{"id": key, "vector": vector}], timeout=30)
        assert result["insert_count"] == 1
        ledger[key] = vector
        verify()
        if phase == "old":
            updated = vector[::-1]
            result = app.upsert(ledger_name, [{"id": key, "vector": updated}], timeout=30)
            assert result["upsert_count"] == 1
            ledger[key] = updated
            verify()
            result = app.delete(ledger_name, ids=[key], timeout=30)
            assert result["delete_count"] == 1
            del ledger[key]
            verify()
        app.flush(ledger_name, timeout=60)
        verify()

    def check_write_and_ddl(app, vector):
        name = f"running_requests_upgrade_ddl_{uuid4().hex}"
        try:
            app.create_collection(name, dimension=len(vector), metric_type="L2", timeout=60)
            assert app.has_collection(name, timeout=10)
            result = app.insert(name, [{"id": 1, "vector": vector}], timeout=30)
            assert result["insert_count"] == 1
            app.flush(name, timeout=60)
            assert app.query(name, filter="id == 1", output_fields=["id"], consistency_level="Strong", timeout=30) == [
                {"id": 1}
            ]
        finally:
            app.drop_collection(name, timeout=30)
        assert not app.has_collection(name, timeout=10)

    def rest_data(uri, vector):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        root = f"{uri.rstrip('/')}/v2/vectordb/entities"

        def post(action, payload):
            response = requests.post(
                f"{root}/{action}", headers=headers, json={"collectionName": collection, **payload}, timeout=30
            )
            response.raise_for_status()
            body = response.json()
            assert body["code"] == 0, body
            return body["data"]

        hits = post(
            "search",
            {
                "data": [vector.tolist()],
                "annsField": "vector",
                "limit": TOPK,
                "filter": expr,
                "searchParams": {"metric_type": "L2"},
            },
        )
        rows = post("query", {"filter": "id in [0, 1]", "outputFields": ["id"], "limit": 2})
        return [row["id"] for row in hits], [row["distance"] for row in hits], sorted(row["id"] for row in rows)

    with ExitStack() as initial:
        setup, old_control = clients(initial)
        for app in (setup, old_control):
            version = app.get_server_version(timeout=10).removeprefix("v").split("-", 1)[0]
            assert version == plan["old_version"].removeprefix("v"), version

        with (
            search_collection(setup, collection) as vectors,
            search_collection(setup, ledger_name, rows=8) as ledger_vectors,
        ):
            ledger_vector = ledger_vectors[0].tolist()
            rows = setup.query(
                ledger_name, filter="id >= 0", output_fields=["id", "vector"], consistency_level="Strong", timeout=30
            )
            assert len(rows) == 8
            ledger.update((row["id"], row["vector"]) for row in rows)
            check_ledger(setup, "old", ledger_vector)
            old_rest = rest_data(plan["proxies"][0]["uri"], vectors[0])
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
                new.load_collection(ledger_name, timeout=120)
                provider_name = environ.get("MILVUS_RUNNING_REQUEST_UPGRADE_CHECKPOINT_PROVIDER")
                gate = None
                if provider_name:
                    provider = importlib.import_module(provider_name)
                    node_ids = wait_nodes(new, old_count=1)
                    membership = new.list_running_requests(collection_name=collection, timeout=10)
                    assert {node.node_id for node in membership.node_results} == node_ids
                    old_nodes = [node.node_id for node in membership.node_results if node.unimplemented]
                    assert len(old_nodes) == 1, membership
                    gate = provider.hold_proxy_search(proxy_id=old_nodes[0], collection=collection, nq=len(vectors))
                cancel_search(new, new, vectors, old_count=1, control=old, control_gate=gate)
                check_data(old)
                check_write_and_ddl(old, ledger_vector)
                check_ledger(new, "mixed", ledger_vector)

            rollout(plan["proxies"][1])
            with ExitStack() as upgraded:
                a, b = clients(upgraded)
                a.load_collection(collection, timeout=120)
                check_data(a)
                check_data(b)
                check_write_and_ddl(a, ledger_vector)
                check_ledger(a, "fully upgraded", ledger_vector)
                for item in plan["proxies"]:
                    ids, distances, query_ids = rest_data(item["uri"], vectors[0])
                    assert ids == old_rest[0] and distances == pytest.approx(old_rest[1])
                    assert query_ids == old_rest[2] == [0, 1]
                cancel_search(a, b, vectors, old_count=0, control=b)
                cancel_search(b, a, vectors, old_count=0, control=a)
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
                check_ledger(a, "after restart", ledger_vector)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    fresh = pool.submit(search_for_management, a, collection, vectors, expr)
                    current = wait_for_requests(b, collection, {expr: fresh})[expr]
                    assert current.request_id != old_id
                    result = b.cancel_requests([old_id], timeout=10)
                    assert not result.canceled and not result.undetermined and result.not_found == [old_id], result
                    hits = fresh.result(timeout=90)
                    assert len(hits) == len(vectors)
                    for group in hits:
                        assert [hit["id"] for hit in group] == expected_ids
                        assert [hit["distance"] for hit in group] == expected_distances
                    assert [hit["distance"] for hit in hits[0]] == expected_distances
