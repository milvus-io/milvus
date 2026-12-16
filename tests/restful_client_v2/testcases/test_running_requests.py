"""Running-request REST lifecycle, filtering, and wire contracts."""

import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from secrets import token_urlsafe
from time import monotonic, sleep, time
from urllib.parse import urlsplit
from uuid import uuid4

import grpc
import numpy as np
import pytest
import requests
from pymilvus import MilvusClient, MilvusException
from utils.constant import CaseLabel

NQ = 16_384
TOPK = 10


@pytest.fixture(scope="module")
def running_requests_connection(request):
    return request.config.getoption("--endpoint"), request.config.getoption("--token")


@pytest.fixture(scope="module")
def rest(running_requests_connection):
    return running_requests_rest_client(*running_requests_connection)


def running_requests_rest_client(endpoint, token):
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(path, payload, timeout=10, *, allow_int64=False, trace_id=None):
        trace_headers = {"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-00"} if trace_id else {}
        response = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
            data=json.dumps(payload, separators=(",", ":")),
            headers={
                "Content-Type": "application/json",
                **headers,
                **trace_headers,
                "Accept-Type-Allow-Int64": str(allow_int64).lower(),
            },
            timeout=timeout,
            # Preserve the configured identity even when Requests finds netrc credentials.
            auth=lambda request: request,
            allow_redirects=False,
        )
        assert response.status_code == 200, (path, response.status_code, response.text)
        body = response.json()
        assert isinstance(body, dict) and type(body.get("code")) is int, (path, body)
        if body["code"] != 0:
            message = body.get("message")
            assert isinstance(message, str) and message.strip(), (path, body)
            if body["code"] == 1801:
                # A missing HTTP body also returns 1801, without testing the supplied field type.
                # These calls encode valid JSON. A syntax error does not exercise field binding.
                assert not any(
                    marker in message.lower()
                    for marker in (
                        "request body should be nil",
                        "unexpected eof",
                        "invalid character",
                        "unexpected end of json",
                    )
                ), (path, body)
        arrays = {
            "requests/running/list": ("requests", "nodeResults"),
            "requests/running/cancel": ("canceled", "notFound", "undetermined", "nodeResults"),
        }.get(path)
        if arrays and body["code"] == 0:
            data = body["data"]
            assert isinstance(data, dict), (path, data)
            for field in arrays:
                assert isinstance(data.get(field), list), (path, field, data)
            rows = data["requests"] if path == "requests/running/list" else data["canceled"]
            node_ids = {node["nodeId"] for node in data["nodeResults"]}
            seen = set()
            for row in rows:
                for field in (
                    "requestId",
                    "type",
                    "dbName",
                    "collectionName",
                    "user",
                    "clientAddr",
                    "expr",
                    "state",
                    "traceId",
                ):
                    assert isinstance(row.get(field), str), (path, field, row)
                assert type(row.get("cancellable")) is bool, (path, row)
                for field in ("proxyId", "nq", "topk", "startTimeMs", "queuedMs", "elapsedMs"):
                    assert type(row.get(field)) is int and row[field] >= 0, (path, field, row)
                assert row["startTimeMs"] > 0, (path, row)
                assert row["requestId"] and row["proxyId"] in node_ids, (path, row)
                if path == "requests/running/list":
                    assert row["requestId"] not in seen, row
                    seen.add(row["requestId"])
                    for field in ("collectionName", "dbName", "user"):
                        if payload.get(field):
                            assert row[field] == payload[field], (field, row)
                    assert row["elapsedMs"] >= (payload.get("minElapsedMs") or 0), row
                if row["state"] == "Queued":
                    assert row["queuedMs"] == 0, (path, row)
                tasks = row["taskIds"]
                assert isinstance(tasks, list), (path, row)
                for task in tasks:
                    if allow_int64:
                        assert type(task) is int and 0 < task < 2**63, (path, task)
                    else:
                        assert isinstance(task, str) and re.fullmatch(r"[1-9][0-9]{0,18}", task), (path, task)
                        assert int(task) < 2**63, (path, task)
                assert len(tasks) == len(set(tasks)), (path, "duplicate task IDs", tasks)
                if row["state"] == "Running":
                    assert tasks, (path, row)
        return body

    return post


def sdk_endpoint_for_rest(endpoint):
    """Use the REST port for SDK calls. PyMilvus defaults to 19530 for HTTP without a port."""
    parsed = urlsplit(endpoint)
    if parsed.port is not None:
        return endpoint
    port = 443 if parsed.scheme == "https" else 80
    return parsed._replace(netloc=f"{parsed.netloc}:{port}").geturl()


def successful(post, path, payload, timeout=10):
    body = post(path, payload, timeout)
    assert body["code"] == 0, body
    return body["data"]


@pytest.fixture(scope="module")
def single_proxy_id(rest):
    data = successful(rest, "requests/running/list", {"collectionName": f"missing_{uuid4().hex}"})
    nodes = data["nodeResults"]
    ids = [answered_node_id(node) for node in nodes]
    assert len(set(ids)) == len(ids), data
    if len(ids) > 1:
        pytest.skip("Requires a single Proxy")
    return single_node_id(data)


def single_node_id(data):
    nodes = data["nodeResults"]
    assert len(nodes) == 1, data
    return answered_node_id(nodes[0])


def answered_node_id(node):
    assert type(node["code"]) is int and node["code"] == 0 and node["message"] == "", node
    assert node["unimplemented"] is False, node
    assert type(node["nodeId"]) is int and node["nodeId"] > 0, node
    return node["nodeId"]


def search_summary(outcome):
    # A successful response can contain over 160,000 hits.
    return {
        "code": outcome["code"],
        "hits": len(outcome["data"]) if isinstance(outcome.get("data"), list) else None,
        "groups": len(outcome["topks"]) if isinstance(outcome.get("topks"), list) else None,
        "message": str(outcome.get("message", ""))[:256],
    }


def check_search_identity(row, collection, node_id, expr):
    assert row["requestId"] and re.fullmatch(r"[0-9a-f]{32}", row["traceId"]), row
    assert row["type"] == "Search" and row["expr"] == expr, row
    assert row["collectionName"] == collection and row["dbName"] == "default", row
    assert row["proxyId"] == node_id and row["cancellable"] is True, row
    assert row["state"] in ("Queued", "Running"), row
    assert (row["nq"], row["topk"]) == (NQ, TOPK), row


def check_live_snapshot(previous, current):
    # Changing the observer must not change the Search owner or reset its progress.
    for field in (
        "requestId",
        "user",
        "traceId",
        "proxyId",
        "dbName",
        "collectionName",
        "clientAddr",
        "startTimeMs",
        "type",
        "expr",
        "nq",
        "topk",
    ):
        assert type(current[field]) is type(previous[field]) and current[field] == previous[field], (
            field,
            previous,
            current,
        )
    assert current["cancellable"] is True and current["state"] in ("Queued", "Running"), current
    assert current["elapsedMs"] >= previous["elapsedMs"], (previous, current)
    # Wire types are checked when decoding. Compare exact IDs even when the int64 header changes.
    assert set(map(int, previous["taskIds"])) <= set(map(int, current["taskIds"])), (previous, current)
    if previous["state"] == "Running":
        assert current["state"] == "Running" and current["queuedMs"] == previous["queuedMs"], (previous, current)


@contextmanager
def rest_workload_slot(tmp_path_factory):
    # Local xdist workers share a parent basetemp even under the default scheduler.
    path = tmp_path_factory.getbasetemp().parent / "running-requests-rest-workload.lock"
    with path.open("a") as slot:
        deadline = monotonic() + 240
        while monotonic() < deadline:
            try:
                flock(slot, LOCK_EX | LOCK_NB)
            except BlockingIOError:
                sleep(0.05)
            else:
                yield
                return
        pytest.fail("Timed out waiting for the REST running-request workload slot")


@pytest.fixture(autouse=True)
def isolate_rest_search_workload(request, tmp_path_factory):
    if hasattr(request.config, "workerinput") and "rest_search_workload" in request.fixturenames:
        with rest_workload_slot(tmp_path_factory):
            yield
    else:
        yield


@pytest.fixture(scope="module")
def rest_search_workload(rest, request, single_proxy_id, tmp_path_factory):
    if hasattr(request.config, "workerinput"):
        with rest_workload_slot(tmp_path_factory):
            return prepare_rest_search_workload(rest, request, single_proxy_id)
    return prepare_rest_search_workload(rest, request, single_proxy_id)


def prepare_rest_search_workload(rest, request, single_proxy_id):
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collectionName": collection}
    node_id = single_proxy_id

    def cleanup():
        reply = rest("collections/drop", filters, timeout=60)
        assert reply["code"] in (0, 100), reply

    request.addfinalizer(cleanup)
    successful(
        rest,
        "collections/create",
        {
            "collectionName": collection,
            "consistencyLevel": "Strong",
            "schema": {
                "autoId": False,
                "enableDynamicField": False,
                "fields": [
                    {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "128"}},
                ],
            },
            "indexParams": [
                {"fieldName": "vector", "indexName": "vector_index", "indexType": "FLAT", "metricType": "L2"},
            ],
        },
        timeout=120,
    )
    generator = np.random.default_rng(1113)
    inserted_vectors = np.empty((30_000, 128), dtype=np.float32)
    batch_size = 5000
    for start in range(0, len(inserted_vectors), batch_size):
        batch = inserted_vectors[start : start + batch_size]
        batch[:] = generator.random(batch.shape, dtype=np.float32)
        vectors = batch.tolist()
        inserted = successful(
            rest,
            "entities/insert",
            {**filters, "data": [{"id": start + i, "vector": v} for i, v in enumerate(vectors)]},
            timeout=60,
        )
        assert type(inserted["insertCount"]) is int and inserted["insertCount"] == len(batch), start
        # The fixture sends Accept-Type-Allow-Int64=false. Do not require insertion order.
        ids = inserted["insertIds"]
        assert isinstance(ids, list) and len(ids) == len(batch), start
        assert set(ids) == {str(pk) for pk in range(start, start + len(batch))}, start
    successful(rest, "collections/flush", filters, timeout=120)
    successful(rest, "collections/load", filters, timeout=120)
    deadline = monotonic() + 120
    while successful(rest, "collections/get_load_state", filters)["loadState"] != "LoadStateLoaded":
        assert monotonic() < deadline, "Collection did not load"
        sleep(0.5)

    vectors = generator.random((NQ, 128), dtype=np.float32).astype("float64").round(6).tolist()
    # Use two distinguishable probes for the operator's completed Search.
    expected = []
    for vector in vectors[:2]:
        probe = np.asarray(vector, dtype=np.float32).astype(np.float64)
        distances = np.empty(len(inserted_vectors), dtype=np.float64)
        for start in range(0, len(inserted_vectors), batch_size):
            batch = slice(start, start + batch_size)
            differences = inserted_vectors[batch] - probe
            distances[batch] = np.einsum("ij,ij->i", differences, differences)
        top_ids = np.argsort(distances)[:TOPK]
        expected.append(([str(pk) for pk in top_ids], distances[top_ids]))
    assert expected[0][0] != expected[1][0]
    return filters, node_id, vectors, expected


@pytest.mark.tags(CaseLabel.L1)
def test_list_empty_result_and_cancel_unknown_id(rest, single_proxy_id):
    missing = f"unknown_{uuid4().hex}"
    listed = successful(rest, "requests/running/list", {"collectionName": missing})
    assert listed["requests"] == [], listed
    node_id = single_proxy_id
    assert single_node_id(listed) == node_id
    canceled = successful(rest, "requests/running/cancel", {"requestIds": [missing]})
    assert single_node_id(canceled) == node_id
    assert canceled["notFound"] == [missing], canceled
    assert canceled["canceled"] == canceled["undetermined"] == [], canceled


def assert_binding_error(result, invalid_field):
    assert result["code"] == 1801, result
    # Some JSON decoders give a generic error. If they name a field, it must be the one under test.
    field = re.search(r"Go struct field [^. ]+\.(\w+) of type", result["message"])
    if field:
        assert field[1].lower() == invalid_field.lower(), result


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    ("method", "payload", "code", "invalid_field"),
    [
        pytest.param("list", {"collectionName": {}}, 1801, "collectionName", id="list-collection-type"),
        pytest.param("list", {"minElapsedMs": "1"}, 1801, "minElapsedMs", id="list-elapsed-type"),
        pytest.param("cancel", {}, 1802, "requestIds", id="cancel-missing-ids"),
        pytest.param("cancel", {"requestIds": []}, 1101, "requestIds", id="cancel-empty-ids"),
        pytest.param("cancel", {"requestIds": [123]}, 1801, "requestIds", id="cancel-id-type"),
        pytest.param("cancel", {"requestIds": None}, 1802, "requestIds", id="cancel-null-ids"),
        pytest.param("cancel", {"requestIds": "id"}, 1801, "requestIds", id="cancel-non-array-ids"),
        pytest.param("cancel", {"requestIds": ["unknown"], "reason": 123}, 1801, "reason", id="cancel-numeric-reason"),
        pytest.param("cancel", {"requestIds": ["unknown"], "user": {}}, 1801, "user", id="cancel-object-user"),
    ],
)
def test_list_cancel_invalid_input(rest, method, payload, code, invalid_field):
    result = rest(f"requests/running/{method}", payload)
    if code == 1801:
        assert_binding_error(result, invalid_field)
    else:
        assert result["code"] == code, result
        assert invalid_field.lower() in result["message"].replace("_", "").lower(), result


@pytest.mark.tags(CaseLabel.L0)
@pytest.mark.xdist_group("test_running_requests_workload")
@pytest.mark.parametrize(
    "cancel_user",
    [
        pytest.param("own", id="own-request"),
        pytest.param("explicit", id="cross-user-filter"),
        pytest.param("omitted", id="cross-user-omitted"),
    ],
)
def test_rest_search_cancel_lifecycle(rest, rest_search_workload, running_requests_connection, cancel_user):
    cross_user = cancel_user != "own"
    filters, node_id, vectors, expected = rest_search_workload
    collection = filters["collectionName"]
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"rest-cancel-{uuid4().hex}"
    endpoint, admin_token = running_requests_connection

    def explicit_user(token):
        # Opaque keys do not tell us the caller's username.
        user, _, password = (token or "").partition(":")
        return user if user and password else None

    def provision_operator(cleanup):
        operator_token = os.getenv("MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN")
        if operator_token:
            return running_requests_rest_client(endpoint, operator_token), explicit_user(operator_token)
        probe = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/requests/running/list",
            json={"collectionName": f"missing_{uuid4().hex}"},
            timeout=10,
            auth=lambda request: request,
            allow_redirects=False,
        )
        if probe.status_code == 200 and probe.json().get("code") == 0:
            pytest.skip(
                "Cross-user REST test requires authorization enabled or MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"
            )
        assert probe.status_code == 401, (
            f"Expected 401 from unauthenticated running/list when auth is enabled, got {probe.status_code}: {probe.text}"
        )
        suffix = uuid4().hex[:12]
        user, role = f"rr_rest_op_{suffix}", f"rr_rest_role_{suffix}"
        password = f"Rr_{token_urlsafe(24)}!"
        role_description = f"running requests E2E owner {uuid4().hex}"
        admin = MilvusClient(uri=sdk_endpoint_for_rest(endpoint), token=admin_token, dedicated=True)
        cleanup.callback(admin.close)
        state = {"role": False, "uncertain_role": False, "user": False, "uncertain_user": False, "binding": False}

        def cleanup_named_resource(active_key, uncertain_key, target_name, list_fn, drop_fn):
            if not state[active_key]:
                return
            if target_name in list_fn(timeout=10):
                drop_fn(target_name, timeout=10)
                return
            if state[uncertain_key]:
                deadline = monotonic() + 5
                while monotonic() < deadline:
                    sleep(0.25)
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        break
                    if target_name in list_fn(timeout=min(10, max(0.5, remaining))):
                        drop_fn(target_name, timeout=10)
                        return

        def cleanup_role():
            cleanup_named_resource("role", "uncertain_role", role, admin.list_roles, admin.drop_role)

        def cleanup_user():
            cleanup_named_resource("user", "uncertain_user", user, admin.list_users, admin.drop_user)

        def cleanup_binding():
            if state["binding"] and user in admin.list_users(timeout=10) and role in admin.list_roles(timeout=10):
                admin.revoke_role(user, role, timeout=10)

        granted_privileges = set()

        def cleanup_privilege(privilege, obj, db_name):
            if (privilege, obj, db_name) in granted_privileges and role in admin.list_roles(timeout=10):
                admin.revoke_privilege_v2(role, privilege, obj, db_name=db_name, timeout=10)

        pending_resource = "role"
        current_privilege = None
        try:
            state["role"] = True
            state["uncertain_role"] = True
            cleanup.callback(cleanup_role)
            admin.create_role(role, description=role_description, timeout=10)
            state["uncertain_role"] = False

            pending_resource = "user"
            state["user"] = True
            state["uncertain_user"] = True
            cleanup.callback(cleanup_user)
            admin.create_user(user, password, timeout=10)
            state["uncertain_user"] = False

            pending_resource = "binding"
            state["binding"] = True
            cleanup.callback(cleanup_binding)
            admin.grant_role(user, role, timeout=10)

            pending_resource = None
            for privilege, obj, db_name in (
                ("Search", collection, "default"),
                ("ListRunningRequests", "*", "*"),
                ("CancelRequests", "*", "*"),
            ):
                current_privilege = (privilege, obj, db_name)
                granted_privileges.add(current_privilege)
                cleanup.callback(cleanup_privilege, privilege, obj, db_name)
                admin.grant_privilege_v2(role, privilege, obj, db_name=db_name, timeout=10)
            current_privilege = None
        except (MilvusException, grpc.RpcError) as error:
            if isinstance(error, MilvusException) and error.code == 1100:
                if pending_resource == "role":
                    # A retry can report a duplicate after the original CreateRole committed.
                    state["role"] = False
                    if role in admin.list_roles(timeout=10):
                        state["role"] = admin.describe_role(role, timeout=10)["description"] == role_description
                elif pending_resource == "user":
                    state["user"] = False
            denied = (
                error.code() == grpc.StatusCode.PERMISSION_DENIED
                if isinstance(error, grpc.RpcError)
                else error.code == 1401
            )
            if denied:
                if pending_resource is not None:
                    state[pending_resource] = False
                    if pending_resource in ("role", "user"):
                        state[f"uncertain_{pending_resource}"] = False
                if current_privilege is not None:
                    granted_privileges.discard(current_privilege)
                pytest.skip("Cross-user REST test requires admin --token or MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN")
            raise
        operator_token = f"{user}:{password}"
        probe_headers = {"Authorization": f"Bearer {operator_token}"}
        deadline = monotonic() + 30
        while monotonic() < deadline:
            probe_user = f"other_{uuid4().hex}"
            list_check = requests.post(
                f"{endpoint.rstrip('/')}/v2/vectordb/requests/running/list",
                json={"collectionName": f"missing_{uuid4().hex}", "user": probe_user},
                headers=probe_headers,
                timeout=10,
                auth=lambda request: request,
                allow_redirects=False,
            )
            cancel_check = requests.post(
                f"{endpoint.rstrip('/')}/v2/vectordb/requests/running/cancel",
                json={"requestIds": [f"missing_{uuid4().hex}"], "user": probe_user},
                headers=probe_headers,
                timeout=10,
                auth=lambda request: request,
                allow_redirects=False,
            )
            if (
                list_check.status_code == 200
                and list_check.json().get("code") == 0
                and cancel_check.status_code == 200
                and cancel_check.json().get("code") == 0
            ):
                return running_requests_rest_client(endpoint, operator_token), user
            sleep(0.25)
        pytest.fail("Temporary cross-user REST operator privileges did not propagate within 30 seconds")

    def search(data, *, client=rest, expression=expr, trace_id=None):
        return client(
            "entities/search",
            {**filters, "data": data, "annsField": "vector", "filter": expression, "limit": TOPK},
            timeout=90,
            trace_id=trace_id,
        )

    def records(client=rest, **extra):
        listed = successful(client, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"]

    def check_search(outcome, nq):
        assert outcome["code"] == 0, search_summary(outcome)
        topks, hits = outcome.get("topks"), outcome.get("data")
        assert isinstance(topks, list) and len(topks) == nq, search_summary(outcome)
        assert all(type(k) is int and k == TOPK for k in topks), search_summary(outcome)
        assert isinstance(hits, list) and len(hits) == nq * TOPK, search_summary(outcome)
        for slot in range(nq):
            expected_ids, distances = expected[slot % len(expected)]
            group = hits[slot * TOPK : (slot + 1) * TOPK]
            assert [hit["id"] for hit in group] == expected_ids, slot
            scores = [hit["distance"] for hit in group]
            assert scores == pytest.approx(distances, abs=1e-4), slot

    def observe(call, client, expression, trace_id):
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records(client) if row["expr"] == expression]
            if matches:
                (row,) = matches
                check_search_identity(row, collection, node_id, expression)
                assert row["traceId"] == trace_id, row
                return row
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.01)
        pytest.fail("List did not capture REST Search")

    with ExitStack() as cleanup, ThreadPoolExecutor(max_workers=1) as pool:
        operator, expected_user = provision_operator(cleanup) if cross_user else (rest, None)
        if cross_user:
            operator_expr = f"({expr}) and id >= 0"
            probes = [vectors[i % len(expected)] for i in range(NQ)]
            operator_trace = uuid4().hex
            operator_call = pool.submit(
                search, probes, client=operator, expression=operator_expr, trace_id=operator_trace
            )
            operator_row = observe(operator_call, operator, operator_expr, operator_trace)
            operator_user = operator_row["user"]
            assert isinstance(operator_user, str) and operator_user
            if expected_user is not None:
                assert operator_user == expected_user
            operator_outcome = operator_call.result(timeout=95)
            check_search(operator_outcome, NQ)
            # Release the full NQ x TopK response before submitting the next large Search.
            del operator_outcome, operator_call
        owner_trace = uuid4().hex
        call = pool.submit(search, vectors, trace_id=owner_trace)
        row = observe(call, rest, expr, owner_trace)
        request_id = row["requestId"]
        cancel_payload = {"requestIds": [request_id], "reason": reason}
        last_seen = row
        if cross_user:
            assert isinstance(row["user"], str) and row["user"]
            assert request_id != operator_row["requestId"], "Completed operator Search ID was reused"
            expected_owner = explicit_user(admin_token)
            if expected_owner:
                assert row["user"] == expected_owner
            assert row["user"] != operator_user, "Cross-user test requires two distinct authenticated users"
            wrong_user = f"nonmatching-{uuid4().hex}"
            excluded = successful(operator, "requests/running/list", {**filters, "user": wrong_user})
            assert single_node_id(excluded) == node_id
            assert not excluded["requests"], excluded
            missed = successful(
                operator,
                "requests/running/cancel",
                {"requestIds": [request_id], "user": wrong_user, "reason": f"wrong-user-{uuid4().hex}"},
            )
            assert single_node_id(missed) == node_id
            assert missed["notFound"] == [request_id] and missed["canceled"] == missed["undetermined"] == [], missed
            (still_running,) = records()
            check_live_snapshot(row, still_running)
            visible = successful(operator, "requests/running/list", {**filters, "user": row["user"]})
            assert single_node_id(visible) == node_id
            (last_seen,) = visible["requests"]
            check_live_snapshot(still_running, last_seen)
            if cancel_user == "explicit":
                for optional in ({}, {"user": ""}, {"user": None}):
                    (observed,) = records(operator, **optional)
                    check_live_snapshot(last_seen, observed)
                    last_seen = observed
                cancel_payload["user"] = row["user"]
        assert not call.done(), "Search completed before Cancel"
        canceled = successful(operator, "requests/running/cancel", cancel_payload)
        assert single_node_id(canceled) == node_id
        (snapshot,) = canceled["canceled"]
        assert snapshot["requestId"] == request_id, canceled
        check_live_snapshot(last_seen, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        # The owner may only see its own requests. Check both users before disposing of the operator.
        remaining = records(operator)
        assert not remaining, remaining
    check_search(search(vectors[:1]), 1)
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("invalid_first", [False, True], ids=["valid-first", "invalid-first"])
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_malformed_cancel_batch_preserves_live_request(rest, rest_search_workload, invalid_first):
    filters, node_id, vectors, _ = rest_search_workload
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr]
            if matches:
                assert len(matches) == 1, matches
                row = matches[0]
                check_search_identity(row, filters["collectionName"], node_id, expr)
                request_id = row["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")

        ids = [123, request_id] if invalid_first else [request_id, 123]
        rejected = rest("requests/running/cancel", {"requestIds": ids, "reason": f"malformed-{uuid4().hex}"})
        assert_binding_error(rejected, "requestIds")
        (still_running,) = [row for row in records() if row["requestId"] == request_id]
        check_live_snapshot(row, still_running)
        assert not call.done(), "Search completed during malformed batch validation"

        reason = f"valid-cancel-{uuid4().hex}"
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(canceled) == node_id
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        check_live_snapshot(still_running, canceled["canceled"][0])
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    "payload",
    [{"dbName": 1}, {"user": 1}],
    ids=["database-type", "user-type"],
)
def test_rest_list_rejects_additional_invalid_filter_types(rest, payload):
    (invalid_field,) = payload
    assert_binding_error(rest("requests/running/list", payload), invalid_field)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_list_live_request_snapshot_and_elapsed_filter(rest, rest_search_workload):
    filters, node_id, vectors, _ = rest_search_workload
    expr = "id >= 0"

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        submitted_ms = time() * 1000
        submitted = monotonic()
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            first_begin = monotonic()
            matches = [row for row in records() if row["expr"] == expr and row["state"] == "Running"]
            first_end = monotonic()
            first_wall_ms = time() * 1000
            if matches:
                assert len(matches) == 1, matches
                first = matches[0]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Search with positive elapsed time")

        request_id = first["requestId"]
        assert isinstance(request_id, str) and request_id and first["proxyId"] == node_id
        assert first["collectionName"] == filters["collectionName"] and first["type"] == "Search"
        assert first["dbName"] == "default", first
        assert first["nq"] == NQ and first["topk"] == TOPK and first["cancellable"] is True
        for field in ("startTimeMs", "queuedMs", "elapsedMs"):
            assert type(first[field]) is int and first[field] >= 0, first
        assert first["startTimeMs"] > 0
        assert first["queuedMs"] <= first["elapsedMs"], first
        assert first["elapsedMs"] <= (first_end - submitted) * 1000 + 1, first
        assert isinstance(first["clientAddr"], str), first
        assert re.fullmatch(r"[0-9a-f]{32}", first["traceId"]), first
        task_ids = {int(task) for task in first["taskIds"]}
        assert task_ids and all(task > 0 for task in task_ids), first
        skew = float(os.getenv("MILVUS_CLOCK_SKEW_MAX_MS", "5000"))
        assert 0 <= skew <= 60_000
        assert submitted_ms - skew <= first["startTimeMs"] <= first_wall_ms + skew, first
        assert abs(first_wall_ms - first["startTimeMs"] - first["elapsedMs"]) <= (
            skew + (first_end - first_begin) * 1000 + 100
        ), first

        def check_snapshot(row, previous, previous_begin, previous_end, begin, end):
            # List has already observed Running. The first Cancel returns the pre-cancel state.
            for field in (
                "requestId",
                "proxyId",
                "dbName",
                "collectionName",
                "type",
                "user",
                "clientAddr",
                "expr",
                "traceId",
                "nq",
                "topk",
                "cancellable",
                "state",
                "startTimeMs",
                "queuedMs",
            ):
                assert row[field] == first[field], (field, first, row)
            # Enqueue can append tasks between snapshots, but cannot remove earlier tasks.
            assert set(previous["taskIds"]) <= set(row["taskIds"]), (previous, row)
            for field in ("startTimeMs", "queuedMs", "elapsedMs"):
                assert type(row[field]) is int, (field, row)
            assert previous["elapsedMs"] <= row["elapsedMs"] <= (end - submitted) * 1000 + 1, row
            # Each snapshot is taken within its RPC. Pre-registration work cannot extend this interval.
            delta = row["elapsedMs"] - previous["elapsedMs"]
            assert (begin - previous_end) * 1000 - 10 <= delta <= (end - previous_begin) * 1000 + 10, (previous, row)

        sleep(0.2)
        next_begin = monotonic()
        matches = records(dbName=first["dbName"], user=first["user"], minElapsedMs=max(1, first["elapsedMs"]))
        next_end = monotonic()
        (second,) = matches
        check_snapshot(second, first, first_begin, first_end, next_begin, next_end)
        assert second["elapsedMs"] > first["elapsedMs"], (first, second)
        # Change one filter at a time while the same Search remains visible.
        assert records(dbName=f"missing_{uuid4().hex}") == []
        assert records(collectionName=f"missing_{uuid4().hex}") == []
        assert records(minElapsedMs=120_000) == []
        assert records(minElapsedMs=10**9) == []
        assert records(minElapsedMs=2**63 - 1) == []
        overflow = rest("requests/running/list", {**filters, "minElapsedMs": 2**63})
        assert_binding_error(overflow, "minElapsedMs")
        # Prove the same request remained registered through the negative filters.
        last_begin = monotonic()
        still_running = records(minElapsedMs=-1)
        last_end = monotonic()
        (last,) = still_running
        check_snapshot(last, second, next_begin, next_end, last_begin, last_end)
        assert not call.done(), "Search completed during the snapshot checks"
        reason = "reason-start-" + "cancelreason" * 1024 + "-reason-end"
        cancel_begin = monotonic()
        result = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        cancel_end = monotonic()
        assert single_node_id(result) == node_id
        (canceled,) = result["canceled"]
        check_snapshot(canceled, last, last_begin, last_end, cancel_begin, cancel_end)
        assert result["notFound"] == result["undetermined"] == []
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_optional_list_and_cancel_fields(rest, rest_search_workload):
    filters, node_id, vectors, _ = rest_search_workload
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"

    def records(payload):
        result = successful(rest, "requests/running/list", payload)
        assert single_node_id(result) == node_id
        return result["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records(filters)
            if rows:
                assert len(rows) == 1 and rows[0]["expr"] == expr, rows
                row = rows[0]
                check_search_identity(row, filters["collectionName"], node_id, expr)
                request_id = row["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture the live Search")

        for defaults in (
            {"dbName": "", "user": "", "minElapsedMs": 0},
            {"dbName": None, "user": None, "minElapsedMs": None},
        ):
            rows = records({**filters, **defaults})
            (current,) = rows
            check_live_snapshot(row, current)
            row = current
        assert not call.done(), "Search completed while applying optional List fields"
        canceled = successful(
            rest,
            "requests/running/cancel",
            {
                "requestIds": [request_id],
                "reason": None,
                "user": None,
            },
        )
        assert single_node_id(canceled) == node_id
        (snapshot,) = canceled["canceled"]
        check_live_snapshot(row, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        response = call.result(timeout=95)
        assert response["code"] == 3002, search_summary(response)
        assert re.fullmatch(r"request canceled(?:\[operator=[^\]]+\])?", response["message"]), response
    assert not records(filters)


@pytest.mark.tags(CaseLabel.L1)
def test_rest_cancel_unknown_id_boundaries(rest, single_proxy_id):
    for ids in ([""], [f"missing_{uuid4().hex}_{i}" for i in range(1024)]):
        result = successful(rest, "requests/running/cancel", {"requestIds": ids})
        assert single_node_id(result) == single_proxy_id
        assert sorted(result["notFound"]) == sorted(ids)
        assert result["canceled"] == result["undetermined"] == []


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_exact_running_id_and_task_id_wire_types(rest, rest_search_workload, running_requests_connection):
    filters, node_id, vectors, _ = rest_search_workload
    expr = "id >= 0"
    reason = f"rest-id-{uuid4().hex}\nsecond line of cancellation reason"

    def records(*, allow_int64=False):
        body = rest("requests/running/list", filters, allow_int64=allow_int64)
        assert body["code"] == 0, body
        data = body["data"]
        assert single_node_id(data) == node_id
        return data["requests"] or []

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records()
            if rows and rows[0]["taskIds"] and rows[0]["state"] == "Running":
                assert len(rows) == 1, rows
                snapshot = rows[0]
                break
            if call.done():
                pytest.fail(f"Search completed before List observed a Running task: {search_summary(call.result())}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Running Search with a task ID")

        request_id = snapshot["requestId"]
        check_search_identity(snapshot, filters["collectionName"], node_id, expr)
        (numeric,) = records(allow_int64=True)
        check_live_snapshot(snapshot, numeric)

        assert any(int(value) > 2**53 for value in snapshot["taskIds"]), snapshot
        endpoint, token = running_requests_connection
        sdk = MilvusClient(uri=sdk_endpoint_for_rest(endpoint), token=token, dedicated=True)
        try:
            sdk_result = sdk.list_running_requests(collection_name=filters["collectionName"], timeout=10)
            assert sdk_result.complete and len(sdk_result.node_results) == 1, sdk_result
            (sdk_node,) = sdk_result.node_results
            assert sdk_node.node_id == node_id and not sdk_node.unimplemented, sdk_node
            (sdk_row,) = sdk_result.requests
            assert all(type(value) is int and 0 < value < 2**63 for value in sdk_row.task_ids)
            assert len(sdk_row.task_ids) == len(set(sdk_row.task_ids)), sdk_row.task_ids
            sdk_snapshot = {
                "requestId": sdk_row.request_id,
                "proxyId": sdk_row.proxy_id,
                "type": sdk_row.type,
                "dbName": sdk_row.db_name,
                "collectionName": sdk_row.collection_name,
                "user": sdk_row.user,
                "clientAddr": sdk_row.client_addr,
                "expr": sdk_row.expr,
                "traceId": sdk_row.trace_id,
                "startTimeMs": sdk_row.start_time_ms,
                "nq": sdk_row.nq,
                "topk": sdk_row.topk,
                "state": sdk_row.state,
                "cancellable": sdk_row.cancellable,
                "queuedMs": sdk_row.queued_ms,
                "elapsedMs": sdk_row.elapsed_ms,
                "taskIds": sdk_row.task_ids,
            }
            check_live_snapshot(numeric, sdk_snapshot)
        finally:
            sdk.close()

        nonmatching = {f"unknown_{uuid4().hex}", str(uuid4().int), request_id.upper(), f"{request_id}-typo"}
        nonmatching.discard(
            request_id
        )  # A request ID containing digits only in its varying fields may have no case variant.
        missed = successful(
            rest, "requests/running/cancel", {"requestIds": sorted(nonmatching), "reason": f"wrong-id-{uuid4().hex}"}
        )
        assert single_node_id(missed) == node_id
        assert sorted(missed["notFound"]) == sorted(nonmatching), missed
        assert missed["canceled"] == missed["undetermined"] == [], missed
        (still_running,) = [row for row in records() if row["requestId"] == request_id]
        check_live_snapshot(sdk_snapshot, still_running)
        assert not call.done(), "Search completed before exact-ID Cancel"

        # Cancel parses the int64 header independently of List. Preserve the exact IDs across both encodings.
        reply = rest("requests/running/cancel", {"requestIds": [request_id], "reason": reason}, allow_int64=True)
        assert reply["code"] == 0, reply
        result = reply["data"]
        assert single_node_id(result) == node_id
        (canceled,) = result["canceled"]
        assert not result["notFound"] and not result["undetermined"], result
        check_live_snapshot(still_running, canceled)
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
    assert not records()
    repeated = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
    assert single_node_id(repeated) == node_id
    assert repeated["notFound"] == [request_id] and not repeated["canceled"] and not repeated["undetermined"], repeated
