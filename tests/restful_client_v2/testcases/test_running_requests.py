"""Running-request REST lifecycle, filtering, and wire contracts."""

import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep, time
from urllib.parse import urlsplit
from uuid import uuid4

import numpy as np
import pytest
import requests
from pymilvus import MilvusClient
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

    def post(path, payload, timeout=10, *, allow_int64=False):
        response = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
            data=json.dumps(payload, separators=(",", ":")),
            headers={
                "Content-Type": "application/json",
                **headers,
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
        arrays = {
            "requests/running/list": ("requests", "nodeResults"),
            "requests/running/cancel": ("canceled", "notFound", "undetermined", "nodeResults"),
        }.get(path)
        if arrays and body["code"] == 0:
            data = body["data"]
            assert isinstance(data, dict), (path, data)
            for field in arrays:
                assert isinstance(data.get(field), list), (path, field, data)
        return body

    return post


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


@pytest.fixture(scope="module")
def rest_search_workload(rest, request, single_proxy_id):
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
        assert inserted["insertCount"] == len(batch), inserted
    successful(rest, "collections/flush", filters, timeout=120)
    successful(rest, "collections/load", filters, timeout=120)
    deadline = monotonic() + 120
    while successful(rest, "collections/get_load_state", filters)["loadState"] != "LoadStateLoaded":
        assert monotonic() < deadline, "Collection did not load"
        sleep(0.5)

    vectors = generator.random((NQ, 128), dtype=np.float32).astype("float64").round(6).tolist()
    # Match the float32 probe sent over REST, then compute squared L2 independently.
    probe = np.asarray(vectors[0], dtype=np.float32).astype(np.float64)
    distances = np.empty(len(inserted_vectors), dtype=np.float64)
    for start in range(0, len(inserted_vectors), batch_size):
        batch = slice(start, start + batch_size)
        differences = inserted_vectors[batch] - probe
        distances[batch] = np.einsum("ij,ij->i", differences, differences)
    top_ids = np.argsort(distances)[:TOPK]
    return filters, node_id, vectors, (top_ids.tolist(), distances[top_ids].tolist())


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


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    ("method", "payload", "code"),
    [
        pytest.param("list", {"collectionName": {}}, 1801, id="list-collection-type"),
        pytest.param("list", {"minElapsedMs": "1"}, 1801, id="list-elapsed-type"),
        pytest.param("cancel", {}, 1802, id="cancel-missing-ids"),
        pytest.param("cancel", {"requestIds": []}, 1101, id="cancel-empty-ids"),
        pytest.param("cancel", {"requestIds": [123]}, 1801, id="cancel-id-type"),
        pytest.param("cancel", {"requestIds": None}, 1802, id="cancel-null-ids"),
        pytest.param("cancel", {"requestIds": "id"}, 1801, id="cancel-non-array-ids"),
        pytest.param("cancel", {"requestIds": ["unknown"], "reason": 123}, 1801, id="cancel-numeric-reason"),
        pytest.param("cancel", {"requestIds": ["unknown"], "user": {}}, 1801, id="cancel-object-user"),
    ],
)
def test_list_cancel_invalid_input(rest, method, payload, code):
    assert rest(f"requests/running/{method}", payload)["code"] == code


@pytest.mark.tags(CaseLabel.L0)
@pytest.mark.xdist_group("test_running_requests_workload")
@pytest.mark.parametrize(
    "cross_user",
    [
        pytest.param(False, id="own-request"),
        pytest.param(
            True,
            id="cross-user-filter",
            marks=pytest.mark.skipif(
                not os.getenv("MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"),
                reason="Set MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN to an authorized operator token",
            ),
        ),
    ],
)
def test_rest_search_cancel_lifecycle(rest, rest_search_workload, running_requests_connection, cross_user):
    filters, node_id, vectors, expected = rest_search_workload
    collection = filters["collectionName"]
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"rest-cancel-{uuid4().hex}"

    def search(data):
        return rest(
            "entities/search",
            {**filters, "data": data, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
        )

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search, vectors)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr]
            if matches:
                assert len(matches) == 1, matches
                row = matches[0]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")
        request_id = row["requestId"]
        assert isinstance(request_id, str) and request_id, row
        assert row["type"] == "Search" and row["collectionName"] == collection, row
        assert row["proxyId"] == node_id and row["dbName"] == "default" and row["cancellable"], row
        cancel_payload = {"requestIds": [request_id], "reason": reason}
        operator = rest
        if cross_user:
            operator = running_requests_rest_client(
                running_requests_connection[0], os.environ["MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"]
            )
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
            assert still_running["requestId"] == request_id and still_running["state"] in (
                "Queued",
                "Running",
            ), still_running
            assert isinstance(row["user"], str) and row["user"], row
            visible = successful(operator, "requests/running/list", {**filters, "user": row["user"]})
            assert single_node_id(visible) == node_id
            (original,) = visible["requests"]
            for field in ("requestId", "proxyId", "collectionName", "traceId", "user"):
                assert original[field] == row[field], (field, original, row)
            cancel_payload["user"] = row["user"]
        assert not call.done(), "Search completed before Cancel"
        canceled = successful(operator, "requests/running/cancel", cancel_payload)
        assert single_node_id(canceled) == node_id
        (snapshot,) = canceled["canceled"]
        assert snapshot["requestId"] == request_id, canceled
        assert snapshot["state"] in ("Queued", "Running"), canceled
        for field in ("traceId", "proxyId", "dbName", "collectionName", "startTimeMs", "type", "expr", "nq", "topk"):
            assert type(snapshot[field]) is type(row[field]) and snapshot[field] == row[field], (field, snapshot, row)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    remaining = records()
    assert not remaining, remaining
    control = search(vectors[:1])
    assert control["code"] == 0, control
    topks = control["topks"]
    assert topks == [TOPK] and type(topks[0]) is int, control
    expected_ids, expected_distances = expected
    ids = [hit["id"] for hit in control["data"]]
    assert ids == [str(pk) for pk in expected_ids], ids
    assert [hit["distance"] for hit in control["data"]] == pytest.approx(expected_distances, abs=1e-4)
    assert row["nq"] == NQ and row["topk"] == TOPK, row


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("invalid_first", [False, True], ids=["valid-first", "invalid-first"])
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_malformed_cancel_batch_preserves_live_request(rest, rest_search_workload, invalid_first):
    filters, node_id, vectors, _ = rest_search_workload
    expr = "id >= 0"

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
                request_id = matches[0]["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")

        ids = [123, request_id] if invalid_first else [request_id, 123]
        rejected = rest("requests/running/cancel", {"requestIds": ids, "reason": f"malformed-{uuid4().hex}"})
        assert rejected["code"] == 1801, rejected
        (still_running,) = [row for row in records() if row["requestId"] == request_id]
        assert still_running["state"] in ("Queued", "Running"), still_running
        assert not call.done(), "Search completed during malformed batch validation"

        reason = f"valid-cancel-{uuid4().hex}"
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(canceled) == node_id
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        assert canceled["canceled"][0]["state"] in ("Queued", "Running"), canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    "payload",
    [{"dbName": 1}, {"user": 1}],
    ids=["database-type", "user-type"],
)
def test_rest_list_rejects_additional_invalid_filter_types(rest, payload):
    assert rest("requests/running/list", payload)["code"] == 1801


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
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Search with positive elapsed time")

        request_id = first["requestId"]
        assert isinstance(request_id, str) and request_id and first["proxyId"] == node_id
        assert first["collectionName"] == filters["collectionName"] and first["type"] == "Search"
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
        sleep(0.2)
        next_begin = monotonic()
        matches = records(dbName=first["dbName"], user=first["user"], minElapsedMs=first["elapsedMs"])
        next_end = monotonic()
        assert len(matches) == 1 and matches[0]["requestId"] == request_id, matches
        for field in ("startTimeMs", "clientAddr", "expr", "traceId", "queuedMs"):
            assert matches[0][field] == first[field], (field, first, matches)
        assert task_ids <= {int(task) for task in matches[0]["taskIds"]}, matches
        assert matches[0]["elapsedMs"] <= (next_end - submitted) * 1000 + 1, matches
        delta = matches[0]["elapsedMs"] - first["elapsedMs"]
        assert delta > 0
        assert (next_begin - first_end) * 1000 - 10 <= delta <= (next_end - first_begin) * 1000 + 10
        assert records(minElapsedMs=120_000) == []
        assert records(minElapsedMs=10**9) == []
        assert records(minElapsedMs=2**63 - 1) == []
        overflow = rest("requests/running/list", {**filters, "minElapsedMs": 2**63})
        assert overflow["code"] == 1801, overflow
        # Prove the same request remained registered through the negative filters.
        still_running = records(minElapsedMs=-1)
        assert [(row["requestId"], row["traceId"], row["state"]) for row in still_running] == [
            (request_id, first["traceId"], "Running")
        ], still_running
        assert not call.done(), "Search completed during the snapshot checks"
        reason = "reason-start-" + "取消原因" * 1024 + "-reason-end"
        result = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(result) == node_id
        assert [row["requestId"] for row in result["canceled"]] == [request_id], result
        assert result["canceled"][0]["state"] == "Running", result
        assert result["notFound"] == result["undetermined"] == []
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_optional_list_and_cancel_fields(rest, rest_search_workload):
    filters, node_id, vectors, _ = rest_search_workload
    expr = "id >= 0"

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
                request_id = rows[0]["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture the live Search")

        for defaults in (
            {"dbName": "", "user": "", "minElapsedMs": 0},
            {"dbName": None, "user": None, "minElapsedMs": None},
        ):
            rows = records({**filters, **defaults})
            assert [row["requestId"] for row in rows] == [request_id], rows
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
        assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        response = call.result(timeout=95)
        assert response["code"] == 3002 and "request canceled" in response["message"], response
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
    reason = f"rest-id-{uuid4().hex}\n第二行取消原因"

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
                pytest.fail(f"Search completed before List observed a Running task: {call.result()}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Running Search with a task ID")

        request_id = snapshot["requestId"]
        assert isinstance(request_id, str) and request_id
        assert snapshot["expr"] == expr and snapshot["type"] == "Search"
        assert snapshot["proxyId"] == node_id and snapshot["dbName"] == "default"
        assert snapshot["collectionName"] == filters["collectionName"]
        assert snapshot["nq"] == NQ and snapshot["topk"] == TOPK and snapshot["cancellable"]
        assert all(isinstance(value, str) and re.fullmatch(r"[1-9][0-9]*", value) for value in snapshot["taskIds"]), (
            snapshot
        )
        numeric = records(allow_int64=True)
        assert len(numeric) == 1 and numeric[0]["requestId"] == request_id, numeric
        assert all(type(value) is int and value > 0 for value in numeric[0]["taskIds"])
        assert {int(value) for value in snapshot["taskIds"]} <= set(numeric[0]["taskIds"])

        assert any(int(value) > 2**53 for value in snapshot["taskIds"]), snapshot
        endpoint, token = running_requests_connection
        parsed = urlsplit(endpoint)
        if parsed.port is None:
            port = 443 if parsed.scheme == "https" else 80
            endpoint = parsed._replace(netloc=f"{parsed.netloc}:{port}").geturl()
        sdk = MilvusClient(uri=endpoint, token=token, dedicated=True)
        try:
            sdk_result = sdk.list_running_requests(collection_name=filters["collectionName"], timeout=10)
            assert sdk_result.complete, sdk_result
            (sdk_row,) = [row for row in sdk_result.requests if row.request_id == request_id]
            for field, expected in (
                ("proxyId", sdk_row.proxy_id),
                ("dbName", sdk_row.db_name),
                ("collectionName", sdk_row.collection_name),
                ("user", sdk_row.user),
                ("expr", sdk_row.expr),
                ("traceId", sdk_row.trace_id),
                ("startTimeMs", sdk_row.start_time_ms),
                ("nq", sdk_row.nq),
                ("topk", sdk_row.topk),
            ):
                assert snapshot[field] == numeric[0][field] == expected, (field, snapshot, numeric)
            assert all(type(value) is int and value > 0 for value in sdk_row.task_ids)
            assert set(numeric[0]["taskIds"]) <= set(sdk_row.task_ids)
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
        assert still_running["state"] == "Running", still_running

        result = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(result) == node_id
        assert [row["requestId"] for row in result["canceled"]] == [request_id], result
        assert not result["notFound"] and not result["undetermined"], result
        canceled = result["canceled"][0]
        assert canceled["state"] == "Running", result
        for field in ("traceId", "proxyId", "dbName", "collectionName", "startTimeMs"):
            assert canceled[field] == snapshot[field], (field, canceled, snapshot)
        tasks = canceled["taskIds"]
        assert isinstance(tasks, list) and all(
            type(value) is str and re.fullmatch(r"[1-9][0-9]*", value) for value in tasks
        ), canceled
        assert set(snapshot["taskIds"]) <= set(still_running["taskIds"]), still_running
        assert set(still_running["taskIds"]) <= set(tasks), canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    assert not records()
    repeated = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
    assert single_node_id(repeated) == node_id
    assert repeated["notFound"] == [request_id] and not repeated["canceled"] and not repeated["undetermined"], repeated
