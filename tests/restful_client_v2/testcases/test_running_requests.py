"""Running-request REST lifecycle, filtering, and wire contracts."""

import json
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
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


def check_request_id(request_id, proxy_id):
    # Only observed requests have server-generated IDs. Unknown IDs are echoed verbatim.
    assert type(proxy_id) is int and proxy_id > 0, proxy_id
    assert isinstance(request_id, str) and re.fullmatch(rf"{proxy_id}-[0-9a-z]+-[0-9a-z]+", request_id), (
        request_id,
        proxy_id,
    )


def check_queue_time(queued_ms, elapsed_ms, started):
    # A task can start after the Proxy samples elapsed time but before it
    # locks the entry. Allow only the duration of this List or Cancel call.
    if queued_ms > elapsed_ms:
        window_ms = int((monotonic() - started) * 1000) + 1
        assert queued_ms - elapsed_ms <= window_ms, (queued_ms, elapsed_ms, window_ms)


def encode_payload(payload):
    # Keep the wire format and Sonic's byte offsets in sync, including escaped Unicode.
    return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))


def running_requests_rest_client(endpoint, token):
    # Keep ownership across List and Cancel responses for this client's private workload.
    task_owners = {}
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(path, payload, timeout=10, *, allow_int64=False, trace_id=None):
        trace_headers = {"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-00"} if trace_id else {}
        started = monotonic()
        response = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
            data=encode_payload(payload),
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
        # The proxy can time out before the client. Let cleanup recheck ownership before retrying Drop.
        if response.status_code == 408 and path in ("collections/describe", "collections/drop"):
            raise requests.Timeout(f"{path} returned HTTP 408", response=response)
        assert response.status_code == 200, (path, response.status_code, response.text)
        body = response.json()
        assert isinstance(body, dict) and type(body.get("code")) is int, (path, body)
        if body["code"] != 0:
            message = body.get("message")
            assert isinstance(message, str) and message.strip(), (path, body)
            if body["code"] == 1801:
                # Body read failures and JSON syntax errors can also return 1801 before field binding.
                assert not any(
                    marker in message.lower()
                    for marker in (
                        "request body should be nil",
                        "i/o timeout",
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
            node_ids = {answered_node_id(node) for node in data["nodeResults"]}
            assert node_ids and len(node_ids) == len(data["nodeResults"]), data
            seen = set()
            for row in rows:
                for field in (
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
                for field in ("nq", "topk", "startTimeMs", "queuedMs", "elapsedMs"):
                    assert type(row.get(field)) is int and row[field] >= 0, (path, field, row)
                assert row["startTimeMs"] > 0, (path, row)
                check_queue_time(row["queuedMs"], row["elapsedMs"], started)
                check_request_id(row["requestId"], row["proxyId"])
                assert row["proxyId"] in node_ids, (path, row)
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
                    key = (row["proxyId"], int(task))
                    owner = task_owners.setdefault(key, row["requestId"])
                    assert owner == row["requestId"], (path, key, owner, row["requestId"])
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
    if len(data["nodeResults"]) > 1:
        pytest.skip("Requires a single Proxy")
    return single_node_id(data)


def single_node_id(data):
    nodes = data["nodeResults"]
    assert len(nodes) == 1, data
    return nodes[0]["nodeId"]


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


def explicit_user(token):
    # Opaque keys do not tell us the caller's username.
    user, _, password = (token or "").partition(":")
    return user if user and password else None


def probe_succeeded(response):
    if response.status_code != 200:
        return False
    body = response.json()
    assert isinstance(body, dict) and type(body.get("code")) is int, body
    return body["code"] == 0


@pytest.fixture(scope="module")
def expected_request_user(running_requests_connection):
    # The REST server ignores even explicit credentials when authorization is disabled.
    endpoint, token = running_requests_connection
    probe = requests.post(
        f"{endpoint.rstrip('/')}/v2/vectordb/requests/running/list",
        json={"collectionName": f"missing_{uuid4().hex}"},
        timeout=10,
        auth=lambda request: request,
        allow_redirects=False,
    )
    if probe_succeeded(probe):
        return ""
    assert probe.status_code == 401, f"Unexpected unauthenticated running/list response: {probe.status_code}"
    return explicit_user(token)


def live_search_row(rows):
    assert rows, "Test requires the observed Search to remain visible until Cancel"
    assert len(rows) == 1, ("Unexpected extra requests in the private collection", rows)
    return rows[0]


def check_search_identity(row, collection, node_id, expr, trace_id, expected_user, *, previous=None):
    if previous is not None:
        # The first observation pins the submitted parameters, even if the Search is still queued.
        check_live_snapshot(previous, row)
        return
    if expected_user is None:  # An API key authenticates a user without exposing its name.
        assert row["user"], row
    else:
        assert row["user"] == expected_user, row
    assert row["traceId"] == trace_id, row
    assert re.fullmatch(r"[0-9a-f]{32}", row["traceId"]), row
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


def drop_owned_resource(lookup, drop, *, uncertain, drop_timeout=10):
    """Recheck ownership before each Drop, including after a lost response."""

    def attempt(recheck=False):
        nonlocal uncertain
        deadline = monotonic() + (5 if uncertain or recheck else 10)
        while True:
            remaining = deadline - monotonic()
            owned = lookup(max(0.5, remaining))
            if owned is not None:
                break
            if not uncertain or remaining <= 0:
                return
            sleep(min(0.5, max(0, deadline - monotonic())))
        if not owned:
            if uncertain:
                return  # A failed Create can refer to a pre-existing resource.
            raise RuntimeError("Refusing to drop a resource without its test owner marker")
        uncertain = False
        drop(5 if recheck else drop_timeout)

    try:
        attempt()
    except (
        MilvusException,
        grpc.RpcError,
        requests.Timeout,
        requests.ConnectionError,
        requests.exceptions.ChunkedEncodingError,
        TimeoutError,
        ConnectionError,
    ) as error:
        if isinstance(error, MilvusException) and getattr(error, "is_input_error", False):
            raise
        if isinstance(error, (MilvusException, grpc.RpcError)):
            code = getattr(error, "code", None)
            if callable(code):
                code = code()
            # Milvus service unavailable and timeout, or the underlying gRPC status.
            if code not in (2, 10001, grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                raise
        try:
            attempt(recheck=True)
        except Exception:
            logging.exception("Failed to finish running-request cleanup after a transient error")
        raise


def prepare_rest_search_workload(rest, request, single_proxy_id):
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collectionName": collection}
    node_id = single_proxy_id

    owner = uuid4().hex
    created = False

    def collection_call(action, timeout):
        reply = rest(f"collections/{action}", filters, timeout=timeout)
        if reply["code"] not in (0, 100):
            raise MilvusException(reply["code"], reply["message"])
        return reply

    def owned_collection_exists(timeout):
        info = collection_call("describe", timeout)
        if info["code"] == 100:
            return None
        if info["data"].get("description") != owner:
            raise RuntimeError(f"Refusing to drop collection {collection} without its test owner marker")
        return True

    def cleanup():
        drop_owned_resource(
            owned_collection_exists,
            lambda timeout: collection_call("drop", timeout),
            uncertain=not created,
            drop_timeout=60,
        )

    request.addfinalizer(cleanup)
    successful(
        rest,
        "collections/create",
        {
            "collectionName": collection,
            "description": owner,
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
    created = True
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
    probe = np.asarray(vectors[0], dtype=np.float32).astype(np.float64)
    distances = np.empty(len(inserted_vectors), dtype=np.float64)
    for start in range(0, len(inserted_vectors), batch_size):
        batch = slice(start, start + batch_size)
        differences = inserted_vectors[batch] - probe
        distances[batch] = np.einsum("ij,ij->i", differences, differences)
    top_ids = np.argsort(distances)[:TOPK]
    expected = ([str(pk) for pk in top_ids], distances[top_ids])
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


def assert_binding_error(result, invalid_field, payload):
    assert result["code"] == 1801, result
    # Some JSON decoders give a generic error. If they name a field, it must be the one under test.
    field = re.search(r"Go struct field [^. ]+\.(\w+) of type", result["message"])
    if field:
        assert field[1].lower() == invalid_field.lower(), result
        return

    # Sonic identifies a mismatch by its destination type and byte offset.
    mismatch = re.search(r"Mismatch type (\S+) with value", result["message"])
    if mismatch:
        value = payload[invalid_field]
        expected_type = "int64" if invalid_field == "minElapsedMs" else "string"
        if invalid_field == "requestIds" and not isinstance(value, list):
            expected_type = "[]string"
        assert mismatch[1] == expected_type, (invalid_field, result)
        position = re.search(r"at index (\d+):", result["message"])
        if position:
            key = f'"{invalid_field}":'
            start = encode_payload(payload).index(key) + len(key)
            end = start + len(encode_payload(value))
            if isinstance(value, list):
                # Exclude both brackets when checking an array element.
                start += 1
                end -= 1
            assert start <= int(position[1]) < end, (invalid_field, result)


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
        assert_binding_error(result, invalid_field, payload)
    else:
        assert result["code"] == code, result
        assert invalid_field.lower() in result["message"].replace("_", "").lower(), result


@pytest.mark.tags(CaseLabel.L0)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_search_cancel_lifecycle(rest, rest_search_workload, expected_request_user):
    filters, node_id, vectors, expected = rest_search_workload
    collection = filters["collectionName"]
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"rest-cancel-{uuid4().hex}"

    def search(data, trace_id=None):
        return rest(
            "entities/search",
            {**filters, "data": data, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
            trace_id=trace_id,
        )

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        trace_id = uuid4().hex
        call = pool.submit(search, vectors, trace_id)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records()
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, collection, node_id, expr, trace_id, expected_request_user)
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")
        assert not call.done(), "Search completed before Cancel"
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [row["requestId"]], "reason": reason})
        assert single_node_id(canceled) == node_id
        (snapshot,) = canceled["canceled"]
        check_live_snapshot(row, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        assert not records()

    result = search(vectors[:1])
    assert result["code"] == 0, search_summary(result)
    assert result["topks"] == [TOPK] and type(result["topks"][0]) is int
    hits = result["data"]
    assert isinstance(hits, list) and len(hits) == TOPK
    expected_ids, distances = expected
    assert [hit["id"] for hit in hits] == expected_ids
    assert [hit["distance"] for hit in hits] == pytest.approx(distances, abs=1e-4)
    assert not records()


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("invalid_first", [False, True], ids=["valid-first", "invalid-first"])
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_malformed_cancel_batch_preserves_live_request(
    rest, rest_search_workload, invalid_first, expected_request_user
):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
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
            trace_id=trace_id,
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records()
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
                request_id = row["requestId"]
                break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.01)
        else:
            pytest.fail("List did not capture REST Search")

        ids = [123, request_id] if invalid_first else [request_id, 123]
        assert not call.done(), "Search completed before malformed batch Cancel"
        payload = {"requestIds": ids, "reason": f"malformed-{uuid4().hex}"}
        rejected = rest("requests/running/cancel", payload)
        assert_binding_error(rejected, "requestIds", payload)
        still_running = live_search_row(records())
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
    assert_binding_error(rest("requests/running/list", payload), invalid_field, payload)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_list_live_request_snapshot_and_elapsed_filter(rest, rest_search_workload, expected_request_user):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = "id >= 0"

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        submitted_ms = time() * 1000
        submitted = monotonic()
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            trace_id=trace_id,
            timeout=90,
        )
        deadline = monotonic() + 30
        first = None
        while monotonic() < deadline:
            first_begin = monotonic()
            rows = records()
            first_end = monotonic()
            first_wall_ms = time() * 1000
            if rows or first is not None:
                row = live_search_row(rows)
                check_search_identity(
                    row, filters["collectionName"], node_id, expr, trace_id, expected_request_user, previous=first
                )
                first = row
                if first["state"] == "Running":
                    break
            if call.done():
                pytest.fail(f"Search completed before List captured it: {search_summary(call.result())}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Search in the Running state")

        request_id = first["requestId"]
        assert first["elapsedMs"] <= (first_end - submitted) * 1000 + 1, first
        skew = float(os.getenv("MILVUS_CLOCK_SKEW_MAX_MS", "5000"))
        assert 0 <= skew <= 60_000
        assert submitted_ms - skew <= first["startTimeMs"] <= first_wall_ms + skew, first
        assert abs(first_wall_ms - first["startTimeMs"] - first["elapsedMs"]) <= (
            skew + (first_end - first_begin) * 1000 + 100
        ), first

        def check_snapshot(row, previous, previous_begin, previous_end, begin, end):
            check_live_snapshot(previous, row)
            assert row["elapsedMs"] <= (end - submitted) * 1000 + 1, row
            # Each snapshot is taken within its RPC. Pre-registration work cannot extend this interval.
            delta = row["elapsedMs"] - previous["elapsedMs"]
            assert (begin - previous_end) * 1000 - 10 <= delta <= (end - previous_begin) * 1000 + 10, (previous, row)

        sleep(0.2)
        next_begin = monotonic()
        matches = records(dbName=first["dbName"], user=first["user"], minElapsedMs=max(1, first["elapsedMs"]))
        next_end = monotonic()
        second = live_search_row(matches)
        check_snapshot(second, first, first_begin, first_end, next_begin, next_end)
        assert second["elapsedMs"] > first["elapsedMs"], (first, second)
        # Change one filter at a time while the same Search remains visible.
        assert records(dbName=f"missing_{uuid4().hex}") == []
        assert records(collectionName=f"missing_{uuid4().hex}") == []
        assert records(minElapsedMs=120_000) == []
        assert records(minElapsedMs=10**9) == []
        assert records(minElapsedMs=2**63 - 1) == []
        payload = {**filters, "minElapsedMs": 2**63}
        overflow = rest("requests/running/list", payload)
        assert_binding_error(overflow, "minElapsedMs", payload)
        # Prove the same request remained registered through the negative filters.
        last_begin = monotonic()
        still_running = records(minElapsedMs=-1)
        last_end = monotonic()
        last = live_search_row(still_running)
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
def test_rest_optional_list_and_cancel_fields(rest, rest_search_workload, expected_request_user):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"

    def records(payload):
        result = successful(rest, "requests/running/list", payload)
        assert single_node_id(result) == node_id
        return result["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            trace_id=trace_id,
            timeout=90,
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = records(filters)
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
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
            current = live_search_row(rows)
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
def test_rest_exact_running_id_and_task_id_wire_types(
    rest, rest_search_workload, running_requests_connection, expected_request_user
):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = "id >= 0"
    reason = f"rest-id-{uuid4().hex}\nsecond line of cancellation reason"

    def records(*, allow_int64=False):
        body = rest("requests/running/list", filters, allow_int64=allow_int64)
        assert body["code"] == 0, body
        data = body["data"]
        assert single_node_id(data) == node_id
        return data["requests"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            trace_id=trace_id,
            timeout=90,
        )
        deadline = monotonic() + 30
        snapshot = None
        while monotonic() < deadline:
            rows = records()
            if rows or snapshot is not None:
                row = live_search_row(rows)
                check_search_identity(
                    row, filters["collectionName"], node_id, expr, trace_id, expected_request_user, previous=snapshot
                )
                snapshot = row
                if snapshot["state"] == "Running":
                    break
            if call.done():
                pytest.fail(f"Search completed before List observed a Running task: {search_summary(call.result())}")
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Running Search with a task ID")

        request_id = snapshot["requestId"]
        numeric = live_search_row(records(allow_int64=True))
        check_live_snapshot(snapshot, numeric)

        assert any(int(value) > 2**53 for value in snapshot["taskIds"]), snapshot
        endpoint, token = running_requests_connection
        sdk = MilvusClient(uri=sdk_endpoint_for_rest(endpoint), token=token, dedicated=True)
        try:
            started = monotonic()
            sdk_result = sdk.list_running_requests(collection_name=filters["collectionName"], timeout=10)
            assert sdk_result.complete is True and isinstance(sdk_result.node_results, list), sdk_result
            (sdk_node,) = sdk_result.node_results
            assert type(sdk_node.node_id) is int and sdk_node.node_id == node_id, sdk_node
            assert sdk_node.unimplemented is False, sdk_node
            assert isinstance(sdk_result.requests, list), sdk_result
            sdk_row = live_search_row(sdk_result.requests)
            check_request_id(sdk_row.request_id, sdk_row.proxy_id)
            assert isinstance(sdk_row.task_ids, list), sdk_row
            assert type(sdk_row.queued_ms) is int and sdk_row.queued_ms >= 0, sdk_row
            assert type(sdk_row.elapsed_ms) is int and sdk_row.elapsed_ms >= 0, sdk_row
            check_queue_time(sdk_row.queued_ms, sdk_row.elapsed_ms, started)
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
        assert not call.done(), "Search completed before wrong-ID Cancel"
        missed = successful(
            rest, "requests/running/cancel", {"requestIds": sorted(nonmatching), "reason": f"wrong-id-{uuid4().hex}"}
        )
        assert single_node_id(missed) == node_id
        assert sorted(missed["notFound"]) == sorted(nonmatching), missed
        assert missed["canceled"] == missed["undetermined"] == [], missed
        still_running = live_search_row(records())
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
