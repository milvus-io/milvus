import gzip
import json
import re
import time
from contextlib import closing
from http.client import HTTPConnection, HTTPSConnection
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import requests
from api.milvus import AliasClient, CollectionClient, DatabaseClient, RoleClient, UserClient, VectorClient
from utils.constant import CaseLabel

BASE_ID = 2**53 + 1
# Each collection has two rows. Keep projected INT64 values distinct from every PK
# and from the corresponding row in the other database.
FIRST_MARKER = {BASE_ID: BASE_ID + 100, 21: BASE_ID + 200, 41: BASE_ID + 300}
TIMEOUT_CODE = 10001
PRIVILEGE_NOT_PERMITTED = 1401
# Ordinary REST Search maps the gRPC PermissionDenied error to merr's fallback code.
UNEXPECTED_ERROR = 65535


def resource_name(prefix):
    # Randomized pytest runs can seed every xdist worker's random module identically.
    return f"{prefix}_{uuid4().hex[:16]}"


def search_request(collection, **fields):
    return {
        "collectionName": collection,
        "data": [[1.0, 0.0], [0.0, 1.0]],
        "annsField": "vector",
        "limit": 3,
        "outputFields": ["marker"],
        "consistencyLevel": "Strong",
        **fields,
    }


def post_search(endpoint, token, operation, body, *, expected_status=200, **headers):
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    response = requests.post(f"{endpoint}/v2/vectordb/entities/{operation}", json=body, headers=headers, timeout=30)
    assert response.status_code == expected_status, response.text
    return response


def assert_error(result, code, *keywords):
    """Check the cause without depending on a complete server error string."""
    assert result["code"] == code, result
    message = result["message"].casefold()
    for keyword in keywords:
        assert keyword.casefold() in message, result


def run_batch(endpoint, token, searches, options=None, **headers):
    body = {"requests": [{"search": item} for item in searches], **(options or {})}
    response = post_search(endpoint, token, "execute_dql", body, **headers)
    batch = response.json()
    assert batch["code"] == 0, batch
    assert len(batch["data"]) == len(searches), batch
    for item in batch["data"]:
        if item["code"] == 0:
            assert item["search"]["code"] == 0, item
        else:
            # A rejected item must not expose hits in search, data or another payload.
            assert item["message"] and set(item) == {"code", "message"}, item
    return batch["data"]


def int64_value(value):
    """Accept only an integer or its exact decimal representation, never a truncated float."""
    if isinstance(value, str):
        parsed = int(value)
        assert str(parsed) == value, value
        return parsed
    assert isinstance(value, int) and not isinstance(value, bool), value
    return value


def assert_hits(result, first_id, offsets, topks, scores, *, pk_field="id", as_json=None):
    """Check group sizes, row identities, projection source and IP scores in wire order."""
    assert result["topks"] == topks
    hits = result["data"]
    for hit in hits:
        assert set(hit) == {pk_field, "marker", "distance"}, hit
    for field, start in ((pk_field, first_id), ("marker", FIRST_MARKER[first_id])):
        expected = [start + i for i in offsets]
        if as_json is not None:
            values = [hit[field] for hit in hits]
            assert all(isinstance(v, as_json) for v in values), (field, values)
            assert values == [as_json(v) for v in expected], field
        else:
            assert [int64_value(hit[field]) for hit in hits] == expected, field
    assert [hit["distance"] for hit in hits] == pytest.approx(scores)


def assert_two_vector_hits(item, first_id, *, pk_field="id"):
    # The two orthogonal queries must rank the two rows in opposite order.
    assert_hits(item["search"], first_id, [0, 1, 1, 0], [2, 2], [1, 0, 1, 0], pk_field=pk_field)


def assert_empty_search(result, nq):
    assert result["data"] == []
    # A completely empty result can omit topks, but cannot claim hits.
    if "topks" in result:
        assert result["topks"] == [0] * nq


def register_collection_cleanup(request, client, name, db_name="default"):
    # Quick creation may leave a collection behind when indexing or loading fails.
    def drop_if_created():
        result = client.collection_has(db_name=db_name, collection_name=name)
        assert result["code"] == 0, result
        if result["data"]["has"]:
            result = client.collection_drop({"collectionName": name}, db_name=db_name)
            assert result["code"] == 0, result

    request.addfinalizer(drop_if_created)


def create_search_target(request, endpoint, token, db_name, collection, pk, *, pk_field="id"):
    collections = CollectionClient(endpoint, token)
    vectors = VectorClient(endpoint, token)
    register_collection_cleanup(request, collections, collection, db_name)
    rsp = collections.collection_create(
        {
            "collectionName": collection,
            "schema": {
                "autoId": False,
                "fields": [
                    {"fieldName": pk_field, "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "marker", "dataType": "Int64"},
                    {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "2"}},
                ],
            },
            "indexParams": [{"fieldName": "vector", "indexName": "flat", "indexType": "FLAT", "metricType": "IP"}],
        },
        db_name=db_name,
    )
    assert rsp["code"] == 0, rsp
    rsp = vectors.vector_insert(
        {
            "collectionName": collection,
            "data": [
                {pk_field: pk, "marker": FIRST_MARKER[pk], "vector": [1.0, 0.0]},
                {pk_field: pk + 1, "marker": FIRST_MARKER[pk] + 1, "vector": [0.0, 1.0]},
            ],
        },
        db_name=db_name,
    )
    assert rsp["code"] == 0, rsp
    collections.wait_load_completed(collection, db_name=db_name, timeout=90)


@pytest.fixture(scope="class")
def default_targets(request):
    endpoint = request.config.getoption("--endpoint")
    token = request.config.getoption("--token")
    shared = resource_name("execute_dql_shared")
    other = resource_name("execute_dql_other")
    create_search_target(request, endpoint, token, "default", shared, BASE_ID)
    create_search_target(request, endpoint, token, "default", other, 21)
    return shared, other


@pytest.fixture(scope="class")
def search_targets(request, default_targets):
    endpoint = request.config.getoption("--endpoint")
    token = request.config.getoption("--token")
    shared, other = default_targets
    db = resource_name("execute_dql_db")
    alias = resource_name("execute_dql_alias")
    database = DatabaseClient(endpoint, token)
    aliases = AliasClient(endpoint, token)
    rsp = database.database_create({"dbName": db})
    assert rsp["code"] == 0, rsp

    def drop_database():
        result = database.database_drop({"dbName": db})
        assert result["code"] == 0, result

    def drop_alias(target_db):
        result = aliases.drop_alias({"dbName": target_db, "aliasName": alias})
        assert result["code"] == 0, result

    request.addfinalizer(drop_database)
    create_search_target(request, endpoint, token, db, shared, 41, pk_field="doc_id")
    for db_name in ("default", db):
        rsp = aliases.create_alias({"dbName": db_name, "collectionName": shared, "aliasName": alias})
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda target_db=db_name: drop_alias(target_db))
    return db, shared, other, alias


@pytest.mark.tags(CaseLabel.L0)
class TestExecuteDQL:
    @pytest.mark.parametrize("allow_int64", ["true", "false"])
    def test_ordered_native_results(self, endpoint, token, search_targets, allow_int64):
        """Preserve result order and INT64 encoding across valid and invalid searches.
        1. Compare each valid item with ordinary Search under both INT64 header settings.
        2. Check exact IDs, markers, signed IP scores, empty hits and errors 1802 and 1801 in the last two slots.
        """
        _, shared, other, _ = search_targets
        by_pk = search_request(shared, ids=[BASE_ID + 1, BASE_ID], limit=1)
        del by_pk["data"]
        searches = [
            search_request(shared, filter=f"id == {BASE_ID}"),
            # Orthogonal rows expose both coordinates, including sign and fractional precision.
            search_request(other, data=[[0.75, -0.25], [0.25, 0.5]]),
            search_request(shared, filter=f"id == {BASE_ID + 1}", data=[[0.0, 1.0]]),
            search_request(shared, filter="id < 0"),
            by_pk,
            {},
            search_request(shared, data="invalid"),
        ]
        headers = {"Accept-Type-Allow-Int64": allow_int64}
        results = run_batch(endpoint, token, searches, {"maxConcurrency": 3}, **headers)
        for query, result in zip(searches[:-2], results[:-2], strict=True):
            item = result["search"]
            ordinary = post_search(endpoint, token, "search", query, **headers).json()
            assert ordinary["code"] == 0, ordinary
            assert item["data"] == ordinary["data"], (item, ordinary)
            assert item.get("topks") == ordinary.get("topks"), (item, ordinary)
            assert item.keys() == ordinary.keys(), (item, ordinary)
        as_json = int if allow_int64 == "true" else str
        assert_hits(results[0]["search"], BASE_ID, [0, 0], [1, 1], [1, 0], as_json=as_json)
        assert_hits(results[1]["search"], 21, [0, 1, 1, 0], [2, 2], [0.75, -0.25, 0.5, 0.25], as_json=as_json)
        assert_hits(results[2]["search"], BASE_ID, [1], [1], [1], as_json=as_json)
        assert_empty_search(results[3]["search"], 2)
        assert_hits(results[4]["search"], BASE_ID, [1, 0], [1, 1], [1, 1], as_json=as_json)
        missing, malformed = results[5:]
        assert_error(missing, 1802, "collectionName")
        assert_error(malformed, 1801, "data")

    def test_high_concurrency_preserves_every_result(self, endpoint, token, search_targets):
        """Detect dropped, duplicated or reordered results at maximum requested concurrency.
        1. Interleave 21 filtered searches across two collections with a distinct query vector per position.
        2. Check each row, projected marker and signed IP score against its original position.
        """
        _, shared, other, _ = search_targets
        targets = [(shared, BASE_ID, 0), (other, 21, 0), (shared, BASE_ID, 1)] * 7
        # The two stored unit vectors select opposite coordinates. Multiples of 1/32 are exact in float32.
        searches = [
            search_request(name, filter=f"id == {first_id + offset}", data=[[i / 32, -i / 32]])
            for i, (name, first_id, offset) in enumerate(targets, start=1)
        ]
        results = run_batch(endpoint, token, searches, {"maxConcurrency": 2**32 - 1})
        for i, ((_, first_id, offset), item) in enumerate(zip(targets, results, strict=True), start=1):
            score = i / 32 if offset == 0 else -i / 32
            assert_hits(item["search"], first_id, [offset], [1], [score])

    def test_database_precedence(self, endpoint, token, search_targets):
        """Resolve each search against the correct database.
        1. Mix explicit, empty and omitted dbName values with conflicting body and header defaults.
        2. Verify item, batch, header and default database precedence by primary key name and hit values.
        """
        db, shared, _, alias = search_targets
        # Alongside mixed names, repeat the same alias or collection to expose caches keyed only by name.
        expected = [(41, "doc_id"), (BASE_ID, "id"), (41, "doc_id")]
        for name, middle in ((alias, shared), (alias, alias), (shared, shared)):
            queries = [search_request(name), search_request(middle, dbName="default"), search_request(name, dbName="")]
            for options, header_db in (({}, db), ({"dbName": db}, "default")):
                results = run_batch(endpoint, token, queries, options=options, **{"DB-Name": header_db})
                for item, (first_id, pk_field) in zip(results, expected, strict=True):
                    assert_two_vector_hits(item, first_id, pk_field=pk_field)
        # An explicit default database in the body must also override a non-default header.
        (body_default,) = run_batch(endpoint, token, [search_request(alias)], {"dbName": "default"}, **{"DB-Name": db})
        assert_two_vector_hits(body_default, BASE_ID)
        explicit = run_batch(endpoint, token, [search_request(alias, dbName=db)], **{"DB-Name": f"{db}_missing"})
        assert_two_vector_hits(explicit[0], 41, pk_field="doc_id")
        default = run_batch(endpoint, token, [search_request(alias)])
        assert_two_vector_hits(default[0], BASE_ID)

    def test_structure_and_expired_budget(self, endpoint, token, search_targets):
        """Distinguish invalid batches from per-item failures and expired budgets.
        1. Send malformed envelopes, missing targets and valid searches with omitted, zero and positive timeouts.
        2. Expect no batch data for malformed input, named errors for missing targets and deadlines only at zero.
        """
        _, shared, other, _ = search_targets
        valid_search = {"search": search_request(shared)}
        for payload, code, reason in (
            ({}, 1101, "at least one"),
            ({"requests": []}, 1101, "at least one"),
            ({"requests": [valid_search, {}]}, 1100, "requests[1]"),
            ({"requests": [valid_search], "timeoutMs": -1}, 1100, "timeout"),
        ):
            response = post_search(endpoint, token, "execute_dql", payload)
            batch = response.json()
            assert_error(batch, code, reason)
            assert "data" not in batch, batch
        # A valid envelope can contain only failures. Each must name its own missing target.
        absent = [shared + "_missing", other + "_missing"]
        failed = run_batch(endpoint, token, [search_request(name) for name in absent])
        for item, name in zip(failed, absent, strict=True):
            assert_error(item, 100, name)
        searches = [search_request(shared), search_request(other)]
        for options in ({}, {"timeoutMs": 0}, {"timeoutMs": 10000}):
            items = run_batch(endpoint, token, searches, {"maxConcurrency": 1, **options})
            for item, first_id in zip(items, (BASE_ID, 21), strict=True):
                if options.get("timeoutMs") == 0:
                    assert_error(item, TIMEOUT_CODE, "deadline")
                else:
                    assert_two_vector_hits(item, first_id)


class TestExecuteDQLValidation:
    """Exercise the REST batch envelope separately from ordinary Search validation."""

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        "invalid",
        [
            {"query": {}},
            {"hybridSearch": {}},
            {"search": {}, "query": {}},
            {"search": None},
            {"collectionName": "unwrapped", "limit": 1},
        ],
    )
    def test_invalid_operation_rejects_entire_batch(self, endpoint, token, default_targets, invalid):
        """Reject unsupported REST envelopes.
        1. Insert an invalid operation between two valid searches.
        2. Require error 1100 identifying requests[1] and no data payload.
        """
        self._assert_invalid_operation(endpoint, token, default_targets, invalid)

    @staticmethod
    def _assert_invalid_operation(endpoint, token, default_targets, invalid):
        shared, other = default_targets
        body = {"requests": [{"search": search_request(shared)}, invalid, {"search": search_request(other)}]}
        response = post_search(endpoint, token, "execute_dql", body)
        batch = response.json()
        assert_error(batch, 1100, "requests[1]")
        assert "data" not in batch, batch

    @pytest.mark.tags(CaseLabel.L2)
    def test_unsupported_operations_and_item_options(self, endpoint, token, default_targets):
        """Separate envelope validation from nested search options.
        1. Try unsupported operations and put timeoutMs and dependsOn at each level.
        2. Check envelope rejection and compare currently ignored nested options with the baseline.
        """
        shared, _ = default_targets
        query = search_request(shared)
        valid = {"search": query}

        def sample():
            result = post_search(
                endpoint,
                token,
                "query",
                {
                    "collectionName": shared,
                    "filter": "",
                    "limit": 3,  # Two fixture rows plus one to detect an unexpected insert.
                    "outputFields": ["id", "marker"],
                    "consistencyLevel": "Strong",
                },
            ).json()
            assert result["code"] == 0, result
            return sorted((int64_value(row["id"]), int64_value(row["marker"])) for row in result["data"])

        for op in ("union", "rerank", "lookup", "subQuery", "executeDql"):
            self._assert_invalid_operation(endpoint, token, default_targets, {op: {}})
        # Use valid write bodies and check each rejection before trying the next one.
        before = sample()
        assert before == [(BASE_ID + i, FIRST_MARKER[BASE_ID] + i) for i in range(2)]
        for operation in (
            {"insert": {"collectionName": shared, "data": [{"id": 19, "marker": 71, "vector": [0.0, 1.0]}]}},
            {"delete": {"collectionName": shared, "filter": f"id == {BASE_ID}"}},
        ):
            self._assert_invalid_operation(endpoint, token, default_targets, operation)
            assert sample() == before, operation
        baseline = run_batch(endpoint, token, [query])[0]["search"]
        assert_hits(baseline, BASE_ID, [0, 1, 1, 0], [2, 2], [1, 0, 1, 0])
        for key, value in (("timeoutMs", 0), ("dependsOn", 1)):
            self._assert_invalid_operation(endpoint, token, default_targets, {**valid, key: value})
            # Inside search these options are currently ignored (see #57032).
            result = run_batch(endpoint, token, [{**query, key: value}])[0]["search"]
            assert result["topks"] == baseline["topks"]
            assert result["data"] == baseline["data"]

    @pytest.mark.tags(CaseLabel.L1)
    def test_input_failures_are_positional(self, endpoint, token, default_targets):
        """Preserve valid neighbors around a bad Search.
        1. Compare each malformed input with native Search and batch it between valid items.
        2. Check the same failure cause at index 1, with ID 21 on the left and ID 22 on the right.
        """
        _, other = default_targets
        valid = search_request(other, data=[[1.0, 0.0]], limit=1)
        no_input = {k: v for k, v in valid.items() if k != "data"}
        right = search_request(other, data=[[0.0, 1.0]], limit=1, ids=[])
        neighbors = [post_search(endpoint, token, "search", query).json() for query in (valid, right)]
        for offset, response in enumerate(neighbors):
            assert response["code"] == 0, response
            assert_hits(response, 21, [offset], [1], [1])
        for invalid, code, keywords in (
            (no_input, 1802, ("ids", "data")),
            ({**no_input, "ids": []}, 1802, ("ids",)),
            ({**valid, "ids": [22]}, 1100, ("ids", "data", "mutually exclusive")),
            ({**valid, "data": [[1.0, 2.0, 3.0]]}, 1801, ("dimension",)),
            ({**valid, "filter": "id =="}, 1100, ("expression", "id ==")),
            ({**valid, "limit": 16385}, 1100, ("16385", "16384")),
            ({**no_input, "ids": [21, 21]}, 1100, ("duplicate", "ID")),
            ({**no_input, "ids": [21, 99999]}, 1100, ("missing", "99999")),
        ):
            native = post_search(endpoint, token, "search", invalid).json()
            assert_error(native, code, *keywords)
            left_result, failure, right_result = run_batch(endpoint, token, [valid, invalid, right])
            assert_error(failure, code, *keywords)
            for item, expected in zip((left_result, right_result), neighbors, strict=True):
                assert item["search"]["topks"] == expected["topks"]
                assert item["search"]["data"] == expected["data"]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "options, expected",
        [
            ({}, 0),
            ({"limit": 0}, 1100),
            ({"limit": 1}, 0),
            ({"filter": "id < 0", "limit": 2}, 0),
        ],
    )
    def test_ordinary_defaults_and_empty_hits(self, endpoint, token, default_targets, options, expected):
        """Match ordinary limit validation and empty filters.
        1. Vary the limit and predicate on a two-vector request through both endpoints.
        2. Check the 3.0 default limit, zero-limit error, empty groups and ordered hits.
        """
        shared, _ = default_targets
        query = search_request(shared)
        query.pop("limit")
        query.update(options)
        native = post_search(endpoint, token, "search", query).json()
        item = run_batch(endpoint, token, [query])[0]
        assert item["code"] == native["code"] == expected, (native, item)
        if expected:
            assert "data" not in native
            for error in (item, native):
                message = error["message"].casefold()
                assert "limit" in message or "topk" in message, error
                assert "0" in message, error
            return
        if "filter" in options:
            assert_empty_search(native, 2)
            assert_empty_search(item["search"], 2)
        else:
            if "limit" in options:
                assert_hits(native, BASE_ID, [0, 1], [1, 1], [1, 1])
            else:
                # Both 3.0 endpoints default to 100, so both rows match each query.
                assert_hits(native, BASE_ID, [0, 1, 1, 0], [2, 2], [1, 0, 1, 0])
            assert item["search"]["topks"] == native["topks"]
            assert item["search"]["data"] == native["data"]

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_options_do_not_merge_hits(self, endpoint, token, default_targets):
        """Keep overlapping search results independent.
        1. Set each unsupported batch option around searches with distinct offsets.
        2. Expect per-query topks of [2] and [1] and unchanged ordered hits and projections.
        """
        _, other = default_targets
        queries = [search_request(other, data=[[1.0, 0.0]], limit=k, offset=offset) for k, offset in [(2, 0), (1, 1)]]
        baseline = run_batch(endpoint, token, queries)
        assert_hits(baseline[0]["search"], 21, [0, 1], [2], [1, 0])
        assert_hits(baseline[1]["search"], 21, [1], [1], [0])
        expected = [item["search"]["data"] for item in baseline]
        # Unsupported top-level options currently have no effect on the independent results (#57032).
        for key, value in (
            ("union", True),
            ("rerank", {}),
            ("offset", 9),
            ("limit", 1),
        ):
            items = run_batch(endpoint, token, queries, {key: value})
            assert [item["search"]["topks"] for item in items] == [[2], [1]], key
            assert [item["search"]["data"] for item in items] == expected, key

    @pytest.mark.tags(CaseLabel.L2)
    def test_invalid_concurrency_and_connection_reuse(self, endpoint, token, default_targets):
        """R04. Recover from malformed requests and an HTTP timeout on one connection.
        1. Check concurrency boundaries, then alternate malformed and valid POSTs under each encoding.
        2. Verify encoding, query groups, projected markers, scores and reuse of the socket after a timeout.
        """
        _, other = default_targets
        body = {"requests": [{"search": search_request(other)}]}
        for value in (0, 2**32 - 1):
            items = run_batch(endpoint, token, [search_request(other)], {"maxConcurrency": value})
            assert_two_vector_hits(items[0], 21)

        # ExecuteDQL rejects an expired header before reading the body and closes the HTTP/1 connection.
        expired = post_search(endpoint, token, "execute_dql", body, expected_status=408, **{"Request-Timeout": "0"})
        error = expired.json()
        assert_error(error, TIMEOUT_CODE, "timeout")
        assert "data" not in error, error

        # Use a direct connection so a pool cannot silently replace a closed socket.
        target = urlsplit(endpoint)
        connection_type = HTTPSConnection if target.scheme == "https" else HTTPConnection
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        with closing(connection_type(target.hostname, target.port, timeout=30)) as conn:
            conn.connect()
            original = conn.sock

            def post(operation, payload, encoding=None, *, expire=False):
                accept = "gzip, identity;q=0" if encoding == "gzip" else "identity"
                options = {**headers, "Accept-Encoding": accept}
                if expire:
                    options["Request-Timeout"] = "0"
                path = f"{target.path.rstrip('/')}/v2/vectordb/{operation}"
                data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                conn.request("POST", path, data, options)
                with conn.getresponse() as response:
                    raw = response.read()
                    assert conn.sock is original, operation
                    assert response.getheader("Content-Encoding") == encoding, operation
                    result = json.loads(gzip.decompress(raw) if encoding else raw)
                    if expire and response.status == 408:
                        assert_error(result, TIMEOUT_CODE, "timeout")
                    else:
                        assert response.status == 200, (operation, response.status, result)
                        if expire:
                            # The handler can return the context deadline before the middleware timer fires.
                            assert_error(result, TIMEOUT_CODE, "deadline")
                    return result

            for value in (-1, 0.5, "1", True, 2**32):
                batch = post("entities/execute_dql", {**body, "maxConcurrency": value})
                assert_error(batch, 1801, "maxConcurrency")
                assert "data" not in batch, (value, batch)

            # The HTTP middleware deadline is independent of ExecuteDQL's per-batch timeoutMs.
            expired = post("collections/list", {}, expire=True)
            assert "data" not in expired, expired
            recovered = post("collections/list", {})
            assert recovered["code"] == 0 and other in recovered["data"], recovered

            for operation, payload in [
                ("entities/execute_dql", body),
                ("entities/search", search_request(other)),
                ("entities/query", {"collectionName": other, "filter": "id == 21", "consistencyLevel": "Strong"}),
                ("collections/describe", {"collectionName": other}),
            ]:
                for encoding in ("gzip", None):
                    error = post(operation, b"{", encoding)
                    assert_error(error, 1801, "json")
                    result = post(operation, payload, encoding)
                    assert result["code"] == 0, result
                    if operation == "entities/execute_dql":
                        (item,) = result["data"]
                        assert item["code"] == item["search"]["code"] == 0, item
                        search = item["search"]
                    elif operation == "entities/search":
                        search = result
                    elif operation == "entities/query":
                        assert [int64_value(row["id"]) for row in result["data"]] == [21]
                        continue
                    else:
                        assert result["data"]["collectionName"] == other
                        continue
                    assert_hits(search, 21, [0, 1, 1, 0], [2, 2], [1, 0, 1, 0])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("allow_int64", ["true", "false"])
    def test_mixed_aggregation(self, endpoint, token, default_targets, allow_int64):
        """F06. Isolate aggregation conflicts.
        1. Mix two invalid aggregations with valid aggregated and ordinary searches.
        2. Check both errors, one marker bucket per query and two ordinary hits per query.
        """
        _, other = default_targets
        valid = search_request(other, limit=2)
        agg = {**valid, "limit": 1, "searchAggregation": {"fields": ["marker"], "size": 1, "topHits": {"size": 1}}}
        by_id = {k: v for k, v in agg.items() if k != "data"}
        by_id["ids"] = [21]
        headers = {"Accept-Type-Allow-Int64": allow_int64}
        as_json = int if allow_int64 == "true" else str
        result = run_batch(endpoint, token, [agg, by_id, {**agg, "offset": 1}, valid], **headers)
        assert_error(result[1], 1100, "ids", "searchAggregation")
        assert_error(result[2], 1100, "offset", "searchAggregation")
        aggregated = result[0]["search"]
        assert "topks" not in aggregated
        assert aggregated["aggTopks"] == [1, 1]
        assert len(aggregated["data"]) == 2
        for i, group in enumerate(aggregated["data"]):
            (bucket,) = group["buckets"]
            (key,) = bucket["key"]
            assert key["fieldName"] == "marker"
            (hit,) = bucket["hits"]
            assert set(hit) == {"id", "marker", "distance"}
            marker = FIRST_MARKER[21] + i
            for actual, expected in (
                (key["value"], marker),
                (bucket["count"], 1),
                (hit["id"], 21 + i),
                (hit["marker"], marker),
            ):
                assert type(actual) is as_json and actual == as_json(expected)
            assert hit["distance"] == pytest.approx(1.0)
        plain = result[3]["search"]
        assert "aggTopks" not in plain
        assert_hits(plain, 21, [0, 1, 1, 0], [2, 2], [1, 0, 1, 0], as_json=as_json)

    @pytest.mark.tags(CaseLabel.L2)
    def test_write_and_projection_round_trip(self, endpoint, token, request):
        """R02/R04. Preserve nulls, vectors and dynamic values after an invalid insert.
        1. Contrast growing visibility before flush, then check sealed Search and single- and two-row Get and Query.
        2. Compare scalar, vector and struct fields across ordinary and fused searches. Check title-only projection.
        """
        name = resource_name("dql_projection")
        collections = CollectionClient(endpoint, token)
        register_collection_cleanup(request, collections, name)
        created = collections.collection_create(
            {
                "collectionName": name,
                "schema": {
                    "autoId": False,
                    "enableDynamicField": True,
                    "fields": [
                        {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                        {
                            "fieldName": "title",
                            "dataType": "VarChar",
                            "nullable": True,
                            "elementTypeParams": {"max_length": "32"},
                        },
                        {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "2"}},
                    ],
                    "structFields": [
                        {
                            "fieldName": "parts",
                            "fields": [
                                {
                                    "fieldName": "position",
                                    "dataType": "Array",
                                    "elementDataType": "Int32",
                                    "elementTypeParams": {"max_capacity": "2"},
                                }
                            ],
                        }
                    ],
                },
                "indexParams": [{"fieldName": "vector", "indexName": "flat", "indexType": "FLAT", "metricType": "IP"}],
            }
        )
        assert created["code"] == 0, created
        collections.wait_load_completed(name, timeout=90)
        rows = [
            {"id": 7, "vector": [1.0, 0.0], "title": None, "source": "docs", "parts": [{"position": 1}]},
            {
                "id": 8,
                "vector": [0.0, 1.0],
                "title": "faq",
                "source": "manual",
                "parts": [{"position": 2}, {"position": 3}],
            },
        ]
        with requests.Session() as session:
            if token:
                session.headers["Authorization"] = f"Bearer {token}"
            url = f"{endpoint}/v2/vectordb/entities/insert"
            malformed = session.post(url, data=b"{", headers={"Content-Type": "application/json"}, timeout=30)
            assert malformed.status_code == 200, malformed.text
            assert_error(malformed.json(), 1801, "json")
            rsp = session.post(url, json={"collectionName": name, "data": rows}, timeout=30)
            assert rsp.status_code == 200, rsp.text
            assert rsp.json()["code"] == 0, rsp.text
        fields = ["vector", "title", "source", "parts"]

        def check_rows(values, expected, *, search=True):
            for value, row in zip(values, expected, strict=True):
                assert set(value) == (set(row) | {"distance"} if search else set(row)), value
                assert int64_value(value["id"]) == row["id"]
                assert {key: value[key] for key in fields} == {key: row[key] for key in fields}

        default = search_request(name, limit=1, outputFields=fields)
        query = {**default, "searchParams": {"ignoreGrowing": True}}
        # Omitting the option after True must restore growing visibility in the same batch.
        visible = {**default, "searchParams": {"ignoreGrowing": False}}
        growing, excluded, following = run_batch(endpoint, token, [visible, query, default])
        for item in (growing, following):
            check_rows(item["search"]["data"], rows)
            assert item["search"]["topks"] == [1, 1]
            assert [hit["distance"] for hit in item["search"]["data"]] == pytest.approx([1, 1])
        assert_empty_search(excluded["search"], 2)

        flushed = collections.flush(name)
        assert flushed["code"] == 0, flushed
        # Flush can finish before handoff. Both queries search the same visible rows.
        by_id = {row["id"]: row for row in rows}
        deadline = time.monotonic() + 60
        while True:
            response = post_search(endpoint, token, "search", query)
            native = response.json()
            assert native["code"] == 0, native
            if not native["data"]:
                assert_empty_search(native, 2)
            else:
                # With one sealed row both queries hit it. The orthogonal query scores zero.
                assert native["topks"] == [1, 1]
                keys = [int64_value(hit["id"]) for hit in native["data"]]
                assert keys in ([7, 7], [8, 8], [7, 8]), native
                check_rows(native["data"], [by_id[pk] for pk in keys])
                # The query vectors are the two unit axes, so IP selects one coordinate.
                scores = [by_id[pk]["vector"][i] for i, pk in enumerate(keys)]
                assert [hit["distance"] for hit in native["data"]] == pytest.approx(scores)
                if keys == [7, 8]:
                    break
            if time.monotonic() >= deadline:
                pytest.fail(f"{name}: expected sealed hits [7, 8], got {native}")
            time.sleep(0.5)

        full, limited = run_batch(endpoint, token, [query, {**query, "outputFields": ["title"]}])
        hits = full["search"]["data"]
        assert hits == native["data"]
        assert full["search"]["topks"] == limited["search"]["topks"] == [1, 1]
        assert limited["search"]["data"] == [{k: hit[k] for k in ("id", "distance", "title")} for hit in hits]

        # Single rows distinguish the selectors. Reading both rows checks alignment across a null title.
        for op, selector, expected in [
            ("get", {"id": [7]}, rows[:1]),
            ("query", {"filter": "id == 8"}, rows[1:]),
            ("get", {"id": [7, 8]}, rows),
            ("query", {"filter": "id in [7,8]"}, rows),
        ]:
            body = {"collectionName": name, "outputFields": fields, "consistencyLevel": "Strong", **selector}
            data = post_search(endpoint, token, op, body).json()
            assert data["code"] == 0, data
            check_rows(sorted(data["data"], key=lambda row: int64_value(row["id"])), expected, search=False)

        # Only 8 contributes to both lists. Replaying either branch must change the fused ranking.
        fused = {
            "collectionName": name,
            "search": [
                {"annsField": "vector", "data": [[1.0, 0.0]], "limit": 2},
                {"annsField": "vector", "data": [[0.8, 0.2]], "limit": 2, "filter": "id == 8"},
            ],
            "rerank": {"strategy": "rrf", "params": {"k": 60}},
            "limit": 2,
            "outputFields": fields,
            "consistencyLevel": "Strong",
        }
        for op in ("advanced_search", "hybrid_search"):
            data = post_search(endpoint, token, op, fused).json()
            assert data["code"] == 0, data
            assert data["topks"] == [2], data
            check_rows(reversed(data["data"]), rows)
            assert [hit["distance"] for hit in data["data"]] == pytest.approx([1 / 62 + 1 / 61, 1 / 61])


@pytest.mark.tags(CaseLabel.RBAC)
class TestExecuteDQLRBAC:
    def test_invalid_credentials_rejected(self, endpoint, token, search_targets):
        """Require authentication before serving a cached search.
        1. Run an authorized search and repeat it with missing and invalid credentials.
        2. Expect HTTP 401 with code 1800 and no result data in both rejected responses.
        """
        _, shared, _, _ = search_targets
        query = search_request(shared)
        (allowed,) = run_batch(endpoint, token, [query])
        assert_two_vector_hits(allowed, BASE_ID)
        for credentials in (None, "unknown:bad"):
            response = post_search(
                endpoint, credentials, "execute_dql", {"requests": [{"search": query}]}, expected_status=401
            )
            result = response.json()
            assert_error(result, 1800, "authenticated")
            assert "data" not in result, result

    def test_cached_targets_still_require_search_privilege(self, endpoint, token, search_targets, request):
        """Enforce collection privileges in each batch position, including after cache warmup.
        1. Grant Search on one collection and interleave denied requests within and across databases.
        2. Check the denied privilege, database and code 1401, and exact hits for both allowed neighbors.
        3. Verify that only authorized callers see the dimension error in Search and ExecuteDQL.
        """
        db, shared, other, _ = search_targets
        user, role, password = resource_name("searcher"), resource_name("search_role"), "searcher123"
        users, roles = UserClient(endpoint, token), RoleClient(endpoint, token)

        def register_cleanup(action, payload):
            def cleanup():
                response = action(payload)
                assert response["code"] == 0, (action.__name__, response)

            request.addfinalizer(cleanup)

        rsp = users.user_create({"userName": user, "password": password})
        assert rsp["code"] == 0, rsp
        register_cleanup(users.user_drop, {"userName": user})
        rsp = roles.role_create({"roleName": role})
        assert rsp["code"] == 0, rsp
        register_cleanup(roles.role_drop, {"roleName": role})
        grant = {
            "roleName": role,
            "objectType": "Collection",
            "objectName": shared,
            "privilege": "Search",
            "dbName": "default",
        }
        rsp = roles.role_grant(grant)
        assert rsp["code"] == 0, rsp
        register_cleanup(roles.role_revoke, grant)
        binding = {"userName": user, "roleName": role}
        rsp = users.user_grant(binding)
        assert rsp["code"] == 0, rsp
        register_cleanup(users.user_revoke, binding)

        allowed = search_request(shared, dbName="default")
        limited = search_request(shared, dbName="default", limit=1)
        credentials = f"{user}:{password}"

        def check_denial(result, query, code):
            assert result["code"] == code, result
            # A bare "search" also matches the generated username and collection names.
            assert re.search(r"\bPrivilegeSearch\b", result["message"]), result
            assert f"`{query.get('dbName', 'default')}`" in result["message"], result

        def check_denied_item(query, position):
            searches = [allowed, limited]
            searches.insert(position, query)
            results = run_batch(endpoint, credentials, searches, {"maxConcurrency": 2})
            rejected = results.pop(position)
            check_denial(rejected, query, PRIVILEGE_NOT_PERMITTED)
            assert_two_vector_hits(results[0], BASE_ID)
            assert_hits(results[1]["search"], BASE_ID, [0, 1], [1, 1], [1, 1])

        for denied, first_id, pk_field in (
            (search_request(other), 21, "id"),
            (search_request(shared, dbName=db), 41, "doc_id"),
        ):
            # The same credentials must still be denied after a privileged caller warms the target.
            for position in (1, 0, 2):
                if position == 0:
                    warm = run_batch(endpoint, token, [denied])
                    assert_two_vector_hits(warm[0], first_id, pk_field=pk_field)
                check_denied_item(denied, position)

            # Dimension validation needs the collection schema. Check privileges first.
            invalid = {**denied, "data": [[1.0, 0.0, 0.0]]}
            authorized = post_search(endpoint, token, "search", invalid)
            assert_error(authorized.json(), 1801, "dimension")
            (invalid_item,) = run_batch(endpoint, token, [invalid])
            assert_error(invalid_item, 1801, "dimension")

            check_denied_item(invalid, 1)
            forbidden = post_search(endpoint, credentials, "search", invalid, expected_status=403)
            body = forbidden.json()
            check_denial(body, invalid, UNEXPECTED_ERROR)
            assert "data" not in body, body
