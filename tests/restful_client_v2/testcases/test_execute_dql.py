import pytest
import requests
from api.milvus import AliasClient, CollectionClient, DatabaseClient, RoleClient, UserClient, VectorClient
from utils.constant import CaseLabel
from utils.utils import gen_unique_str

BASE_ID = 2**53 + 1
TIMEOUT_CODE = 10001
PRIVILEGE_NOT_PERMITTED = 1401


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


def post_search(endpoint, token, operation, body, **headers):
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return requests.post(f"{endpoint}/v2/vectordb/entities/{operation}", json=body, headers=headers, timeout=30)


def assert_error(result, code, *keywords):
    """Check the cause without depending on a complete server error string."""
    assert result["code"] == code, result
    message = result["message"].casefold()
    for keyword in keywords:
        assert keyword.casefold() in message, result


def run_batch(endpoint, token, searches, options=None, **headers):
    body = {"requests": [{"search": item} for item in searches], **(options or {})}
    response = post_search(endpoint, token, "execute_dql", body, **headers)
    assert response.status_code == 200, response.text
    batch = response.json()
    assert batch["code"] == 0, batch
    assert len(batch["data"]) == len(searches), batch
    for item in batch["data"]:
        if item["code"] == 0:
            assert item["search"]["code"] == 0, item
        else:
            assert item["message"] and "search" not in item, item
    return batch["data"]


@pytest.fixture(scope="class")
def search_targets(endpoint, token, request):
    db = gen_unique_str("execute_dql_db")
    shared = gen_unique_str("execute_dql_shared")
    other = gen_unique_str("execute_dql_other")
    alias = gen_unique_str("execute_dql_alias")
    database = DatabaseClient(endpoint, token)
    collections = CollectionClient(endpoint, token)
    vectors = VectorClient(endpoint, token)
    aliases = AliasClient(endpoint, token)
    rsp = database.database_create({"dbName": db})
    assert rsp["code"] == 0, rsp
    request.addfinalizer(lambda: database.database_drop({"dbName": db}))

    for db_name, collection, pk in [("default", shared, BASE_ID), ("default", other, 21), (db, shared, 41)]:
        rsp = collections.collection_create(
            {
                "collectionName": collection,
                "schema": {
                    "autoId": False,
                    "fields": [
                        {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                        {"fieldName": "marker", "dataType": "Int64"},
                        {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "2"}},
                    ],
                },
                "indexParams": [{"fieldName": "vector", "indexName": "flat", "indexType": "FLAT", "metricType": "IP"}],
            },
            db_name=db_name,
        )
        assert rsp["code"] == 0, rsp
        request.addfinalizer(
            lambda name=collection, target_db=db_name: collections.collection_drop(
                {"collectionName": name}, db_name=target_db
            )
        )
        rsp = vectors.vector_insert(
            {
                "collectionName": collection,
                "data": [
                    {"id": pk, "marker": BASE_ID, "vector": [1.0, 0.0]},
                    {"id": pk + 1, "marker": BASE_ID + 1, "vector": [0.0, 1.0]},
                ],
            },
            db_name=db_name,
        )
        assert rsp["code"] == 0, rsp
        collections.wait_load_completed(collection, db_name=db_name, timeout=90)

    for db_name in ("default", db):
        rsp = aliases.create_alias({"dbName": db_name, "collectionName": shared, "aliasName": alias})
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda target_db=db_name: aliases.drop_alias({"dbName": target_db, "aliasName": alias}))
    return db, shared, other, alias


@pytest.mark.tags(CaseLabel.L0)
class TestExecuteDQL:
    @pytest.mark.parametrize("allow_int64", ["true", "false"])
    def test_ordered_native_results(self, endpoint, token, search_targets, allow_int64):
        _, shared, other, _ = search_targets
        searches = [
            search_request(shared, filter=f"id == {BASE_ID}"),
            search_request(other),
            search_request(shared, filter=f"id == {BASE_ID + 1}", data=[[0.0, 1.0]]),
            search_request(shared, filter="id < 0"),
            {},
            search_request(shared, data="invalid"),
        ]
        headers = {"Accept-Type-Allow-Int64": allow_int64}
        results = run_batch(endpoint, token, searches, {"maxConcurrency": 3}, **headers)
        for query, result in zip(searches[:4], results[:4]):
            item = result["search"]
            ordinary = post_search(endpoint, token, "search", query, **headers).json()
            assert result["code"] == item["code"] == ordinary["code"] == 0, (item, ordinary)
            assert item["data"] == ordinary["data"], (item, ordinary)
            assert item.get("topks") == ordinary.get("topks"), (item, ordinary)
            assert item.keys() == ordinary.keys(), (item, ordinary)
        assert results[0]["search"]["topks"] == [1, 1]
        expected_id = BASE_ID if allow_int64 == "true" else str(BASE_ID)
        assert results[0]["search"]["data"][0]["id"] == expected_id
        assert results[0]["search"]["data"][0]["marker"] == expected_id
        assert results[1]["search"]["topks"] == [2, 2]
        assert results[3]["search"]["data"] == []
        for missing, malformed in (results[4:], run_batch(endpoint, token, searches[4:])):
            assert_error(missing, 1802, "collectionName")
            assert_error(malformed, 1801, "data")

    def test_high_concurrency_preserves_every_result(self, endpoint, token, search_targets):
        _, shared, other, _ = search_targets
        targets = [(shared, BASE_ID), (other, 21), (shared, BASE_ID + 1)] * 7
        searches = [search_request(name, filter=f"id == {pk}", data=[[1.0, 0.0]]) for name, pk in targets]
        results = run_batch(endpoint, token, searches, {"maxConcurrency": 2**32 - 1})
        for (_, pk), item in zip(targets, results):
            assert item["code"] == 0, item
            assert [int(hit["id"]) for hit in item["search"]["data"]] == [pk], item

    def test_database_precedence(self, endpoint, token, search_targets):
        db, shared, _, alias = search_targets
        headers = {"DB-Name": db}
        results = run_batch(
            endpoint,
            token,
            [search_request(alias), search_request(shared, dbName="default"), search_request(alias, dbName="")],
            **headers,
        )
        assert [result["code"] for result in results] == [0, 0, 0], results
        assert [int(result["search"]["data"][0]["id"]) for result in results] == [41, BASE_ID, 41]
        results = run_batch(endpoint, token, [search_request(alias, dbName=db)], **{"DB-Name": f"{db}_missing"})
        assert results[0]["code"] == 0, results
        assert int(results[0]["search"]["data"][0]["id"]) == 41
        results = run_batch(endpoint, token, [search_request(alias)])
        assert results[0]["code"] == 0, results
        assert int(results[0]["search"]["data"][0]["id"]) == BASE_ID

    def test_structure_and_expired_budget(self, endpoint, token, search_targets):
        _, shared, _, _ = search_targets
        valid_search = {"search": search_request(shared)}
        for payload, code, reason in (
            ({"requests": []}, 1101, "at least one"),
            ({"requests": [valid_search, {}]}, 1100, "requests[1]"),
            ({"requests": [valid_search], "timeoutMs": -1}, 1100, "timeout"),
        ):
            batch = post_search(endpoint, token, "execute_dql", payload).json()
            assert_error(batch, code, reason)
            assert "data" not in batch, batch
        results = run_batch(
            endpoint, token, [search_request(shared), search_request(shared)], {"timeoutMs": 0, "maxConcurrency": 1}
        )
        for item in results:
            assert_error(item, TIMEOUT_CODE, "deadline")
        assert run_batch(endpoint, token, [search_request(shared)], {"timeoutMs": 10000})[0]["code"] == 0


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
    def test_invalid_operation_rejects_entire_batch(self, endpoint, token, search_targets, invalid):
        self._assert_invalid_operation(endpoint, token, search_targets, invalid)

    @staticmethod
    def _assert_invalid_operation(endpoint, token, search_targets, invalid):
        _, shared, other, _ = search_targets
        body = {"requests": [{"search": search_request(shared)}, invalid, {"search": search_request(other)}]}
        response = post_search(endpoint, token, "execute_dql", body)
        assert response.status_code == 200, response.text
        batch = response.json()
        assert_error(batch, 1100, "requests[1]")
        assert "data" not in batch, batch

    @pytest.mark.tags(CaseLabel.L2)
    def test_unsupported_operations_and_item_options(self, endpoint, token, search_targets):
        _, shared, _, _ = search_targets
        query = search_request(shared)
        valid = {"search": query}
        for op in ("union", "rerank", "lookup", "subQuery", "executeDql", "insert", "delete"):
            self._assert_invalid_operation(endpoint, token, search_targets, {op: {}})
        baseline = run_batch(endpoint, token, [query])[0]["search"]
        for key, value in (("timeoutMs", 0), ("dependsOn", 1)):
            self._assert_invalid_operation(endpoint, token, search_targets, {**valid, key: value})
            # Inside search these options are currently ignored (see #57032).
            result = run_batch(endpoint, token, [{**query, key: value}])[0]["search"]
            assert result["topks"] == baseline["topks"] == [2, 2]
            assert result["data"] == baseline["data"]

    @pytest.mark.tags(CaseLabel.L1)
    def test_input_failures_are_positional(self, endpoint, token, search_targets):
        _, _, other, _ = search_targets
        valid = search_request(other, data=[[1.0, 0.0]], limit=1)
        no_input = {k: v for k, v in valid.items() if k != "data"}
        with_empty_ids = post_search(endpoint, token, "search", {**valid, "ids": []}).json()
        assert with_empty_ids["code"] == 0, with_empty_ids
        for invalid, code, keywords in (
            (no_input, 1802, ("ids", "data")),
            ({**no_input, "ids": []}, 1802, ("ids",)),
            ({**valid, "data": [[1.0, 2.0, 3.0]]}, 1801, ("dimension",)),
            ({**valid, "filter": "id =="}, 1100, ("expression", "id ==")),
            ({**valid, "limit": 16385}, 1100, ("16385", "16384")),
            ({**no_input, "ids": [21, 21]}, 1100, ("duplicate", "ID")),
            ({**no_input, "ids": [21, 99999]}, 1100, ("missing", "99999")),
        ):
            native = post_search(endpoint, token, "search", invalid).json()
            assert_error(native, code, *keywords)
            results = run_batch(endpoint, token, [valid, invalid, {**valid, "ids": []}])
            assert_error(results[1], code, *keywords)
            assert results[0]["code"] == results[2]["code"] == 0, results
            assert results[0]["search"]["data"] == results[2]["search"]["data"] == with_empty_ids["data"]
            assert int(results[0]["search"]["data"][0]["id"]) == 21

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "options, expected",
        [
            ({}, 1101),
            ({"limit": 0}, 1100),
            ({"limit": 1}, 0),
            ({"filter": "id < 0", "limit": 2}, 0),
        ],
    )
    def test_ordinary_defaults_and_empty_hits(self, endpoint, token, search_targets, options, expected):
        _, shared, _, _ = search_targets
        query = search_request(shared)
        query.pop("limit")
        query.update(options)
        native = post_search(endpoint, token, "search", query).json()
        item = run_batch(endpoint, token, [query])[0]
        assert item["code"] == native["code"] == expected, (native, item)
        if expected:
            assert "search" not in item and "data" not in native
            for error in (item, native):
                message = error["message"].casefold()
                assert "limit" in message or "topk" in message, error
                assert ("required" if expected == 1101 else "0") in message, error
            return
        assert item["search"]["data"] == native["data"]
        assert len(native["data"]) == (0 if "filter" in options else 2)
        assert item["search"].get("topks") == native.get("topks")

    @pytest.mark.tags(CaseLabel.L1)
    def test_explain_search_limit(self, endpoint, token, search_targets):
        _, shared, _, _ = search_targets
        query = search_request(shared, limit=1)
        response = post_search(endpoint, token, "explain_dql", {"search": query}).json()
        assert response["code"] == 0, response
        assert response["data"]["vector_search"]["topk"] == 1
        assert run_batch(endpoint, token, [query])[0]["search"]["topks"] == [1, 1]

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_options_do_not_merge_hits(self, endpoint, token, search_targets):
        _, _, other, _ = search_targets
        queries = [search_request(other, data=[[1.0, 0.0]], limit=k, offset=offset) for k, offset in [(2, 0), (1, 1)]]
        baseline = run_batch(endpoint, token, queries)
        expected = [item["search"]["data"] for item in baseline]
        assert [[int(hit["id"]) for hit in hits] for hits in expected] == [[21, 22], [22]]
        # Unsupported top-level options currently have no effect on the independent results (#57032).
        for key, value in (
            ("union", True),
            ("rerank", {}),
            ("offset", 9),
            ("limit", 1),
        ):
            items = run_batch(endpoint, token, queries, {key: value})
            assert [item["search"]["data"] for item in items] == expected, key

    @pytest.mark.tags(CaseLabel.L2)
    def test_invalid_concurrency_and_connection_reuse(self, endpoint, token, search_targets):
        _, _, other, _ = search_targets
        body = {"requests": [{"search": search_request(other)}]}
        for value in (0, 2**32 - 1):
            items = run_batch(endpoint, token, [search_request(other)], {"maxConcurrency": value})
            assert items[0]["search"]["topks"] == [2, 2]
        # Check that malformed POSTs do not break the next call on the same HTTP session.
        with requests.Session() as session:
            if token:
                session.headers["Authorization"] = f"Bearer {token}"
            url = f"{endpoint}/v2/vectordb/entities/execute_dql"
            for value in (-1, 0.5, "1", True, 2**32):
                rsp = session.post(url, json={**body, "maxConcurrency": value}, timeout=30)
                assert rsp.status_code == 200, rsp.text
                batch = rsp.json()
                assert_error(batch, 1801, "maxConcurrency")
                assert "data" not in batch, (value, batch)
            for operation, payload in [
                ("entities/execute_dql", body),
                ("entities/search", search_request(other)),
                ("entities/query", {"collectionName": other, "filter": "id == 21"}),
                ("collections/describe", {"collectionName": other}),
            ]:
                url = f"{endpoint}/v2/vectordb/{operation}"
                for encoding in ("gzip", "identity"):
                    session.headers["Accept-Encoding"] = encoding
                    error = session.post(url, data=b"{", headers={"Content-Type": "application/json"}, timeout=30)
                    assert_error(error.json(), 1801, "json")
                    response = session.post(url, json=payload, timeout=30)
                    assert response.status_code == 200, response.text
                    result = response.json()
                    assert result["code"] == 0, result
                    if operation == "entities/execute_dql":
                        (item,) = result["data"]
                        assert item["code"] == item["search"]["code"] == 0, item
                        assert item["search"]["topks"] == [2, 2]
                        assert [int(hit["id"]) for hit in item["search"]["data"]] == [21, 22, 22, 21]

    @pytest.mark.tags(CaseLabel.L2)
    def test_mixed_aggregation(self, endpoint, token, search_targets):
        """F06: keep each query's top hit and isolate invalid aggregation options."""
        _, _, other, _ = search_targets
        valid = search_request(other, limit=1)
        agg = {**valid, "searchAggregation": {"fields": ["marker"], "size": 1, "topHits": {"size": 1}}}
        by_id = {k: v for k, v in agg.items() if k != "data"}
        by_id["ids"] = [21]
        result = run_batch(endpoint, token, [agg, by_id, {**agg, "offset": 1}, valid])
        assert_error(result[1], 1100, "ids", "searchAggregation")
        assert_error(result[2], 1100, "offset", "searchAggregation")
        aggregated = result[0]["search"]
        assert aggregated["aggTopks"] == [1, 1]
        assert [int(q["buckets"][0]["hits"][0]["id"]) for q in aggregated["data"]] == [21, 22]
        assert result[3]["search"]["topks"] == [1, 1]
        assert [int(hit["id"]) for hit in result[3]["search"]["data"]] == [21, 22]

    @pytest.mark.tags(CaseLabel.L2)
    def test_write_and_projection_round_trip(self, endpoint, token, request):
        """R02/R04: ordinary writes and reads preserve nulls, vectors and dynamic values."""
        name = gen_unique_str("dql_projection")
        collections = CollectionClient(endpoint, token)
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
                },
                "indexParams": [{"fieldName": "vector", "indexName": "flat", "indexType": "FLAT", "metricType": "IP"}],
            }
        )
        assert created["code"] == 0, created
        request.addfinalizer(lambda: collections.collection_drop({"collectionName": name}))
        collections.wait_load_completed(name, timeout=90)
        rows = [
            {"id": 7, "vector": [1.0, 0.0], "title": None, "source": "docs"},
            {"id": 8, "vector": [0.0, 1.0], "title": "faq", "source": "faq"},
        ]
        with requests.Session() as session:
            if token:
                session.headers["Authorization"] = f"Bearer {token}"
            url = f"{endpoint}/v2/vectordb/entities/insert"
            malformed = session.post(url, data=b"{", headers={"Content-Type": "application/json"}, timeout=30)
            assert_error(malformed.json(), 1801, "json")
            rsp = session.post(url, json={"collectionName": name, "data": rows}, timeout=30)
            assert rsp.json()["code"] == 0, rsp.text
        fields = ["vector", "title", "source"]
        query = search_request(name, limit=1, outputFields=fields)
        result = run_batch(endpoint, token, [query, {**query, "outputFields": ["title"]}])
        native = post_search(endpoint, token, "search", query).json()
        assert native["code"] == 0, native
        hits = result[0]["search"]["data"]
        assert hits == native["data"]
        assert [h["title"] for h in hits] == [None, "faq"]
        assert [h["source"] for h in hits] == ["docs", "faq"]
        projected = result[1]["search"]
        assert projected["topks"] == [1, 1]
        assert [int(h["id"]) for h in projected["data"]] == [7, 8]
        assert [h["title"] for h in projected["data"]] == [None, "faq"]
        assert all("source" not in h and "vector" not in h for h in projected["data"])
        for op, selector in [("get", {"id": [7, 8]}), ("query", {"filter": "id in [7,8]"})]:
            body = {"collectionName": name, "outputFields": fields, "consistencyLevel": "Strong", **selector}
            data = post_search(endpoint, token, op, body).json()
            assert data["code"] == 0, data
            values = sorted(data["data"], key=lambda row: int(row["id"]))
            assert [[row[f] for f in fields] for row in values] == [[row[f] for f in fields] for row in hits]


@pytest.mark.tags(CaseLabel.RBAC)
class TestExecuteDQLRBAC:
    def test_invalid_credentials_rejected(self, endpoint, search_targets):
        _, shared, _, _ = search_targets
        response = post_search(
            endpoint, "unknown:bad", "execute_dql", {"requests": [{"search": search_request(shared)}]}
        )
        assert response.json()["code"] != 0, response.text
        assert "data" not in response.json(), response.text

    def test_cached_targets_still_require_search_privilege(self, endpoint, token, search_targets, request):
        db, shared, _, _ = search_targets
        user, role, password = gen_unique_str("searcher"), gen_unique_str("search_role"), "searcher123"
        users, roles = UserClient(endpoint, token), RoleClient(endpoint, token)
        rsp = users.user_create({"userName": user, "password": password})
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda: users.user_drop({"userName": user}))
        rsp = roles.role_create({"roleName": role})
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda: roles.role_drop({"roleName": role}))
        grant = {
            "roleName": role,
            "objectType": "Collection",
            "objectName": shared,
            "privilege": "Search",
            "dbName": "default",
        }
        rsp = roles.role_grant(grant)
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda: roles.role_revoke(grant))
        binding = {"userName": user, "roleName": role}
        rsp = users.user_grant(binding)
        assert rsp["code"] == 0, rsp
        request.addfinalizer(lambda: users.user_revoke(binding))

        searches = [search_request(shared, dbName=db), search_request(shared, dbName="default")]
        warm = run_batch(endpoint, token, searches)
        assert [item["code"] for item in warm] == [0, 0]
        results = run_batch(endpoint, f"{user}:{password}", searches, {"maxConcurrency": 2})
        assert [item["code"] for item in results] == [PRIVILEGE_NOT_PERMITTED, 0], results
        assert int(results[1]["search"]["data"][0]["id"]) == BASE_ID
