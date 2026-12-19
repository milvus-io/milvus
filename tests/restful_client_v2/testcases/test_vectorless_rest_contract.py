"""REST v2 scalar collection contract and FLAT/L2 positive control."""

import pytest
from base.testbase import TestBase
from utils.constant import CaseLabel
from utils.utils import gen_collection_name


class TestVectorlessRestContract(TestBase):
    connect_with_pymilvus = False

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("with_vector", [False, True], ids=["scalar", "vector_control"])
    def test_query_search_hybrid(self, with_vector):
        """
        target: verify REST query and search contracts with and without a vector field
        method: load ten rows and call query, search, hybrid search and advanced search
        expected: query returns IDs 5 through 9; each search returns the known hit or the no-vector-field error
        """
        name = gen_collection_name(prefix="vectorless_rest")
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "score", "dataType": "Int32", "nullable": True},
        ]
        payload = {
            "collectionName": name,
            "schema": {"autoId": False, "enableDynamicField": False, "fields": fields},
            "params": {"consistencyLevel": "Strong"},
        }
        rows = [{"id": i, "score": i} for i in range(10)]
        if with_vector:
            fields.append({"fieldName": "emb", "dataType": "FloatVector", "elementTypeParams": {"dim": "2"}})
            payload["indexParams"] = [{"fieldName": "emb", "indexName": "emb", "indexType": "FLAT", "metricType": "L2"}]
            for row in rows:
                row["emb"] = [float(row["id"]), 0.0]
        resp = self.collection_client.collection_create(payload)
        assert resp["code"] == 0, resp

        def load():
            resp = self.collection_client.collection_load(collection_name=name)
            assert resp["code"] == 0, resp
            self.wait_collection_load_completed(name)
            state = self.vector_client.post(
                f"{self.endpoint}/v2/vectordb/collections/get_load_state",
                data={"collectionName": name},
            )
            assert state.status_code == 200, state.text
            assert state.json()["code"] == 0 and state.json()["data"]["loadState"] == "LoadStateLoaded", state.text

        # VectorClient requests JSON numbers for Int64. Casting would hide fractional IDs and booleans.
        def row_values(row):
            pk, score = row["id"], row["score"]
            assert type(pk) is int and (score is None or type(score) is int), row
            return pk, score

        def verify_write(response, operation, expected_ids):
            assert response["code"] == 0, response
            count = response["data"][f"{operation}Count"]
            assert type(count) is int and count == len(expected_ids), response
            ids = response["data"][f"{operation}Ids"]
            assert ids == expected_ids and all(type(pk) is int for pk in ids), response

        def verify_rows(expected):
            scope = {"collectionName": name, "consistencyLevel": "Strong", "filter": "id >= 0"}

            def query(**options):
                response = self.vector_client.post(
                    f"{self.endpoint}/v2/vectordb/entities/query", data={**scope, **options}
                )
                assert response.status_code == 200, response.text
                result = response.json()
                assert result["code"] == 0, result
                return result["data"]

            filtered = query(filter="score >= 5", outputFields=["id", "score"])
            assert sorted(row_values(r) for r in filtered) == [
                (pk, value) for pk, value in expected if value is not None and value >= 5
            ]
            nulls = query(filter="score IS NULL", outputFields=["id", "score"])
            assert sorted(row_values(r) for r in nulls) == [(pk, None) for pk, value in expected if value is None]
            counts = query(outputFields=["count(*)"])
            assert counts == [{"count(*)": len(expected)}] and type(counts[0]["count(*)"]) is int, counts
            seen = []
            for offset in range(0, len(expected) + 3, 3):
                page = query(outputFields=["id", "score"], offset=offset, limit=3, orderByFields=["id:asc"])
                actual = [row_values(row) for row in page]
                assert actual == expected[offset : offset + 3]
                seen.extend(actual)
            assert seen == expected
            got = self.vector_client.vector_get(
                {
                    "collectionName": name,
                    "id": list(range(11)),
                    "outputFields": ["id", "score"],
                    "consistencyLevel": "Strong",
                }
            )
            assert got["code"] == 0, got
            assert sorted(row_values(row) for row in got["data"]) == expected

        expected_index = "emb" if with_vector else None

        def snapshot():
            response = self.vector_client.post(
                f"{self.endpoint}/v2/vectordb/collections/describe", data={"collectionName": name}
            )
            assert response.status_code == 200, response.text
            body = response.json()
            assert body["code"] == 0, body
            desc = body["data"]
            assert desc["load"] == "LoadStateLoaded", desc
            assert desc["autoId"] is False and desc["enableDynamicField"] is False, desc
            actual = {field["name"]: field for field in desc["fields"]}
            assert len(actual) == len(desc["fields"]), desc["fields"]
            assert {key: field["type"] for key, field in actual.items()} == {
                field["fieldName"]: field["dataType"] for field in fields
            }
            assert [key for key, field in actual.items() if field["primaryKey"]] == ["id"]
            assert actual["score"]["nullable"] is True
            indexes = [(index["indexName"], index["fieldName"]) for index in desc["indexes"]]
            assert indexes == ([(expected_index, expected_index)] if expected_index else []), desc
            return {key: desc[key] for key in ("collectionID", "fields", "structFields", "functions", "indexes")}

        def search_contract():
            before = snapshot()
            requests = []
            for field in ({}, {"annsField": "emb"}):
                search = {"data": [[7.0, 0.0]], "limit": 1, **field}
                hybrid = {"search": [search], "rerank": {"strategy": "rrf", "params": {"k": 60}}, "limit": 1}
                requests.extend([("search", search), ("hybrid_search", hybrid), ("advanced_search", hybrid)])
            for field in ({}, {"annsField": "emb"}):
                requests.append(("search", {"ids": [7], "limit": 1, **field}))
            for route, body in requests:
                if with_vector:
                    body = {**body, "outputFields": ["score"]}
                response = self.vector_client.post(
                    f"{self.endpoint}/v2/vectordb/entities/{route}",
                    data={**body, "collectionName": name, "consistencyLevel": "Strong"},
                )
                assert response.status_code == 200, response.text
                result = response.json()
                if with_vector:
                    assert result["code"] == 0, result
                    assert [row_values(hit) for hit in result["data"]] == [(7, 7)], result
                    if route == "search":
                        distance = result["data"][0]["distance"]
                        assert type(distance) in (int, float) and distance == pytest.approx(0.0), result
                else:
                    assert result["code"] == 1100, result
                    assert f"collection {name} has no vector field, search is not supported" in result["message"]
                assert snapshot() == before, (route, body)

        expected = [(i, i) for i in range(10)]
        load()
        verify_rows([])
        if not with_vector:
            probe = {"data": [[1.0, 0.0]], "limit": 1}
            hybrid = {"search": [probe], "rerank": {"strategy": "rrf", "params": {"k": 60}}, "limit": 1}
            for route, body in (
                ("search", probe),
                ("search", {"ids": [7], "limit": 1}),
                ("hybrid_search", hybrid),
                ("advanced_search", hybrid),
            ):
                for invalid, code in (
                    (body, 1802),
                    ({**body, "collectionName": name, "limit": "invalid"}, 1801),
                    ({**body, "collectionName": name + "_absent"}, 100),
                ):
                    response = self.vector_client.post(f"{self.endpoint}/v2/vectordb/entities/{route}", data=invalid)
                    assert response.status_code == 200 and response.json()["code"] == code, (route, response.text)
                    assert "has no vector field" not in response.json().get("message", "")
            search_contract()
            verify_rows([])
        resp = self.vector_client.vector_insert({"collectionName": name, "data": rows})
        verify_write(resp, "insert", list(range(10)))
        verify_rows(expected)
        if not with_vector:
            sentinel = {"id": 10, "score": None}
            resp = self.vector_client.vector_insert({"collectionName": name, "data": [sentinel]})
            verify_write(resp, "insert", [10])
            expected.append((10, None))
            verify_rows(expected)

        def verify_stage():
            search_contract()
            verify_rows(expected)
            if not with_vector:
                for score in (42, 7):
                    result = self.vector_client.vector_upsert(
                        {"collectionName": name, "data": [{"id": 7, "score": score}]}
                    )
                    verify_write(result, "upsert", [7])
                    verify_rows(expected[:7] + [(7, score)] + expected[8:])

        verify_stage()
        resp = self.collection_client.flush(name)
        assert resp["code"] == 0, resp
        verify_stage()
        for indexed in (False,) if with_vector else (False, True):
            resp = self.collection_client.flush(name)
            assert resp["code"] == 0, resp
            resp = self.collection_client.collection_release(collection_name=name)
            assert resp["code"] == 0, resp
            if indexed:
                resp = self.index_client.index_create(
                    {
                        "collectionName": name,
                        "indexParams": [{"fieldName": "score", "indexName": "score", "indexType": "INVERTED"}],
                    }
                )
                assert resp["code"] == 0, resp
                expected_index = "score"
            load()
            verify_stage()
        if not with_vector:
            invalid_field = {
                "fieldName": "emb",
                "dataType": "FloatVector",
                "nullable": False,
                "elementTypeParams": {"dim": "2"},
            }
            before = snapshot()
            for route, options, reason in (
                ("add", {"schema": invalid_field}, "added field must be nullable"),
                ("drop", {"fieldName": "id"}, "cannot drop primary key field"),
            ):
                response = self.vector_client.post(
                    f"{self.endpoint}/v2/vectordb/collections/fields/{route}",
                    data={"collectionName": name, **options},
                )
                assert response.status_code == 200, response.text
                rejection = response.json()
                assert rejection["code"] == 1100 and reason in rejection["message"], rejection
                assert snapshot() == before
                verify_rows(expected)
            result = self.vector_client.vector_upsert({"collectionName": name, "data": [{"id": 7, "score": 42}]})
            verify_write(result, "upsert", [7])
            verify_rows(expected[:7] + [(7, 42)] + expected[8:])
            payload = {"collectionName": name, "id": [7], "outputFields": ["id", "score"], "consistencyLevel": "Strong"}
            result = self.vector_client.vector_get(payload)
            assert result["code"] == 0 and [row_values(r) for r in result["data"]] == [(7, 42)], result
            result = self.vector_client.vector_delete({"collectionName": name, "filter": "id == 7"})
            assert result["code"] == 0, result
            deleted = result["data"]["deleteCount"]
            assert type(deleted) is int and deleted == 1, result
            result = self.vector_client.vector_get(payload)
            assert result["code"] == 0 and result["data"] == [], result
            verify_rows(expected[:7] + expected[8:])
            result = self.vector_client.vector_insert({"collectionName": name, "data": [{"id": 7, "score": None}]})
            verify_write(result, "insert", [7])
            verify_rows(expected[:7] + [(7, None)] + expected[8:])
