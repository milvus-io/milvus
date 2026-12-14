import time
import uuid

import requests


def test_collection_pin_lifecycle(endpoint, token):
    name = f"pin_{uuid.uuid4().hex}"
    headers = {"Authorization": f"Bearer {token}"}

    def post(path, **body):
        response = requests.post(
            f"{endpoint}/v2/vectordb/{path}",
            json={"collectionName": name, **body},
            headers=headers,
            timeout=60,
        )
        response.raise_for_status()
        result = response.json()
        assert result["code"] == 0, result
        return result["data"]

    def wait_for(path, accept, **body):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            result = post(path, **body)
            if accept(result):
                return result
            time.sleep(0.25)
        raise AssertionError(f"{path} did not converge, last response {result}")

    def wait_pin(state):
        return wait_for("collections/get_pin_state", lambda value: value["state"] == state)

    def insert(start):
        rows = [
            {"id": i, "vector": [float((i + j) % 101) for j in range(8)], "age": i % 70}
            for i in range(start, start + 2000)
        ]
        assert post("entities/insert", data=rows)["insertCount"] == len(rows)
        post("collections/flush")

    post(
        "collections/create",
        schema={
            "autoId": False,
            "enableDynamicField": False,
            "fields": [
                {"fieldName": "id", "dataType": "Int64", "isPrimary": True, "elementTypeParams": {}},
                {"fieldName": "age", "dataType": "Int64", "elementTypeParams": {}},
                {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "8"}},
            ],
        },
        indexParams=[{"fieldName": "vector", "indexName": "vector", "metricType": "L2"}],
    )
    try:
        insert(0)
        post("collections/release")
        post("collections/pin", duration="5m")
        first = wait_pin("ready")
        assert first["readyAtUnixMs"] > 0 and first["progress"] == 100
        assert first["expiresAtUnixMs"] - first["readyAtUnixMs"] == 300000
        insert(2000)
        wait_for("indexes/describe", lambda indexes: int(indexes[0]["indexedRows"]) == 4000, indexName="vector")
        post("indexes/create", indexParams=[{"fieldName": "age", "indexName": "age_idx", "indexType": "INVERTED"}])
        wait_for("indexes/describe", lambda indexes: int(indexes[0]["indexedRows"]) == 4000, indexName="age_idx")
        rows = post("entities/query", filter="age == 1 and id in [1, 2031]", outputFields=["id", "age"])
        assert {int(row["id"]) for row in rows} == {1, 2031}
        hits = post("entities/search", data=[[float(i) for i in range(8)]], limit=1, outputFields=["id"])
        assert len(hits) == 1 and 0 <= int(hits[0]["id"]) < 4000
        assert wait_pin("ready")["expiresAtUnixMs"] == first["expiresAtUnixMs"]

        post("collections/pin", duration="never")
        assert wait_pin("ready")["expiresAtUnixMs"] == 0
        post("collections/pin", duration="2s")
        expired = wait_pin("expired")
        assert expired["expiresAtUnixMs"] - expired["readyAtUnixMs"] == 2000
        assert post("collections/get_load_state")["loadState"] == "LoadStateLoaded"
        for _ in range(2):
            assert post("collections/unpin")["state"] == "unpinned"

        post("collections/pin", duration="never")
        wait_pin("ready")
        post("collections/release")
        assert post("collections/get_pin_state")["state"] == "unpinned"
        assert post("collections/get_load_state")["loadState"] == "LoadStateNotLoad"
    finally:
        post("collections/drop")
