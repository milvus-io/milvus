import gzip
import json
from uuid import uuid4

import pytest
import requests
from api.milvus import CollectionClient
from utils.constant import CaseLabel

LIST = "collections/list"
DEFAULT_DB = {"dbName": "default"}
REQUIRE_GZIP = "gzip, identity;q=0"
REQUIRE_BR = "br, identity;q=0"


@pytest.fixture
def post(endpoint, token):
    with requests.Session() as session:
        session.headers.update({"Content-Type": "application/json", "Accept-Type-Allow-Int64": "true"})
        if token:
            session.headers["Authorization"] = f"Bearer {token}"

        def send(path, body, *, accept="identity", content_encoding=None):
            headers = {"Accept-Encoding": accept}
            if content_encoding:
                headers["Content-Encoding"] = content_encoding
            url = f"{endpoint.rstrip('/')}/v2/vectordb/{path}"
            with session.post(url, data=body, headers=headers, stream=True, timeout=30) as response:
                # Reading .content or .json() here would hide the on-wire encoding.
                return response, response.raw.read(decode_content=False)

        yield send


@pytest.fixture
def collection(request, endpoint, token):
    client = CollectionClient(endpoint, token)
    name = f"test_rest_compression_{uuid4().hex}"

    def drop_if_created():
        result = client.collection_has(collection_name=name)
        assert result["code"] == 0, result
        if result["data"]["has"]:
            result = client.collection_drop({"collectionName": name})
            assert result["code"] == 0, result

    # Quick creation can fail during indexing or loading after the collection exists.
    request.addfinalizer(drop_if_created)
    result = client.collection_create({"collectionName": name, "dimension": 4, "metricType": "L2"})
    assert result["code"] == 0, result
    client.wait_load_completed(name)
    return name


def success_data(response, body, *, encoding=None):
    assert response.status_code == 200, (response.status_code, body[:300])
    assert response.headers.get("Content-Encoding") == encoding
    if encoding == "gzip":
        body = gzip.decompress(body)
    result = json.loads(body)
    assert result["code"] == 0, result
    return result["data"]


def header_tokens(response, name):
    return {value.strip().lower() for value in response.headers[name].split(",")}


@pytest.mark.tags(CaseLabel.L0)
class TestHTTPCompression:
    def test_gzip_response(self, post):
        """Force compression even for an empty collection list and decode the wire bytes."""
        response, body = post(LIST, json.dumps(DEFAULT_DB), accept=REQUIRE_GZIP)
        assert isinstance(success_data(response, body, encoding="gzip"), list)
        assert {"gzip", "zstd"} <= header_tokens(response, "Accept-Encoding")
        assert "accept-encoding" in header_tokens(response, "Vary")

    def test_gzip_request(self, post):
        """Send an actual gzip member and explicitly request an identity response."""
        upload = gzip.compress(json.dumps(DEFAULT_DB).encode())
        response, body = post(LIST, upload, content_encoding="gzip")
        assert isinstance(success_data(response, body), list)

    @pytest.mark.parametrize(("coding", "status"), [("gzip", 400), ("br", 415)])
    def test_invalid_request_encoding(self, post, coding, status):
        response, body = post(LIST, json.dumps(DEFAULT_DB), content_encoding=coding)
        assert response.status_code == status, body
        assert json.loads(body)["code"] == 1100
        if status == 415:
            assert {"gzip", "zstd"} <= header_tokens(response, "Accept-Encoding")

    @pytest.mark.parametrize(
        ("accept", "status"),
        [("gzip;q=0, identity", 200), ("gzip;q=0, identity;q=0", 406), (REQUIRE_BR, 406)],
    )
    def test_response_negotiation(self, post, accept, status):
        """The mandatory gzip branch of negotiation is covered by test_gzip_response."""
        response, body = post(LIST, json.dumps(DEFAULT_DB), accept=accept)
        assert response.status_code == status, body
        if status == 406:
            assert body == b""
        else:
            assert isinstance(success_data(response, body), list)


@pytest.mark.tags(CaseLabel.L1)
class TestHTTPCompressionWrites:
    def test_gzip_insert_and_query(self, post, collection):
        """A rejected insert has no effect; accepted data survives a multi-batch gzip query."""
        # The REST query writer emits batches of 256 rows.
        rows = [{"id": i, "text": f"row-{i}", "vector": [float(i), 0.0, 0.0, 0.0]} for i in range(1, 514)]
        insert = {"collectionName": collection, "data": rows[:1]}
        response, body = post("entities/insert", json.dumps(insert), accept=REQUIRE_BR)
        assert response.status_code == 406, body
        assert body == b""

        get = {"collectionName": collection, "id": [rows[0]["id"]], "consistencyLevel": "Strong"}
        assert success_data(*post("entities/get", json.dumps(get))) == []

        insert["data"] = rows
        upload = gzip.compress(json.dumps(insert).encode())
        data = success_data(*post("entities/insert", upload, content_encoding="gzip"))
        assert data["insertCount"] == len(rows)

        query = json.dumps(
            {
                "collectionName": collection,
                "filter": "id >= 1",
                "limit": len(rows),
                "outputFields": ["id", "text", "vector"],
                "consistencyLevel": "Strong",
            }
        )
        for accept, coding in [("identity", None), (REQUIRE_GZIP, "gzip")]:
            actual = success_data(*post("entities/query", query, accept=accept), encoding=coding)
            assert sorted(actual, key=lambda row: row["id"]) == rows
