"""Compatibility with an older PyMilvus build that has no management methods."""

import json
import subprocess
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import NQ, TOPK, search_collection
from milvus_client.running_requests_helpers import management_clients as management_clients

WORKER = Path(__file__).resolve().parents[1] / "running_requests_legacy_worker.py"


@pytest.fixture(params=["python", "go"])
def legacy_sdk(request):
    if request.param == "python":
        interpreter = environ.get("MILVUS_RUNNING_REQUEST_OLD_PYTHON")
        if not interpreter:
            pytest.skip("Requires MILVUS_RUNNING_REQUEST_OLD_PYTHON with PyMilvus 3.0.2")
        return [interpreter, str(WORKER)], "3.0.2"
    executable = environ.get("MILVUS_RUNNING_REQUEST_OLD_GO")
    if not executable:
        pytest.skip("Requires MILVUS_RUNNING_REQUEST_OLD_GO built from tests/go_client/compat/running_requests_v2")
    return [executable], "2.6.5"


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "HybridSearch", "Query"])
def test_legacy_sdk_dql_and_rest_cancel(kind, legacy_sdk, management_clients, host, port, token, tmp_path):
    app, _ = management_clients
    command, expected_version = legacy_sdk
    collection = f"running_requests_legacy_{uuid4().hex}"
    uri = f"http://{host}:{port}"
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    reason = f"legacy-cancel-{uuid4().hex}"

    def post(action, payload):
        reply = requests.post(f"{uri}/v2/vectordb/requests/running/{action}", headers=headers, json=payload, timeout=10)
        reply.raise_for_status()
        body = reply.json()
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
        ), data
        return data

    def start(vectors, expr, limit):
        vector_file = tmp_path / "vectors.f32"
        np.asarray(vectors, dtype="<f4").tofile(vector_file)
        config = {
            "uri": uri,
            "token": token,
            "kind": kind,
            "collection": collection,
            "expr": expr,
            "limit": limit,
            "vectors": str(vector_file),
        }
        child = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert child.stdin is not None
        with child.stdin:
            json.dump(config, child.stdin)
        child.stdin = None
        return child

    def read(child):
        stdout, _ = child.communicate(timeout=100)
        assert child.returncode == 0, child.returncode
        reply = json.loads(stdout)
        assert reply["version"] == expected_version, reply
        assert reply["native_list"] is False and reply["native_cancel"] is False, reply
        assert reply["rpc_count"] == 1, reply
        return reply

    with search_collection(app, collection) as vectors:
        expected_filter = "id in [1, 2]"
        with start(vectors[:1], expected_filter, 2) as control:
            try:
                expected = read(control)
            finally:
                if control.poll() is None:
                    control.kill()
        assert "code" not in expected, expected
        if kind == "Query":
            assert expected["count"] == 2 and sorted(row["id"] for row in expected["rows"]) == [1, 2]
        else:
            assert expected["count"] == 1 and sorted(hit["id"] for hit in expected["hits"]) == [1, 2]

        expr = "id >= 0"
        nq = 8192 if kind == "HybridSearch" else NQ
        with start(vectors[:nq], expr, 16384 if kind == "Query" else TOPK) as child:
            try:
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    data = post("list", {"collectionName": collection})
                    matches = [row for row in data["requests"] or [] if row["expr"] == expr]
                    if matches:
                        assert len(matches) == 1 and matches[0]["type"] == kind and matches[0]["cancellable"], matches
                        request_id = matches[0]["requestId"]
                        break
                    if child.poll() is not None:
                        pytest.fail(f"Legacy DQL ended before List captured it: {read(child)}")
                    sleep(0.02)
                else:
                    pytest.fail("REST List did not capture the legacy DQL request")

                result = post("cancel", {"requestIds": [request_id], "reason": reason})
                assert [row["requestId"] for row in result["canceled"]] == [request_id], result
                assert result["notFound"] == result["undetermined"] == [], result
                outcome = read(child)
                assert outcome["code"] == 3002 and reason in outcome["message"], outcome
            finally:
                if child.poll() is None:
                    child.kill()
        remaining = post("list", {"collectionName": collection})["requests"] or []
        assert all(row["requestId"] != request_id for row in remaining)
