import json
import logging

import pytest
from api import milvus


@pytest.mark.parametrize("status,code", [(200, 0), (200, 1401), (403, 1401)])
def test_user_request_logs_omit_credentials(caplog, monkeypatch, tmp_path, status, code):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(milvus, "ENABLE_LOG_SAVE", True)
    headers = {"authorization": "Bearer dummy-token", "RequestId": "trace-id"}
    payload = {"userName": "example", "password": "dummy-old", "newPassword": "dummy-new"}

    def post(url, **kwargs):
        assert kwargs["headers"]["authorization"] == "Bearer dummy-token"
        assert json.loads(kwargs["data"]) == payload
        response = milvus.requests.Response()
        response.status_code = status
        response._content = json.dumps({"code": code, "message": "dummy-echo"}).encode()
        return response

    monkeypatch.setattr(milvus.requests, "post", post)
    with caplog.at_level(logging.DEBUG):
        milvus.Requests().post("/v2/vectordb/users/update_password", headers=headers, data=payload)

    for output in (caplog.text, (tmp_path / "request_response.jsonl").read_text()):
        assert "trace-id" in output
        assert "dummy-" not in output
