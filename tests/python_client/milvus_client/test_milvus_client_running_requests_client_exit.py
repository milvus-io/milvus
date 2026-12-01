"""Verify registry cleanup when the client ends an in-flight request."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import grpc
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.running_requests_helpers import (
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from pymilvus import MilvusException


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("exit_kind", ["deadline", "client-cancel", "disconnect"])
def test_client_exit_removes_running_request(exit_kind, management_clients, monkeypatch):
    app, operator = management_clients
    collection = f"running_requests_client_exit_{uuid4().hex}"
    expr = "id >= 0"
    handler = app._get_connection()
    original = handler._stub.Search
    ready = Event()
    calls = []

    def capture(*args, **kwargs):
        kwargs["timeout"] = 1 if exit_kind == "deadline" else 90
        call = original.future(*args, **kwargs)
        calls.append(call)
        ready.set()
        return call.result()

    with search_collection(operator, collection) as vectors, monkeypatch.context() as patch:
        patch.setattr(handler._stub, "Search", capture)
        with ThreadPoolExecutor(max_workers=1) as pool:
            search = pool.submit(search_for_management, app, collection, vectors, expr)
            assert ready.wait(30), "Search RPC was not issued"
            row = wait_for_requests(operator, collection, {expr: search})[expr]
            assert row.cancellable
            if exit_kind == "client-cancel":
                assert calls[0].cancel()
            elif exit_kind == "disconnect":
                handler._channel.close()

            with pytest.raises((grpc.RpcError, grpc.FutureCancelledError, MilvusException)) as failure:
                search.result(timeout=95)
            error = failure.value
            if exit_kind == "deadline":
                if isinstance(error, grpc.RpcError):
                    assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                else:
                    assert isinstance(error, MilvusException) and error.code == 10001, error
                    assert "context deadline exceeded" in str(error).lower(), error
            elif exit_kind == "client-cancel":
                assert isinstance(error, MilvusException) and error.code == 1, error
                assert isinstance(error.__cause__, grpc.FutureCancelledError), error
            else:
                assert isinstance(error, MilvusException) and error.code == 1, error
                assert isinstance(error.__cause__, ValueError) and "Channel closed" in str(error.__cause__), error
        if exit_kind != "disconnect":
            assert len(calls) == 1
        deadline = monotonic() + 10
        while monotonic() < deadline:
            if all(
                item.request_id != row.request_id for item in management_records(operator, collection_name=collection)
            ):
                break
            sleep(0.02)
        else:
            pytest.fail(f"Request {row.request_id} remained registered after {exit_kind}")
