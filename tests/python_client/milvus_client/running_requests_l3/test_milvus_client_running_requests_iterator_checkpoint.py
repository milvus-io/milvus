"""Original iterator checkpoint identity assertions, isolated from daily CI."""

import importlib
import os
from contextlib import ExitStack
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.running_requests_l3.iterator_support.l1_support import deployment as deployment
from milvus_client.running_requests_l3.iterator_support.l1_support import isolated_workload as isolated_workload
from milvus_client.running_requests_l3.iterator_support.l1_support import search_collection as search_collection
from milvus_client.running_requests_l3.iterator_support.l1_support import shared_dataset as shared_dataset
from milvus_client.running_requests_l3.iterator_support.l1_support import workload as workload
from milvus_client.running_requests_l3.iterator_support.native_worker import Native, complete
from milvus_client.test_milvus_client_running_requests_iterator import (
    test_cancel_iterator_batch_preserves_independent_iterator as check_iterator,
)

pytestmark = pytest.mark.tags(CaseLabel.L3)


@pytest.fixture(autouse=True)
def require_iterator_checkpoint():
    if os.getenv("MILVUS_T13_ITERATOR_CHECKPOINT") != "1" or not os.getenv("MILVUS_L1_CHECKPOINT_PROVIDER"):
        pytest.skip("Requires original iterator exit checkpoint provider")


def iterator_finish_checkpoint(collection, kind):
    assert kind == "Search"
    provider = importlib.import_module(os.environ["MILVUS_L1_CHECKPOINT_PROVIDER"])
    return provider.hold_request_exit(collection=collection, state="Running")


@pytest.mark.parametrize("transport", ["python", "rest", "go"])
def test_iterator_checkpoint_identity(transport, management_clients, monkeypatch, host, port, token):
    check_iterator(
        "Search",
        management_clients,
        monkeypatch,
        transport,
        host,
        port,
        token,
        finish_checkpoint=lambda collection: iterator_finish_checkpoint(collection, "Search"),
    )


@pytest.fixture(params=["go"])
def native(request, deployment, tmp_path):
    (uris, token, user, _) = deployment
    worker = Native(request.param, tmp_path / "native.stderr")
    request.addfinalizer(worker.close)
    for name, uri in zip(("a", "b"), uris.values()):
        worker.ok("connect", name, URI=uri, Token=token, DB="default")
    worker.nodes = set(uris)
    worker.owner = next(iter(uris))
    worker.user = user
    return worker


def listed(native, **filters):
    return complete(native, native.call("list", **filters))["requests"]


def canceled(native, ids, reason, **kwargs):
    result = complete(native, native.call("cancel", IDs=ids, Reason=reason, **kwargs))
    assert {r["request_id"] for r in result["canceled"]} == set(ids), result
    assert not result["not_found"] and (not result["undetermined"]), result
    return result


def terminal(native, call, reason):
    result = native.call("await", Call=call)
    assert not result["ok"] and result["code"] == 3002, {k: v for (k, v) in result.items() if k != "hits"}
    assert reason in result["message"], result


@pytest.mark.parametrize("kind", ["Search"])
def test_t13_native_iterator_batch_cancel(kind, native, workload, tmp_path):
    (_, _, collection, vectors) = workload
    vector_file = tmp_path / "iterator-vector.f32"
    np.asarray(vectors[:1], dtype="<f4").tofile(vector_file)
    page_size = 8192 if kind == "Search" else 16384
    base = dict(
        Kind=kind, Collection=collection, Vectors=str(vector_file), NQ=1, BatchSize=page_size, Limit=page_size * 3
    )
    opened = []
    outstanding = None

    def open_iterator(client):
        iterator = uuid4().hex
        expr = f"id >= -{int(iterator[:7], 16) + 1}"
        native.ok("iterator-open", client, **base, Call=iterator, Expr=expr)
        opened.append(iterator)
        return (iterator, expr)

    def submit_page(iterator):
        call = uuid4().hex
        native.ok("iterator-next", Call=call, RequestID=iterator, Kind=kind)
        return call

    def await_page(iterator):
        result = native.ok("await", Call=submit_page(iterator))
        ids = result["ids"]
        assert len(ids) == page_size and len(set(ids)) == page_size
        return set(ids)

    def rpc_count():
        return native.ok("counts", "a")["counts"].get(kind, 0)

    def records():
        return listed(native, Collection=collection, User=native.user)

    held = ExitStack()
    try:
        (target, expr) = open_iterator("a")
        (control, _) = open_iterator("b")
        await_page(target)
        first_control = await_page(control)
        before = rpc_count()
        checkpoint = held.enter_context(iterator_finish_checkpoint(collection, kind))
        outstanding = submit_page(target)
        hit = checkpoint.wait(timeout=15) if checkpoint else None
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [
                row
                for row in records()
                if row["type"] == kind and row["proxy_id"] == native.owner and (expr in row["expr"])
            ]
            if matches:
                assert len(matches) == 1, matches
                row = matches[0]
                break
            if native.ok("poll", Call=outstanding)["done"]:
                pytest.fail("OBSERVATION_WINDOW: native iterator batch ended before List captured it")
            sleep(0.02)
        else:
            pytest.fail("OBSERVATION_WINDOW: no native iterator batch captured")
        assert row["cancellable"] and row["state"] in {"Queued", "Running"}, row
        assert rpc_count() == before + 1
        request_id = row["request_id"]
        if hit:
            assert request_id == hit.request_id
        reason = "t13-native-iterator-" + uuid4().hex
        result = canceled(native, [request_id], reason)
        assert [item["request_id"] for item in result["canceled"]] == [request_id], result
        held.close()
        (call, outstanding) = (outstanding, None)
        terminal(native, call, reason)
        assert rpc_count() == before + 1, "Canceled iterator batch was retransmitted"
        assert request_id not in {item["request_id"] for item in records()}
        assert first_control.isdisjoint(await_page(control)), "Control iterator repeated IDs"
    finally:
        held.close()
        if outstanding is not None:
            native.call("await", Call=outstanding)
        for iterator in reversed(opened):
            native.ok("iterator-close", RequestID=iterator)
