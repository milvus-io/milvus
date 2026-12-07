"""Shared setup and observation helpers for running-request E2E tests."""

import logging
from contextlib import ExitStack, contextmanager
from time import monotonic, sleep

import numpy as np
import pytest
from pymilvus import DataType, MilvusClient

DIM = 128
ROWS = 100_000
NQ = 16_384
TOPK = 10


@contextmanager
def _drop_after_use(app, collection):
    """Keep the original failure visible if an unavailable server also prevents cleanup."""
    try:
        yield
    except BaseException:
        try:
            app.drop_collection(collection, timeout=30)
        except Exception:
            logging.getLogger(__name__).warning("Collection cleanup also failed: %s", collection, exc_info=True)
        raise
    else:
        app.drop_collection(collection, timeout=30)


@contextmanager
def search_collection(app, collection, *, fields=("vector",), index_type="FLAT", rows=ROWS, on_insert=None):
    with ExitStack() as resources:
        schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        for field in fields:
            schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
        app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=120)
        resources.enter_context(_drop_after_use(app, collection))
        generator = np.random.default_rng(1113)
        for start in range(0, rows, 5000):
            count = min(5000, rows - start)
            columns = [generator.random((count, DIM), dtype=np.float32).tolist() for _ in fields]
            batch = [
                {"id": start + offset, **dict(zip(fields, vectors))} for offset, vectors in enumerate(zip(*columns))
            ]
            app.insert(collection, batch, timeout=60)
            if on_insert is not None:
                on_insert(batch)
        app.flush(collection, timeout=120)
        indexes = app.prepare_index_params()
        index_params = {"nlist": 128} if index_type == "IVF_FLAT" else {}
        for field in fields:
            indexes.add_index(field, index_type=index_type, metric_type="L2", params=index_params)
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        visible = app.query(
            collection,
            filter="id >= 0",
            output_fields=["count(*)"],
            consistency_level="Strong",
            timeout=30,
        )
        assert visible == [{"count(*)": rows}], (collection, visible)
        yield generator.random((NQ, DIM), dtype=np.float32)


def resolve_endpoint(host, port, uri):
    """Honor the same --uri precedence as the standard client framework."""
    return (uri or f"http://{host}:{port}").rstrip("/")


@pytest.fixture
def running_requests_endpoint(host, port, uri):
    return resolve_endpoint(host, port, uri)


@pytest.fixture
def management_clients(host, port, uri, token):
    """Use the configured endpoint for both clients, including on Standalone."""
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=resolve_endpoint(host, port, uri),
                token=token,
                dedicated=True,
                grpc_options={"grpc.use_local_subchannel_pool": 1},
            )
            resources.callback(client.close)
            clients.append(client)
        yield tuple(clients)


def search_for_management(client, collection, vectors, expr):
    return client.search(
        collection,
        vectors,
        anns_field="vector",
        filter=expr,
        limit=TOPK,
        search_params={"metric_type": "L2"},
        timeout=90,
    )


def assert_running_request_owner_answer(result, owning_proxy_id):
    owner_answers = [node for node in result.node_results if node.node_id == owning_proxy_id]
    assert len(owner_answers) == 1, f"Expected one List outcome for owning Proxy {owning_proxy_id}: {result}"
    (owner_answer,) = owner_answers
    assert owner_answer.answered and not owner_answer.unimplemented, owner_answer


def management_records(operator, *, owning_proxy_id=None, **filters):
    result = operator.list_running_requests(timeout=10, **filters)
    assert result.complete and result.node_results, result
    if owning_proxy_id is not None:
        assert_running_request_owner_answer(result, owning_proxy_id)
    return result.requests


def wait_for_requests(operator, collection, calls, request_type="Search"):
    """Locate in-flight calls keyed by distinct filter expressions within this collection."""
    deadline = monotonic() + 30
    while monotonic() < deadline:
        matches = [
            row
            for row in management_records(operator, collection_name=collection)
            if row.type == request_type and row.expr in calls
        ]
        if {row.expr for row in matches} == calls.keys():
            assert len(matches) == len(calls), matches
            return {row.expr: row for row in matches}
        for call in calls.values():
            if call.done():
                call.result()
                pytest.fail(f"{request_type} completed before List captured all expected requests")
        sleep(0.02)
    pytest.fail("List did not capture all expected requests within 30 seconds")
