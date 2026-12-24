"""Deterministic input and independent, PK-keyed checks for lookup tests."""

import json
import os
import time

import numpy as np
from common import common_func as cf
from common.compaction_utils import (
    call_compaction_rpc,
    expected_pk_policy,
    management_get,
    strict_pk_snapshot,
    wait_for_strict_pk_indexes,
)
from pymilvus import DataType, MilvusException, SegmentState
from pymilvus.client.grpc_handler import GrpcHandler


def pk_value(dtype, i, prefix="k"):
    return i if dtype == DataType.INT64 else f"{prefix}{i}"


def make_row(dtype, i, version=1, prefix="k"):
    # All coordinates are exactly representable float32 values, including after Parquet round trips.
    return {
        "id": pk_value(dtype, i, prefix),
        "row_token": f"row_{i}_v{version}",
        "version": version,
        "color": "red" if version == 1 else "blue",
        "vector": [float(i), float(version), float(i % 13), float(version * 7)],
    }


def create_pk_collection(suite, client, dtype, *, stats=False, extra=False):
    name = cf.gen_unique_str("pk_lookup_" + os.getenv("PYTEST_XDIST_WORKER", "main"))
    schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", dtype, is_primary=True, **({"max_length": 512} if dtype == DataType.VARCHAR else {}))
    schema.add_field("row_token", DataType.VARCHAR, max_length=64)
    schema.add_field("version", DataType.INT64)
    schema.add_field("color", DataType.VARCHAR, max_length=16)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
    if stats:
        schema.add_field("body", DataType.VARCHAR, max_length=64, enable_analyzer=True, enable_match=True)
        schema.add_field("attrs", DataType.JSON)
    if extra:
        schema.add_field("extra", DataType.INT64, nullable=True)
    indexes = client.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", index_name="vector", metric_type="L2")
    suite.create_collection(
        client,
        name,
        schema=schema,
        index_params=indexes,
        consistency_level="Strong",
        properties={"collection.autocompaction.enabled": "false"},
    )
    return name


def reload_collection(client, name):
    client.release_collection(name)
    client.load_collection(name)


def assert_rows(actual, expected):
    ids = [r["id"] for r in actual]
    assert len(ids) == len(set(ids)), f"duplicate PKs in {len(ids)} returned rows"
    assert set(ids) == expected.keys(), (set(ids) - expected.keys(), expected.keys() - set(ids))
    for r in actual:
        want = expected[r["id"]]
        for field, value in want.items():
            if field == "vector":
                assert np.array_equal(r[field], value), (r["id"], r[field], value)
            else:
                assert r[field] == value, (r["id"], field, r[field], value)


def assert_filtered_search(client, name, expr, expected, probe, *, top_k=None, partition_names=None):
    results = client.search(
        name,
        data=[probe],
        filter=expr,
        limit=top_k if top_k is not None else len(expected) + 1,
        anns_field="vector",
        partition_names=partition_names,
        search_params={"metric_type": "L2"},
        output_fields=["*"],
    )
    assert len(results) == 1, f"expected one query, received {len(results)}"
    hits = results[0]
    distances = {}
    for key, row in expected.items():
        delta = np.asarray(row["vector"], dtype=np.float64) - probe
        distances[key] = float(delta @ delta)
    nearest = sorted(distances.values())[:top_k]
    assert len(hits) == len(nearest)
    actual = []
    for hit in hits:
        key, entity = hit["id"], hit["entity"]
        assert key in expected, key
        assert "id" not in entity or entity["id"] == key, (key, entity.get("id"))
        actual.append(dict(entity, id=key))
        # Allow float32 rounding without masking a version change at large L2 distances.
        np.testing.assert_allclose(hit["distance"], distances[key], rtol=2e-7, atol=1e-5)
    # Compare ordered scores independently of the returned IDs. Any subset
    # tied at the cutoff is valid, but repeated keys and farther hits are not.
    assert [distances[row["id"]] for row in actual] == nearest
    scores = [hit["distance"] for hit in hits]
    assert scores == sorted(scores), scores
    assert_rows(actual, {row["id"]: expected[row["id"]] for row in actual})


def assert_version(client, name, row, *, visible, fields=("row_token", "color")):
    for field in fields:
        expr = f"id == {json.dumps(row['id'])} and {field} == {json.dumps(row[field])}"
        expected = {row["id"]: row} if visible else {}
        assert_rows(client.query(name, filter=expr, output_fields=["*"]), expected)
        assert_filtered_search(client, name, expr, expected, row["vector"])


def query_window():
    # This fixture creates a regular collection without large_topk. Read the
    # Proxy's local overrides. The projected view omits unset ParamItem defaults.
    config = management_get("/api/v1/_cluster/configs", {}, timeout=10)
    key = "quotaandlimits.limits.maxqueryresultwindow"
    if not isinstance(config, dict) or not config or "error" in config:
        raise ValueError("Proxy configuration unavailable")
    value = config.get(key.replace(".", ""), config.get(key, 16384))
    window = int(str(value).split("[", 1)[0])
    assert window > 0
    return window


def assert_index_coverage(index, field, kind, rows):
    """Check synchronous index creation on a quiescent, flushed collection."""
    assert index and (index["field_name"], index["index_type"]) == (field, kind), index
    assert index["state"] == "Finished", index
    assert index["total_rows"] == index["indexed_rows"] == rows and index["pending_index_rows"] == 0, index


def wait_for_user_pk_coverage(client, name, kind, rows, timeout=180):
    """Finished alone need not include segments flushed after CreateIndex."""
    deadline = time.monotonic() + timeout
    handler, context = client._get_connection(), client._generate_call_context()
    index = None
    while (now := time.monotonic()) < deadline:
        index = call_compaction_rpc(
            handler,
            GrpcHandler.describe_index,
            name,
            "user_pk",
            context=context,
            deadline=min(deadline, now + 10),
        )
        assert index and (index["field_name"], index["index_type"]) == ("id", kind), index
        assert index["state"] != "Failed", f"user_pk build failed: {index}"
        if (
            index["state"] == "Finished"
            and index["total_rows"] == index["indexed_rows"] == rows
            and index["pending_index_rows"] == 0
        ):
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(1, remaining))
    raise AssertionError(f"user_pk did not cover {rows} physical rows: {index}")


def wait_for_lifecycle_indexes(client, name, physical_rows, previous=None):
    """Record the flushed L1s for this fixture with automatic compaction disabled."""
    if expected_pk_policy() != "pk_indexed":
        return None
    segments = [
        s for s in client.list_segments(name, states=[SegmentState.Flushed]) if s.level_name == "L1" and s.num_rows > 0
    ]
    rows = {s.segment_id: s.num_rows for s in segments}
    assert len(rows) == len(segments) and sum(rows.values()) == physical_rows, rows
    collection_id = segments[0].collection_id
    assert all(s.collection_id == collection_id for s in segments)
    if previous is not None:
        original_id, original_rows = previous
        assert collection_id == original_id and original_rows.items() < rows.items(), (previous, rows)
    wait_for_strict_pk_indexes(collection_id, set(rows), timeout=180)
    return collection_id, rows


def assert_lifecycle_indexes_preserved(previous):
    """Do not wait for rebuilds after DropIndex. Check every previously ready segment."""
    if previous is None:
        return
    collection_id, rows = previous
    ready = strict_pk_snapshot(collection_id, set(rows), time.monotonic() + 30, expected_rows=rows)
    assert all(ready.get(sid) is True for sid in rows), f"system PK index lost: expected={rows}, observed={ready}"


def assert_visible(client, name, rows, missing=(), *, affected=(), partition=None):
    """Compare the full logical set and point reads, including negative probes."""
    expected = {r["id"]: r for r in rows}
    assert len(rows) == len(expected)
    assert expected.keys().isdisjoint(missing)
    scope = {"partition_names": [partition]} if partition is not None else {}
    assert client.query(name, filter="", output_fields=["count(*)"], **scope)[0]["count(*)"] == len(rows)
    # Ordinary lifecycle checks only need the public SDK. Reserve Proxy
    # configuration access for the explicit offset + limit boundary test.
    batch_size = 1024
    while True:
        try:
            _check_scan_and_probes(client, name, expected, missing, batch_size, scope)
            break
        except MilvusException as exc:
            if batch_size == 1 or "max query result window" not in str(exc).lower():
                raise
            # A custom Proxy window may reject the limit or iterator page.
            # Restart with a fresh expected set, including after partial reads.
            batch_size //= 2
    probes = list(expected) + sorted(missing)
    sample = list(dict.fromkeys(probes[:3] + sorted(missing)[:3] + list(affected)))
    assert set(sample) <= expected.keys() | set(missing)
    if sample:
        assert_filtered_search(
            client,
            name,
            f"id in {json.dumps(sample)}",
            {k: expected[k] for k in sample if k in expected},
            rows[0]["vector"] if rows else [0.0] * 4,
            **scope,
        )


def _check_scan_and_probes(client, name, expected, missing, batch_size, scope):
    if len(expected) < batch_size:
        assert_rows(client.query(name, filter="", limit=len(expected) + 1, output_fields=["*"], **scope), expected)
    else:
        iterator = client.query_iterator(name, filter="", batch_size=batch_size, output_fields=["*"], **scope)
        try:
            remaining = expected.copy()
            while page := iterator.next():
                assert len(page) <= batch_size
                keys = {row["id"] for row in page}
                assert keys <= remaining.keys(), keys - remaining.keys()
                assert_rows(page, {key: remaining.pop(key) for key in keys})
            assert not remaining, f"missing {len(remaining)} rows"
        finally:
            iterator.close()
    probes = list(expected) + sorted(missing)
    for start in range(0, len(probes), batch_size):
        batch = probes[start : start + batch_size]
        subset = {key: expected[key] for key in batch if key in expected}
        assert_rows(client.get(name, ids=batch, output_fields=["*"], **scope), subset)
        assert_rows(client.query(name, filter=f"id in {json.dumps(batch)}", output_fields=["*"], **scope), subset)
