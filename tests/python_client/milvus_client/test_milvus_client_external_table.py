"""MilvusClient external table tests."""

import io
import json
import math
import os
import random
import re
import tempfile
import time
from urllib.parse import unquote_to_bytes, urlsplit

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from common.common_type import CaseLabel, CheckTasks
from common.external_table_common import (
    BASIC_FORMAT_IDS,
    BASIC_FORMATS,
    FORMAT_NUM_FILES,
    FORMAT_ROWS_PER_FILE,
    FORMAT_TOTAL_ROWS,
    FULL_MATRIX_ARRAY_FIELD,
    FULL_MATRIX_DIM,
    FULL_MATRIX_NB,
    FULL_MATRIX_SCALAR_FIELDS,
    FULL_MATRIX_VECTOR_FIELDS,
    REFRESH_TIMEOUT,
    _build_iceberg_full_matrix_table,
    _float_vectors,
    _full_matrix_arrow_columns,
    _full_matrix_assert_basic,
    _iceberg_full_matrix_assert,
    build_external_source,
    build_external_spec,
    build_full_matrix_schema,
    build_iceberg_full_matrix_schema,
    cleanup_minio_prefix,
    create_full_matrix_indexes,
    create_iceberg_full_matrix_indexes,
    gen_all_null_columns_parquet_bytes,
    gen_all_scalar_parquet_bytes,
    gen_array_parquet_bytes,
    gen_basic_parquet_bytes,
    gen_dtype_mismatch_parquet_bytes,
    gen_full_matrix_parquet_bytes,
    gen_geometry_wkt_parquet_bytes,
    gen_large_parquet_with_row_groups,
    gen_multi_vector_parquet_bytes,
    gen_parquet_bytes,
    gen_parquet_bytes_with_codec,
    gen_timestamptz_parquet_bytes,
    gen_vector_variant_parquet_bytes,
    get_minio_config,
    new_minio_client,
    upload_basic_data,
    upload_parquet,
    write_basic_format_dataset,
    write_vortex_table,
)
from pymilvus import AnnSearchRequest, DataType, Function, FunctionType, RRFRanker
from pymilvus.client.types import LoadState
from pymilvus.exceptions import MilvusException
from pymilvus.grpc_gen import schema_pb2
from tenacity import Retrying, retry_if_result, stop_after_delay, wait_fixed
from utils.util_log import test_log as log

REFRESH_POLL_INTERVAL_SECONDS = 2

ALLOWED_EXTERNAL_SOURCE_SCHEMES = (pytest.param("minio", id="minio"),)
_PLACEHOLDER_SRC = "s3://localhost:9000/milvus-bucket/placeholder/"
_PLACEHOLDER_SPEC = build_external_spec()
_PLACEHOLDER_NEW_SOURCE = "minio://localhost:9000/milvus-bucket/new/"
_PLACEHOLDER_NEW_SPEC = build_external_spec()
# Lance and Vortex writers cannot encode Arrow Map; use paired lists there.
_EXTERNAL_SPARSE_LAYOUTS = [
    pytest.param("parquet", "map", id="parquet-map"),
    pytest.param("parquet", "struct", id="parquet-struct"),
    pytest.param("lance-table", "struct", id="lance-struct"),
    pytest.param("vortex", "struct", id="vortex-struct"),
]
_EXTERNAL_SPARSE_INVALID_LAYOUTS = _EXTERNAL_SPARSE_LAYOUTS + [
    pytest.param(fmt, "binary", id=f"{fmt}-binary") for fmt in ("parquet", "lance-table", "vortex")
]
_EXTERNAL_ADD_FIELD_UNSUPPORTED_PUBLIC_TYPES = {
    DataType.STRING: {"max_length": 64},
    DataType.STRUCT: {},
}
_EXTERNAL_ADD_FIELD_PROTO_ONLY_UNSUPPORTED_TYPES = {
    "Mol": 27,
    "Date": 28,
    "Time": 29,
    "Decimal": 30,
}
_EXTERNAL_ADD_FIELD_INTERNAL_TYPES = {
    DataType.NONE,
    DataType._ARRAY_OF_VECTOR,
    DataType._ARRAY_OF_STRUCT,
}
_EXTERNAL_ADD_FIELD_SDK_ONLY_INTERNAL_TYPES = {
    DataType.UNKNOWN,
}


def _supported_external_add_field_data_types():
    supported = {dtype for _name, dtype, _arrow, _extra, _value_fn in FULL_MATRIX_SCALAR_FIELDS}
    supported.add(DataType.SPARSE_FLOAT_VECTOR)
    supported.add(DataType.ARRAY)
    supported.add(DataType.GEOMETRY)
    supported.update(dtype for _name, dtype, _dim, _idx, _metric, _params in FULL_MATRIX_VECTOR_FIELDS)
    return supported


def _proto_data_type_values():
    return {value.name: value.number for value in schema_pb2.DataType.DESCRIPTOR.values}


def _assert_external_add_field_dtype_matrix_current():
    supported_numbers = {int(dtype) for dtype in _supported_external_add_field_data_types()}
    unsupported_numbers = {int(dtype) for dtype in _EXTERNAL_ADD_FIELD_UNSUPPORTED_PUBLIC_TYPES}
    internal_numbers = {int(dtype) for dtype in _EXTERNAL_ADD_FIELD_INTERNAL_TYPES}
    proto_only_numbers = set(_EXTERNAL_ADD_FIELD_PROTO_ONLY_UNSUPPORTED_TYPES.values())
    sdk_only_numbers = {int(dtype) for dtype in _EXTERNAL_ADD_FIELD_SDK_ONLY_INTERNAL_TYPES}
    proto_values = _proto_data_type_values()
    sdk_numbers = {int(dtype) for dtype in DataType}

    categories = {
        "supported": supported_numbers,
        "unsupported public": unsupported_numbers,
        "internal": internal_numbers,
        "proto only": proto_only_numbers,
        "SDK only": sdk_only_numbers,
    }
    classified = {}
    for category, numbers in categories.items():
        for number in numbers:
            assert number not in classified, (
                f"DataType {number} is classified as both {classified.get(number)} and {category}"
            )
            classified[number] = category

    expected_proto_numbers = supported_numbers | unsupported_numbers | internal_numbers | proto_only_numbers
    expected_sdk_numbers = supported_numbers | unsupported_numbers | internal_numbers | sdk_only_numbers
    assert set(proto_values.values()) == expected_proto_numbers, (
        "external add-field proto DataType matrix is stale; "
        f"unclassified={set(proto_values.values()) - expected_proto_numbers}, "
        f"obsolete={expected_proto_numbers - set(proto_values.values())}, proto={proto_values}"
    )
    assert sdk_numbers == expected_sdk_numbers, (
        "external add-field SDK DataType matrix is stale; "
        f"unclassified={sdk_numbers - expected_sdk_numbers}, "
        f"obsolete={expected_sdk_numbers - sdk_numbers}"
    )
    mismatched_proto_only = {
        name: (number, proto_values.get(name))
        for name, number in _EXTERNAL_ADD_FIELD_PROTO_ONLY_UNSUPPORTED_TYPES.items()
        if proto_values.get(name) != number
    }
    assert not mismatched_proto_only, f"proto-only DataType names or values changed: {mismatched_proto_only}"


def assert_external_spec_persisted(actual_spec, expected_spec, context):
    actual = json.loads(actual_spec or "{}")
    expected = json.loads(expected_spec or "{}")
    assert actual.get("format") == expected.get("format"), f"{context}: format mismatch: {actual}"

    actual_extfs = actual.get("extfs") or {}
    expected_extfs = expected.get("extfs") or {}
    for key in ("cloud_provider", "region", "use_ssl"):
        assert actual_extfs.get(key) == expected_extfs.get(key), f"{context}: extfs.{key} mismatch: {actual_extfs}"

    for key in ("access_key_id", "access_key_value"):
        value = actual_extfs.get(key)
        assert value, f"{context}: extfs.{key} missing: {actual_extfs}"
        assert value == "***" or value == expected_extfs.get(key), f"{context}: extfs.{key} mismatch: {actual_extfs}"


def _build_basic_schema(self, client, ext_path, dim=ct.default_dim, ext_spec=None):
    schema = self.create_schema(client, external_source=ext_path, external_spec=ext_spec or build_external_spec())[0]
    self.add_field(schema, "id", DataType.INT64, external_field="id")
    self.add_field(schema, "value", DataType.FLOAT, external_field="value")
    self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=dim, external_field="embedding")
    return schema


def _write_external_sparse_dataset(fmt, minio_client, cfg, ext_key, table):
    """Persist the same sparse table in real source files, including file boundaries."""
    if fmt == "parquet":
        buf = io.BytesIO()
        pq.write_table(table, buf, row_group_size=7)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", buf.getvalue())
    elif fmt == "lance-table":
        import lance

        with tempfile.TemporaryDirectory(prefix="ext_sparse_lance_") as tmpdir:
            local_path = os.path.join(tmpdir, "dataset.lance")
            for start in range(0, table.num_rows, 7):
                lance.write_dataset(
                    table.slice(start, 7),
                    local_path,
                    mode="create" if start == 0 else "append",
                    # Lance 2.0 loses top-level Struct validity on round trip.
                    data_storage_version="2.1",
                )
            assert lance.dataset(local_path).to_table().equals(table), "Lance source round trip changed sparse data"
            for root, _dirs, files in os.walk(local_path):
                for name in files:
                    absolute = os.path.join(root, name)
                    relative = os.path.relpath(absolute, local_path)
                    minio_client.fput_object(cfg["bucket"], f"{ext_key}/{relative}", absolute)
    elif fmt == "vortex":
        for start in range(0, table.num_rows, 7):
            write_vortex_table(
                minio_client,
                cfg["bucket"],
                f"{ext_key}/part_{start:03d}.vortex",
                table.slice(start, 7),
            )
    else:
        raise AssertionError(f"unsupported sparse source format: {fmt}")


def _assert_basic_format_rows(self, client, coll, fmt, batches, dim=ct.default_dim):
    total = sum(num_rows for _start_id, num_rows in batches)
    assert self.query_count(client, coll) == total
    for start_id, num_rows in batches:
        if num_rows == 0:
            continue
        rows = self.query(client, coll, filter=f"id == {start_id}", output_fields=["id", "value", "embedding"])[0]
        assert len(rows) == 1, f"[{fmt}] row id={start_id} missing"
        assert abs(rows[0]["value"] - start_id * 1.5) < 1e-3
        vec = rows[0]["embedding"]
        assert len(vec) == dim
        for j, v in enumerate(vec):
            expected = float(start_id) * 0.1 + j
            assert abs(v - expected) < 1e-2, f"[{fmt}] vec[{j}] for id={start_id} = {v}"


def _new_float_vectors(ids, dim):
    return np.array(
        [[float(i) * 0.2 + d for d in range(dim)] for i in ids],
        dtype=np.float32,
    )


def _ten_percent_null_ids(num_rows, protected_ids=()):
    target = max(1, num_rows // 10)
    protected = set(protected_ids)
    preferred = [42] if 0 <= 42 < num_rows and 42 not in protected else []
    candidates = preferred + [
        row_id for row_id in range(num_rows) if row_id not in protected and row_id not in preferred
    ]
    null_ids = set(candidates[:target])
    assert len(null_ids) == target, f"failed to generate {target} null ids from {num_rows} rows"
    return null_ids


def gen_add_field_parquet_bytes(
    num_rows,
    start_id,
    dim=ct.default_dim,
    include_score=True,
    include_new_embedding=True,
    new_embedding_dim=None,
    score_array=None,
    new_embedding_null_ids=None,
):
    """Generate parquet for external add-field schema evolution tests."""
    ids = list(range(start_id, start_id + num_rows))
    columns = {
        "id": pa.array(ids, type=pa.int64()),
        "value": pa.array([float(i) * 1.5 for i in ids], type=pa.float32()),
        "embedding": pa.FixedSizeListArray.from_arrays(_float_vectors(ids, dim).flatten(), list_size=dim),
    }
    if include_score:
        columns["score"] = (
            score_array if score_array is not None else pa.array([float(i) * 0.01 for i in ids], type=pa.float64())
        )
    if include_new_embedding:
        ext_dim = new_embedding_dim or dim
        new_vectors = _new_float_vectors(ids, ext_dim)
        if new_embedding_null_ids:
            null_ids = set(new_embedding_null_ids)
            columns["new_embedding"] = pa.array(
                [None if row_id in null_ids else new_vectors[idx].tolist() for idx, row_id in enumerate(ids)],
                type=pa.list_(pa.float32()),
            )
        else:
            columns["new_embedding"] = pa.FixedSizeListArray.from_arrays(
                new_vectors.flatten(),
                list_size=ext_dim,
            )

    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf, compression="snappy")
    return buf.getvalue()


def gen_add_scalar_core_types_parquet_bytes(num_rows, start_id, dim=ct.default_dim):
    ids = list(range(start_id, start_id + num_rows))
    columns = {
        "id": pa.array(ids, type=pa.int64()),
        "value": pa.array([float(i) * 1.5 for i in ids], type=pa.float32()),
        "embedding": pa.FixedSizeListArray.from_arrays(_float_vectors(ids, dim).flatten(), list_size=dim),
        "score_float": pa.array([float(i) * 0.25 for i in ids], type=pa.float32()),
        "score_i64": pa.array([i * 10 for i in ids], type=pa.int64()),
        "tag": pa.array([f"tag_{i % 5}" for i in ids], type=pa.string()),
        "text_body": pa.array([f"external text body {i}" for i in ids], type=pa.string()),
    }
    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf, compression="snappy")
    return buf.getvalue()


def gen_add_function_field_parquet_bytes(num_rows, start_id, dim=ct.default_dim):
    ids = list(range(start_id, start_id + num_rows))
    columns = {
        "id": pa.array(ids, type=pa.int64()),
        "text": pa.array([f"external document {i}" for i in ids], type=pa.string()),
        "embedding": pa.FixedSizeListArray.from_arrays(_float_vectors(ids, dim).flatten(), list_size=dim),
    }

    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf, compression="snappy")
    return buf.getvalue()


def gen_text_embedding_function_parquet_bytes(num_rows, start_id, phrases):
    ids = list(range(start_id, start_id + num_rows))
    columns = {
        "id": pa.array(ids, type=pa.int64()),
        "doc": pa.array([phrases[i % len(phrases)] for i in ids], type=pa.string()),
    }

    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf, compression="snappy")
    return buf.getvalue()


def gen_add_all_supported_fields_parquet_bytes(num_rows, start_id):
    """Generate parquet where every non-primary field can be added later."""
    columns = _full_matrix_arrow_columns(num_rows, start_id)
    ids = list(range(start_id, start_id + num_rows))
    columns["base_embedding"] = pa.FixedSizeListArray.from_arrays(
        _float_vectors(ids, FULL_MATRIX_DIM).flatten(),
        list_size=FULL_MATRIX_DIM,
    )
    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf, compression="snappy")
    return buf.getvalue()


def _assert_score_rows(rows, expected_ids):
    assert len(rows) == len(expected_ids), f"expected ids {expected_ids}, got {rows}"
    actual = {r["id"]: r["score"] for r in rows}
    assert set(actual) == set(expected_ids), f"expected ids {expected_ids}, got {actual}"
    for row_id in expected_ids:
        assert abs(actual[row_id] - row_id * 0.01) < 1e-6, f"id={row_id}, score={actual[row_id]}"


def _assert_l2_topk(hits, expected_ids):
    assert len(hits) == len(expected_ids), f"expected topK ids {expected_ids}, got {hits}"
    actual_ids = [hit["id"] for hit in hits]
    assert actual_ids == expected_ids, f"expected topK ids {expected_ids}, got {actual_ids}"
    distances = [hit["distance"] for hit in hits]
    assert distances == sorted(distances), f"L2 distances should be ascending, got {distances}"


def _assert_external_failure_reason(reason, reason_terms, context):
    reason = reason or ""
    assert reason, f"{context} failed without a reason"
    if reason_terms:
        lowered = reason.lower()
        assert any(term.lower() in lowered for term in reason_terms), (
            f"{context} reason {reason!r} did not contain any of {reason_terms}"
        )


# ============================================================
# Fixtures
# ============================================================


@pytest.fixture(scope="module")
def minio_env(request):
    """Shared MinIO client + config for the module."""
    cfg = get_minio_config(
        minio_host=request.config.getoption("--minio_host"),
        minio_bucket=request.config.getoption("--minio_bucket"),
    )
    mc = new_minio_client(cfg)
    assert mc.bucket_exists(cfg["bucket"]), f"MinIO bucket {cfg['bucket']} not accessible at {cfg['address']}"
    return mc, cfg


@pytest.fixture(scope="function")
def external_prefix(minio_env, request):
    """Per-test MinIO prefix bundled with the resolved external_source URL."""
    mc, cfg = minio_env
    # Sanitize node.name aggressively — parametrize IDs can contain chars MinIO or
    # Milvus's S3 URI parser rejects. Keep only [A-Za-z0-9_-].
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", request.node.name)
    key = f"external-e2e-core/{safe}-{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
    yield {"key": key, "url": build_external_source(cfg, key)}
    cleanup_minio_prefix(mc, cfg["bucket"], f"{key}/")


class ExternalTableTestBase(TestMilvusClientV2Base):
    """Shared base for external table MilvusClient wrapper tests."""

    def query_count(self, client, collection_name):
        res = self.query(client, collection_name, filter="", output_fields=["count(*)"])[0]
        return res[0]["count(*)"]

    def wait_until(self, probe, is_done, timeout, description, interval=REFRESH_POLL_INTERVAL_SECONDS):
        last = None

        def _probe_once():
            nonlocal last
            last = probe()
            return is_done(last)

        completed = Retrying(
            stop=stop_after_delay(timeout),
            wait=wait_fixed(interval),
            retry=retry_if_result(lambda done: not done),
            retry_error_callback=lambda _retry_state: False,
        )(_probe_once)
        assert completed, f"{description} did not finish in {timeout}s, last={last}"
        return last

    def wait_refresh_progress(
        self,
        client,
        job_id,
        timeout=REFRESH_TIMEOUT,
        terminal_states=("RefreshCompleted", "RefreshFailed"),
        return_on_reason=False,
    ):
        return self.wait_until(
            lambda: self.get_refresh_external_collection_progress(client, job_id=job_id)[0],
            lambda progress: progress.state in terminal_states or (return_on_reason and bool(progress.reason)),
            timeout=timeout,
            description=f"refresh job {job_id}",
        )

    def refresh_and_wait(
        self,
        client,
        collection_name,
        timeout=REFRESH_TIMEOUT,
        external_source=None,
        external_spec=None,
    ):
        kwargs = {"collection_name": collection_name}
        if external_source is not None:
            kwargs["external_source"] = external_source
        if external_spec is not None:
            kwargs["external_spec"] = external_spec

        job_id = self.refresh_external_collection(client, **kwargs)[0]
        progress = self.wait_refresh_progress(client, job_id, timeout=timeout)
        assert progress.state != "RefreshFailed", f"refresh failed: job_id={job_id}, reason={progress.reason}"
        assert progress.state == "RefreshCompleted", f"refresh job {job_id} ended in {progress.state}"
        return job_id

    def refresh_and_poll_terminal(
        self,
        client,
        collection_name,
        timeout=60,
        external_source=None,
        external_spec=None,
        return_on_reason=False,
    ):
        kwargs = {"collection_name": collection_name}
        if external_source is not None:
            kwargs["external_source"] = external_source
        if external_spec is not None:
            kwargs["external_spec"] = external_spec

        job_id = self.refresh_external_collection(client, **kwargs)[0]
        progress = self.wait_refresh_progress(
            client,
            job_id,
            timeout=timeout,
            return_on_reason=return_on_reason,
        )
        return job_id, progress

    def refresh_and_expect_failed(
        self,
        client,
        collection_name,
        timeout=60,
        external_source=None,
        external_spec=None,
        reason_terms=(),
    ):
        job_id, progress = self.refresh_and_poll_terminal(
            client,
            collection_name,
            timeout=timeout,
            external_source=external_source,
            external_spec=external_spec,
        )
        assert progress.state == "RefreshFailed", f"expected RefreshFailed for job {job_id}, got {progress.state}"
        reason = (progress.reason or "").lower()
        assert reason, f"refresh job {job_id} failed without a reason"
        if reason_terms:
            assert any(term.lower() in reason for term in reason_terms), (
                f"refresh job {job_id} reason {progress.reason!r} did not contain any of {reason_terms}"
            )
        return job_id, progress

    def refresh_or_later_must_fail(
        self,
        client,
        collection_name,
        later_operation,
        timeout=60,
        external_source=None,
        external_spec=None,
        reason_terms=(),
    ):
        job_id, progress = self.refresh_and_poll_terminal(
            client,
            collection_name,
            timeout=timeout,
            external_source=external_source,
            external_spec=external_spec,
            return_on_reason=True,
        )
        if progress.state == "RefreshFailed" or progress.reason:
            _assert_external_failure_reason(progress.reason, reason_terms, f"refresh job {job_id}")
            return job_id, progress

        assert progress.state == "RefreshCompleted", f"refresh job {job_id} ended in {progress.state}"
        with pytest.raises(Exception) as exc_info:
            later_operation()
        _assert_external_failure_reason(str(exc_info.value), reason_terms, "post-refresh operation")
        return job_id, progress

    def add_vector_index(
        self, client, collection_name, vec_field="embedding", index_type="AUTOINDEX", metric_type="L2", **extra
    ):
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name=vec_field,
            index_type=index_type,
            metric_type=metric_type,
            **extra,
        )
        self.create_index(client, collection_name, index_params)

    def index_and_load(self, client, collection_name, vec_field="embedding", metric_type="L2"):
        self.add_vector_index(client, collection_name, vec_field=vec_field, metric_type=metric_type)
        self.load_collection(client, collection_name)

    # Basic parquet collection lifecycle helpers. These intentionally cover
    # only the common happy path; specialized cases keep their setup inline.
    def create_basic_external_collection(self, client, collection_name, external_source, ext_spec=None):
        schema = _build_basic_schema(self, client, external_source, ext_spec=ext_spec)
        self.create_collection(client, collection_name=collection_name, schema=schema)
        return schema

    def prepare_refreshed_basic_collection(
        self,
        client,
        minio_env,
        external_prefix,
        num_rows=ct.default_nb,
        start_id=0,
        filename="data.parquet",
        collection_name=None,
        ext_spec=None,
    ):
        external_source = external_prefix["url"]
        minio_client, cfg = minio_env
        coll = collection_name or cf.gen_collection_name_by_testcase_name()
        upload_basic_data(
            minio_client,
            cfg,
            external_prefix["key"],
            num_rows=num_rows,
            start_id=start_id,
            filename=filename,
        )
        self.create_basic_external_collection(client, coll, external_source, ext_spec=ext_spec)
        self.refresh_and_wait(client, coll)
        return coll

    def prepare_indexed_basic_collection(self, client, minio_env, external_prefix, **kwargs):
        index_type = kwargs.pop("index_type", "AUTOINDEX")
        metric_type = kwargs.pop("metric_type", "L2")
        vector_index_params = kwargs.pop("index_params", None)
        coll = self.prepare_refreshed_basic_collection(
            client,
            minio_env,
            external_prefix,
            **kwargs,
        )
        self.add_vector_index(
            client,
            coll,
            "embedding",
            index_type=index_type,
            metric_type=metric_type,
            **({"params": vector_index_params} if vector_index_params else {}),
        )
        return coll

    def prepare_loaded_basic_collection(self, client, minio_env, external_prefix, **kwargs):
        metric_type = kwargs.pop("metric_type", "L2")
        coll = self.prepare_refreshed_basic_collection(
            client,
            minio_env,
            external_prefix,
            **kwargs,
        )
        self.index_and_load(client, coll, metric_type=metric_type)
        return coll


# ============================================================
# 1. Schema + Lifecycle
# ============================================================


class TestMilvusClientExternalTableSchema(ExternalTableTestBase):
    """Collection creation, describe, list, drop and schema validation."""

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_create_describe_list_drop(self, external_prefix):
        """
        target: test MilvusClient external table create describe list drop
        method: Create an external collection, verify describe/list, then drop
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url = external_prefix["url"]

        self.create_basic_external_collection(client, coll, ext_url)
        assert self.has_collection(client, coll)[0], "collection should exist after create"

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == ext_url
        assert json.loads(info.get("external_spec", "{}")).get("format") == "parquet"

        field_names = [f["name"] for f in info["fields"]]
        assert "__virtual_pk__" in field_names, "virtual PK should be injected"
        for required in ("id", "value", "embedding"):
            assert required in field_names, f"{required} missing from {field_names}"

        vpk = next(f for f in info["fields"] if f["name"] == "__virtual_pk__")
        assert vpk["is_primary"] is True
        assert vpk["auto_id"] is True

        value_f = next(f for f in info["fields"] if f["name"] == "value")
        assert value_f.get("external_field") == "value"

        assert (
            coll
            in self.list_collections(
                client,
            )[0]
        )

        self.drop_collection(client, coll)
        assert not self.has_collection(client, coll)[0], "collection should be gone after drop"

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "case_name,schema_kwargs,fields,err_hint,err_stage",
        [
            (
                "user_primary_key",
                {},
                [
                    ("pk", DataType.INT64, {"is_primary": True, "external_field": "pk"}),
                    ("vec", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "vec"}),
                ],
                "primary key",
                "create_collection",
            ),
            (
                "auto_id_on_user_field",
                {},
                [
                    ("id", DataType.INT64, {"auto_id": True, "external_field": "id"}),
                    ("vec", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "vec"}),
                ],
                "auto_id",
                "add_field",
            ),
            (
                "dynamic_field_enabled",
                {"enable_dynamic_field": True},
                [
                    ("id", DataType.INT64, {"external_field": "id"}),
                    ("vec", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "vec"}),
                ],
                "dynamic field",
                "create_collection",
            ),
            (
                "partition_key",
                {},
                [
                    (
                        "cat",
                        DataType.VARCHAR,
                        {"max_length": 64, "is_partition_key": True, "external_field": "cat"},
                    ),
                    ("vec", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "vec"}),
                ],
                "partition key",
                "create_collection",
            ),
            (
                "missing_external_field",
                {},
                [
                    ("plain_field", DataType.INT64, {}),
                    ("vec", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "vec"}),
                ],
                "external_field",
                "create_collection",
            ),
            (
                "duplicate_external_field",
                {},
                [
                    ("id", DataType.INT64, {"external_field": "same_col"}),
                    ("value", DataType.FLOAT, {"external_field": "same_col"}),
                    ("embedding", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "external_field": "embedding"}),
                ],
                "external_field",
                "create_collection",
            ),
        ],
        ids=[
            "user_primary_key",
            "auto_id_on_user_field",
            "dynamic_field_enabled",
            "partition_key",
            "missing_external_field",
            "duplicate_external_field",
        ],
    )
    def test_milvus_client_external_table_schema_reject_invalid_definition(
        self, case_name, schema_kwargs, fields, err_hint, err_stage
    ):
        """
        target: test MilvusClient external table schema reject invalid definition
        method: Forbidden or invalid external schema shapes must be rejected while building or creating schema
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()

        schema = self.create_schema(
            client,
            external_source=_PLACEHOLDER_SRC,
            external_spec=_PLACEHOLDER_SPEC,
            **schema_kwargs,
        )[0]
        if err_stage == "add_field":
            field_name, dtype, field_kwargs = fields[0]
            self.add_field(
                schema,
                field_name,
                dtype,
                check_task=CheckTasks.err_res,
                check_items={ct.err_code: 1, ct.err_msg: err_hint},
                **field_kwargs,
            )
            log.info(f"[{case_name}] correctly rejected by add_field with {err_hint!r}")
            return
        for field_name, dtype, field_kwargs in fields:
            self.add_field(schema, field_name, dtype, **field_kwargs)
        self.create_collection(
            client,
            collection_name=coll,
            schema=schema,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: err_hint},
        )
        log.info(f"[{case_name}] correctly rejected with {err_hint!r}")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("scheme", ALLOWED_EXTERNAL_SOURCE_SCHEMES)
    def test_milvus_client_external_table_external_source_allowed_schemes(self, scheme, minio_env):
        """
        target: test MilvusClient external table external source allowed schemes
        method: The CI allowlist keeps MinIO as the only external source provider at create time
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        _minio_client, cfg = minio_env
        source = f"{scheme}://{cfg['address']}/{cfg['bucket']}/prefix/"
        schema = self.create_schema(
            client,
            external_source=source,
            external_spec=build_external_spec(cfg=cfg, cloud_provider=scheme),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        assert self.has_collection(client, coll)[0]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "case_name,source",
        [
            ("relative_path_no_scheme", "my-data/parquet/"),
            ("http", "http://169.254.169.254/metadata"),
            ("ftp", "ftp://example.com/data"),
            ("unknown", "xyz://bucket/prefix"),
            ("file", "file:///tmp/data"),
            ("userinfo", "s3://ak:sk@bucket/prefix"),
        ],
        ids=["relative_path_no_scheme", "http", "ftp", "unknown", "file", "userinfo"],
    )
    def test_milvus_client_external_table_external_source_rejected(self, case_name, source):
        """
        target: test MilvusClient external table external source rejected
        method: Invalid source forms and schemes outside the allowlist must be rejected
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(
            client,
            external_source=source,
            external_spec=_PLACEHOLDER_SPEC,
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="vec")
        self.create_collection(
            client,
            collection_name=coll,
            schema=schema,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "external_source"},
        )
        log.info(f"[{case_name}] {source} correctly rejected for external_source")

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_user_fields_force_nullable(self):
        """
        target: test MilvusClient external table user fields force nullable
        method: User fields are server-side normalized to nullable=True; the virtual PK is exempt and remains the primary key
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(
            client,
            external_source=_PLACEHOLDER_SRC,
            external_spec=_PLACEHOLDER_SPEC,
        )[0]
        # Intentionally do NOT pass nullable on any user field.
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "v", DataType.VARCHAR, max_length=64, external_field="v")
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        info = self.describe_collection(client, coll)[0]
        by_name = {f["name"]: f for f in info["fields"]}
        for field in ("id", "v", "vec"):
            assert by_name[field].get("nullable") is True, (
                f"user field '{field}' should be force-nullable, got {by_name[field]}"
            )
        assert by_name["vec"].get("type") == DataType.FLOAT_VECTOR, f"vec field should exist, got {by_name['vec']}"
        vpk = by_name.get("__virtual_pk__")
        assert vpk is not None and vpk.get("is_primary") is True, "__virtual_pk__ should still be the primary key"

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "properties",
        [
            {"collection.external_source": _PLACEHOLDER_NEW_SOURCE},
            {"collection.external_spec": _PLACEHOLDER_NEW_SPEC},
            {
                "collection.external_source": _PLACEHOLDER_NEW_SOURCE,
                "collection.external_spec": _PLACEHOLDER_NEW_SPEC,
            },
        ],
        ids=["source_only", "spec_only", "source_and_spec"],
    )
    def test_milvus_client_external_table_alter_collection_external_source_via_property_rejected(
        self, properties, minio_env
    ):
        """
        target: test MilvusClient external table alter collection external source via property rejected
        method: verify alter collection external source via property rejected
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        _minio_client, cfg = minio_env
        schema = self.create_schema(
            client,
            external_source=build_external_source(cfg, "old"),
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        before = self.describe_collection(client, coll)[0]
        self.alter_collection_properties(
            client,
            collection_name=coll,
            properties=properties,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "external"},
        )
        after = self.describe_collection(client, coll)[0]
        assert after.get("external_source") == before.get("external_source")
        assert after.get("external_spec") == before.get("external_spec")
        log.info("alter via property correctly rejected")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "fields",
        [
            [("__virtual_pk__", DataType.INT64, {"is_primary": True, "auto_id": False})],
            [
                ("id", DataType.INT64, {"is_primary": True, "auto_id": False}),
                ("__virtual_pk__", DataType.INT64, {}),
            ],
            [
                (
                    "__virtual_pk__",
                    DataType.VARCHAR,
                    {
                        "is_primary": True,
                        "auto_id": False,
                        "max_length": 64,
                    },
                )
            ],
        ],
        ids=["as_int64_pk", "as_scalar", "as_varchar_pk"],
    )
    def test_milvus_client_external_table_regular_collection_rejects_virtual_pk_reserved_name(self, fields):
        """
        target: test MilvusClient external table regular collection rejects virtual pk reserved name (milvus#49314)
        method: milvus#49314: __virtual_pk__ is reserved even outside external collections
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(
            client,
        )[0]
        for name, dtype, kwargs in fields:
            self.add_field(schema, name, dtype, **kwargs)
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim)

        self.create_collection(
            client,
            collection_name=coll,
            schema=schema,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "__virtual_pk__"},
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"external_source": _PLACEHOLDER_SRC},
            {"external_spec": _PLACEHOLDER_SPEC},
        ],
        ids=["source_only", "spec_only"],
    )
    def test_milvus_client_external_table_refresh_override_requires_source_spec_pair(self, kwargs, external_prefix):
        """
        target: test MilvusClient external table refresh override requires source spec pair (#49335, milvus#49230)
        method: milvus#49230/#49335: refresh override source/spec must be atomic
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = _build_basic_schema(self, client, external_prefix["url"])
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_external_collection(
            client,
            collection_name=coll,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "both provided or both omitted"},
            **kwargs,
        )


# ============================================================
# 2. Data Types (Scalar + Vector)
# ============================================================


class TestMilvusClientExternalTableDataTypes(ExternalTableTestBase):
    """E2E coverage for every supported scalar and vector data type."""

    # ---- Scalar types ------------------------------------------------

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "type_name,dtype,extra,arrow_type,value_fn",
        [
            ("bool", DataType.BOOL, {}, pa.bool_(), lambda i: i % 2 == 0),
            ("int8", DataType.INT8, {}, pa.int8(), lambda i: i % 100),
            ("int16", DataType.INT16, {}, pa.int16(), lambda i: i * 3),
            ("int32", DataType.INT32, {}, pa.int32(), lambda i: i * 7),
            ("int64", DataType.INT64, {}, pa.int64(), lambda i: i * 1000),
            ("float", DataType.FLOAT, {}, pa.float32(), lambda i: float(i) * 1.5),
            ("double", DataType.DOUBLE, {}, pa.float64(), lambda i: float(i) * 2.5),
            ("varchar", DataType.VARCHAR, {"max_length": 64}, pa.string(), lambda i: f"s_{i:05d}"),
            ("text_body", DataType.TEXT, {}, pa.string(), lambda i: f"text body document {i}"),
            ("json", DataType.JSON, {}, pa.string(), lambda i: json.dumps({"k": i, "g": i % 3})),
        ],
        ids=["bool", "int8", "int16", "int32", "int64", "float", "double", "varchar", "text", "json"],
    )
    def test_milvus_client_external_table_scalar_type_e2e(
        self, type_name, dtype, extra, arrow_type, value_fn, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table scalar type e2e
        method: End-to-end per supported scalar type
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        scalar_name = f"f_{type_name}"
        data = gen_parquet_bytes(ct.default_nb, 0, scalar_name, arrow_type, value_fn)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", data)

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, scalar_name, dtype, external_field=scalar_name, **extra)
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        count = self.query_count(client, coll)
        assert count == ct.default_nb, f"[{type_name}] expected {ct.default_nb} rows, got {count}"

        res = self.query(client, coll, filter="id == 0", output_fields=["id", scalar_name])[0]
        assert len(res) == 1
        assert res[0]["id"] == 0
        expected_value = value_fn(0)
        if type_name == "json":
            if isinstance(res[0][scalar_name], dict):
                actual_json = res[0][scalar_name]
            else:
                actual_json = json.loads(res[0][scalar_name])
            assert actual_json == json.loads(expected_value)
        else:
            assert res[0][scalar_name] == expected_value
        log.info(f"[{type_name}] id=0 -> {res[0]}")

        vectors = _float_vectors([0], ct.default_dim).tolist()
        search_res = self.search(
            client,
            coll,
            data=vectors,
            limit=5,
            anns_field="embedding",
            output_fields=["id", scalar_name],
        )[0]
        assert len(search_res) == 1 and len(search_res[0]) > 0

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "elem_name,elem_dtype,elem_arrow,elem_extra,value_fn",
        [
            ("int64", DataType.INT64, pa.int64(), {"max_capacity": 8}, lambda i: [i, i + 1, i + 2]),
            (
                "varchar",
                DataType.VARCHAR,
                pa.string(),
                {"max_capacity": 8, "max_length": 32},
                lambda i: [f"a_{i}", f"b_{i}"],
            ),
        ],
        ids=["int64", "varchar"],
    )
    def test_milvus_client_external_table_array_type_e2e(
        self, elem_name, elem_dtype, elem_arrow, elem_extra, value_fn, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table array type e2e
        method: Array-of-<elem> field: upload, refresh, load, and query the array values
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        arr_field = f"arr_{elem_name}"

        data = gen_array_parquet_bytes(ct.default_nb, 0, arr_field, elem_arrow, value_fn)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", data)

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(
            schema, arr_field, DataType.ARRAY, element_type=elem_dtype, external_field=arr_field, **elem_extra
        )
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")

        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == ct.default_nb

        rows = self.query(client, coll, filter="id == 5", output_fields=["id", arr_field])[0]
        assert len(rows) == 1
        expected = value_fn(5)
        assert rows[0][arr_field] == expected, f"got {rows[0][arr_field]}, expected {expected}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_all_scalar_types_in_one_collection(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table all scalar types in one collection
        method: Single collection with every scalar type + one FloatVector; cross-field filters and queries work correctly
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        nb = 100
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_all_scalar_parquet_bytes(nb, 0),
        )

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "val_bool", DataType.BOOL, external_field="val_bool")
        self.add_field(schema, "val_int8", DataType.INT8, external_field="val_int8")
        self.add_field(schema, "val_int16", DataType.INT16, external_field="val_int16")
        self.add_field(schema, "val_int32", DataType.INT32, external_field="val_int32")
        self.add_field(schema, "val_int64", DataType.INT64, external_field="val_int64")
        self.add_field(schema, "val_float", DataType.FLOAT, external_field="val_float")
        self.add_field(schema, "val_double", DataType.DOUBLE, external_field="val_double")
        self.add_field(schema, "val_varchar", DataType.VARCHAR, max_length=64, external_field="val_varchar")
        self.add_field(schema, "val_json", DataType.JSON, external_field="val_json")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        # bool filter: even ids → 50
        b = self.query(client, coll, filter="val_bool == true", output_fields=["id"])[0]
        assert len(b) == 50
        # int8 range: < 10 → 10
        i8 = self.query(client, coll, filter="val_int8 < 10", output_fields=["id"])[0]
        assert len(i8) == 10
        # varchar like: first 10 match s_0000x pattern (x = 0..9) → 10
        s = self.query(client, coll, filter='val_varchar like "s_0000%"', output_fields=["id"])[0]
        assert len(s) == 10

        # Verify specific row values for id=42
        row42 = self.query(
            client,
            coll,
            filter="id == 42",
            output_fields=[
                "id",
                "val_bool",
                "val_int8",
                "val_int16",
                "val_int32",
                "val_int64",
                "val_float",
                "val_double",
                "val_varchar",
                "val_json",
            ],
        )[0]
        assert len(row42) == 1
        r = row42[0]
        assert r["val_bool"] is True
        assert r["val_int8"] == 42
        assert r["val_int16"] == 42 * 3
        assert r["val_int32"] == 42 * 7
        assert r["val_int64"] == 42 * 1000
        assert abs(r["val_float"] - 63.0) < 0.01
        assert abs(r["val_double"] - 105.0) < 0.01
        assert r["val_varchar"] == "s_00042"
        parsed = r["val_json"] if isinstance(r["val_json"], dict) else json.loads(r["val_json"])
        assert parsed["k"] == 42

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_geometry_wkt_parquet_round_trip(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table geometry wkt parquet round trip (milvus#48627)
        method: milvus#48627: WKT-backed Geometry columns query back as geometry text
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_geometry_wkt_parquet_bytes(50, 0),
        )
        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "geo", DataType.GEOMETRY, external_field="geo")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        rows = self.query(
            client,
            coll,
            filter="id == 7",
            output_fields=["id", "geo"],
        )[0]
        assert len(rows) == 1
        assert rows[0]["id"] == 7
        assert "POINT" in str(rows[0]["geo"]).upper(), rows[0]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "case_name,milvus_dtype,field_kwargs,arrow_builder,include_embedding,known_acceptance",
        [
            (
                "int8_from_string",
                DataType.INT8,
                {},
                lambda ids: pa.array(["abcd" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "int16_from_string",
                DataType.INT16,
                {},
                lambda ids: pa.array(["abcd" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "int32_from_string",
                DataType.INT32,
                {},
                lambda ids: pa.array(["abcd" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "int64_from_string",
                DataType.INT64,
                {},
                lambda ids: pa.array(["abcd" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "float_from_string",
                DataType.FLOAT,
                {},
                lambda ids: pa.array(["abc" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "double_from_string",
                DataType.DOUBLE,
                {},
                lambda ids: pa.array(["abc" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "varchar_from_int64",
                DataType.VARCHAR,
                {"max_length": 64},
                lambda ids: pa.array(ids, type=pa.int64()),
                True,
                False,
            ),
            (
                "json_from_int64",
                DataType.JSON,
                {},
                lambda ids: pa.array(ids, type=pa.int64()),
                True,
                False,
            ),
            (
                "geometry_from_int64",
                DataType.GEOMETRY,
                {},
                lambda ids: pa.array(ids, type=pa.int64()),
                True,
                False,
            ),
            (
                "timestamptz_from_string",
                DataType.TIMESTAMPTZ,
                {},
                lambda ids: pa.array(["2026-04-27T00:00:00Z" for _ in ids], type=pa.string()),
                True,
                True,
            ),
            (
                "int8_from_int64_overflow",
                DataType.INT8,
                {},
                lambda ids: pa.array([128 + i for i in ids], type=pa.int64()),
                True,
                False,
            ),
            (
                "int16_from_int64_overflow",
                DataType.INT16,
                {},
                lambda ids: pa.array([40000 + i for i in ids], type=pa.int64()),
                True,
                False,
            ),
            (
                "int32_from_int64_overflow",
                DataType.INT32,
                {},
                lambda ids: pa.array([2147483648 + i for i in ids], type=pa.int64()),
                True,
                False,
            ),
            (
                "float_from_int64",
                DataType.FLOAT,
                {},
                lambda ids: pa.array(ids, type=pa.int64()),
                True,
                True,
            ),
            (
                "double_from_int64",
                DataType.DOUBLE,
                {},
                lambda ids: pa.array(ids, type=pa.int64()),
                True,
                True,
            ),
            (
                "int64_from_double",
                DataType.INT64,
                {},
                lambda ids: pa.array([float(i) + 0.5 for i in ids], type=pa.float64()),
                True,
                True,
            ),
            (
                "array_int64_from_list_string",
                DataType.ARRAY,
                {"element_type": DataType.INT64, "max_capacity": 8},
                lambda ids: pa.array([[f"s_{i}", f"s_{i + 1}"] for i in ids], type=pa.list_(pa.string())),
                True,
                True,
            ),
            (
                "array_float_from_list_string",
                DataType.ARRAY,
                {"element_type": DataType.FLOAT, "max_capacity": 8},
                lambda ids: pa.array([["1.5", "2.5"] for _ in ids], type=pa.list_(pa.string())),
                True,
                True,
            ),
            (
                "array_bool_from_list_string",
                DataType.ARRAY,
                {"element_type": DataType.BOOL, "max_capacity": 8},
                lambda ids: pa.array([["true", "false"] for _ in ids], type=pa.list_(pa.string())),
                True,
                True,
            ),
        ],
        ids=[
            "int8_from_string",
            "int16_from_string",
            "int32_from_string",
            "int64_from_string",
            "float_from_string",
            "double_from_string",
            "varchar_from_int64",
            "json_from_int64",
            "geometry_from_int64",
            "timestamptz_from_string",
            "int8_from_int64_overflow",
            "int16_from_int64_overflow",
            "int32_from_int64_overflow",
            "float_from_int64",
            "double_from_int64",
            "int64_from_double",
            "array_int64_from_list_string",
            "array_float_from_list_string",
            "array_bool_from_list_string",
        ],
    )
    def test_milvus_client_external_table_incompatible_external_arrow_type_rejected(
        self,
        case_name,
        milvus_dtype,
        field_kwargs,
        arrow_builder,
        include_embedding,
        known_acceptance,
        minio_env,
        external_prefix,
    ):
        """
        target: test MilvusClient external table incompatible external arrow type rejected
        method: Milvus field type vs external Arrow type mismatches must fail visibly
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = 20
        bad_field = "bad_col"
        ids = list(range(nb))

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_dtype_mismatch_parquet_bytes(
                nb,
                0,
                bad_field,
                arrow_builder(ids),
                include_embedding=include_embedding,
            ),
        )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, bad_field, milvus_dtype, external_field=bad_field, **field_kwargs)
        if include_embedding:
            self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")

        self.create_collection(
            client,
            collection_name=coll,
            schema=schema,
        )

        job_id, progress = self.refresh_and_poll_terminal(client, coll, timeout=60, return_on_reason=True)
        if progress.state == "RefreshFailed" or progress.reason:
            assert progress.reason, f"[{case_name}] refresh job {job_id} failed without a reason"
            log.info(f"[{case_name}] refresh rejected mismatch: job={job_id}, reason={progress.reason}")
            return

        assert progress.state == "RefreshCompleted", f"[{case_name}] unexpected refresh state: {progress.state}"

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name="embedding" if include_embedding else bad_field,
            index_type="AUTOINDEX",
            metric_type="L2",
        )
        self.create_index(client, coll, index_params)

        self.load_collection(client, coll, timeout=30)

        accepted_result = self.query(
            client,
            coll,
            filter="id >= 0",
            output_fields=["id", bad_field],
            limit=1,
        )[0]

        if not include_embedding:
            search_res = self.search(
                client,
                coll,
                data=[[0.0] * ct.default_dim],
                limit=1,
                anns_field=bad_field,
                output_fields=["id"],
            )[0]
            accepted_result = {
                "query": accepted_result,
                "search": search_res,
            }

        if known_acceptance:
            pytest.xfail(
                f"[{case_name}] current master accepts incompatible "
                f"external Arrow data; observed result: {accepted_result}"
            )
        pytest.fail(
            f"[{case_name}] incompatible external Arrow type was accepted "
            f"through refresh, load, and query; result={accepted_result}"
        )

    # ---- Vector types -----------------------------------------------

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "case_name,external_dim",
        [
            ("external_dim_larger_than_schema", ct.default_dim * 2),
            ("external_dim_smaller_than_schema", ct.default_dim // 2),
        ],
        ids=["external_dim_larger_than_schema", "external_dim_smaller_than_schema"],
    )
    def test_milvus_client_external_table_float_vector_external_dim_mismatch_rejected(
        self,
        case_name,
        external_dim,
        minio_env,
        external_prefix,
    ):
        """
        target: test MilvusClient external table float vector external dim mismatch rejected (milvus#49388)
        method: milvus#49388: external FloatVector width must match schema dim
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_basic_parquet_bytes(20, 0, dim=external_dim),
        )

        schema = _build_basic_schema(self, client, ext_url, dim=ct.default_dim, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        _job_id, progress = self.refresh_and_expect_failed(client, coll, timeout=60)
        log.info(f"[{case_name}] refresh rejected vector dim mismatch: {progress.reason}")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "vec_kind,vec_dtype,metric,dim",
        [
            ("float", DataType.FLOAT_VECTOR, "L2", ct.default_dim),
            ("float16", DataType.FLOAT16_VECTOR, "L2", ct.default_dim),
            ("bfloat16", DataType.BFLOAT16_VECTOR, "L2", ct.default_dim),
            ("int8", DataType.INT8_VECTOR, "L2", ct.default_dim),
        ],
        ids=["float", "float16", "bfloat16", "int8"],
    )
    def test_milvus_client_external_table_float_family_vector_e2e(
        self, vec_kind, vec_dtype, metric, dim, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table float family vector e2e
        method: Each float-family / int8 vector type: upload, refresh, index, load, search
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        vec_field = f"vec_{vec_kind}"

        data = gen_vector_variant_parquet_bytes(ct.default_nb, 0, vec_field, vec_dtype, dim)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", data)

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, vec_field, vec_dtype, dim=dim, external_field=vec_field)
        self.create_collection(client, collection_name=coll, schema=schema)

        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, vec_field, "AUTOINDEX", metric)
        self.load_collection(client, coll)

        assert self.query_count(client, coll) == ct.default_nb

        # Construct a query vector in the right dtype/encoding expected by pymilvus.
        if vec_dtype == DataType.BINARY_VECTOR:
            return  # handled by dedicated test
        if vec_dtype == DataType.INT8_VECTOR:
            # pymilvus expects int8 vector as numpy int8 array (or bytes)
            query_vec = [np.zeros(dim, dtype=np.int8)]
        elif vec_dtype == DataType.FLOAT16_VECTOR:
            query_vec = [np.zeros(dim, dtype=np.float16)]
        elif vec_dtype == DataType.BFLOAT16_VECTOR:
            # pymilvus rejects uint16 at client side; feed raw bytes of
            # the bfloat16 zero pattern instead (dim * 2 bytes).
            query_vec = [bytes(dim * 2)]
        else:
            query_vec = [[0.0] * dim]
        search_res = self.search(
            client,
            coll,
            data=query_vec,
            limit=5,
            anns_field=vec_field,
            output_fields=["id"],
        )[0]
        assert len(search_res) == 1 and len(search_res[0]) > 0

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_binary_vector_e2e(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table binary vector e2e
        method: Binary vector end-to-end with HAMMING / JACCARD metric
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        data = gen_vector_variant_parquet_bytes(
            ct.default_nb,
            0,
            "bin_vec",
            DataType.BINARY_VECTOR,
            ct.default_dim,
        )
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", data)

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "bin_vec", DataType.BINARY_VECTOR, dim=ct.default_dim, external_field="bin_vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "bin_vec", "BIN_FLAT", "HAMMING")
        self.load_collection(client, coll)

        assert self.query_count(client, coll) == ct.default_nb

        # Single query vector of correct length (ct.default_dim bits → ct.default_dim/8 bytes)
        query_vec = [b"\x00" * (ct.default_dim // 8)]
        search_res = self.search(
            client,
            coll,
            data=query_vec,
            limit=5,
            anns_field="bin_vec",
            output_fields=["id"],
            search_params={"metric_type": "HAMMING"},
        )[0]
        assert len(search_res) == 1 and len(search_res[0]) > 0

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_multi_vector_collection(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table multi vector collection
        method: Collection with FloatVector + BinaryVector: both indexable and searchable
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_multi_vector_parquet_bytes(ct.default_nb, 0),
        )
        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "value", DataType.FLOAT, external_field="value")
        self.add_field(schema, "dense_vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="dense_vec")
        self.add_field(schema, "bin_vec", DataType.BINARY_VECTOR, dim=ct.default_dim, external_field="bin_vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)

        index_params = self.prepare_index_params(
            client,
        )[0]
        index_params.add_index(field_name="dense_vec", index_type="AUTOINDEX", metric_type="L2")
        index_params.add_index(field_name="bin_vec", index_type="BIN_FLAT", metric_type="HAMMING")
        self.create_index(client, coll, index_params)
        self.load_collection(client, coll)

        assert self.query_count(client, coll) == ct.default_nb

        dense_res = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=3,
            anns_field="dense_vec",
            output_fields=["id"],
        )[0]
        bin_res = self.search(
            client,
            coll,
            data=[b"\x00" * (ct.default_dim // 8)],
            limit=3,
            anns_field="bin_vec",
            output_fields=["id"],
            search_params={"metric_type": "HAMMING"},
        )[0]
        assert len(dense_res[0]) == 3 and len(bin_res[0]) == 3

    # ---- Whitelist gap coverage --------------------------------------
    # The supported-type whitelist in pkg/util/typeutil/schema.go:2369-2394
    # accepts Text, Timestamptz, and ArrayOfVector for external collections.
    # The cases below probe each explicitly so the contract stays observable.

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("ts_unit", ["us", "ms"])
    def test_milvus_client_external_table_timestamptz_type_e2e(self, ts_unit, minio_env, external_prefix):
        """
        target: test MilvusClient external table timestamptz type e2e
        method: Timestamptz field: arrow timestamp in parquet → Milvus Timestamptz
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        nb = ct.default_nb
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_timestamptz_parquet_bytes(nb, 0, ts_unit=ts_unit),
        )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "ts", DataType.TIMESTAMPTZ, external_field="ts")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        row = self.query(client, coll, filter="id == 7", output_fields=["id", "ts"])[0]
        assert len(row) == 1
        ts_val = row[0]["ts"]
        # Server returns ISO-8601 string; verify the offset matches our
        # encoding base (1700000000 + 7 = 1700000007 → "2023-11-14T22:13:27Z").
        assert isinstance(ts_val, str) and ts_val.startswith("2023-11-14")
        log.info(f"[timestamptz/{ts_unit}] id=7 -> {ts_val}")

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_array_of_vector_top_level_rejected(self, external_prefix):
        """
        target: test MilvusClient external table array of vector top level rejected
        method: verify array of vector top level rejected
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url = external_prefix["url"]
        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(
            schema,
            "vecs",
            DataType._ARRAY_OF_VECTOR,
            element_type=DataType.FLOAT_VECTOR,
            dim=ct.default_dim,
            max_capacity=4,
            external_field="vecs",
        )
        self.create_collection(
            client,
            collection_name=coll,
            schema=schema,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "array"},
        )
        log.info("[array_of_vector] rejected as expected")


# ============================================================
# 2.5 Edge cases: nullable behavior + large files
# ============================================================


class TestMilvusClientExternalTableNullableScenarios(ExternalTableTestBase):
    """External user fields are force-nullable (schema.go:2350). Probe edge
    cases of that contract."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_all_null_scalar_columns(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table all null scalar columns
        method: Every user scalar column is entirely null in parquet
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        nb = 100
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_all_null_columns_parquet_bytes(nb, 0),
        )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "n_int", DataType.INT32, external_field="n_int")
        self.add_field(schema, "n_float", DataType.FLOAT, external_field="n_float")
        self.add_field(schema, "n_varchar", DataType.VARCHAR, max_length=64, external_field="n_varchar")
        self.add_field(schema, "n_json", DataType.JSON, external_field="n_json")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")

        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        # Single-row peek: every user field should round-trip as None.
        rows = self.query(
            client,
            coll,
            filter="id == 5",
            output_fields=["id", "n_int", "n_float", "n_varchar", "n_json"],
        )[0]
        assert len(rows) == 1, f"missing id=5 in result: {rows}"
        r = rows[0]
        assert r["id"] == 5
        assert r["n_int"] is None
        assert r["n_float"] is None
        assert r["n_varchar"] is None
        assert r["n_json"] is None

        # `is null` filter should match every row.
        null_rows = self.query(
            client,
            coll,
            filter="n_int is null",
            output_fields=["id"],
            limit=nb,
        )[0]
        assert len(null_rows) == nb, f"is-null filter only matched {len(null_rows)}/{nb}"

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "include_opt_emb",
        [
            pytest.param(True, id="with_nullable_vector_child"),
            pytest.param(False, id="omit_nullable_vector_child"),
        ],
    )
    def test_milvus_client_external_table_parquet_struct_nullable_fixed_size_list_vector(
        self, include_opt_emb, minio_env, external_prefix
    ):
        """
        target: test Parquet external table refresh and readback when List<Struct> has a nullable FixedSizeList vector child
        method: write a Parquet file containing List<Struct<label, emb, opt_emb>> where opt_emb is a nullable
                FixedSizeList[16] with None entries; map either all struct children or omit opt_emb; refresh,
                submit index creation requests, load, query, and run element-level vector search on opt_emb when mapped
        expected: refresh completes cleanly in both schema modes, exact struct keys and null/non-null opt_emb entries
                  round-trip accurately, and COSINE search on items[opt_emb] returns only the 4 non-null elements
                  with expected scores
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        dim = 16
        basis = np.eye(dim, dtype=np.float32)
        vec_0 = basis[0].tolist()
        vec_1 = basis[1].tolist()
        vec_2 = basis[2].tolist()
        vec_3 = basis[3].tolist()
        vec_4 = basis[4].tolist()

        expected_items = {
            0: [
                {"label": "e0", "emb": vec_0, "opt_emb": vec_0},
                {"label": "e1", "emb": vec_1, "opt_emb": vec_1},
                {"label": None, "emb": vec_2, "opt_emb": None},
            ],
            1: [
                {"label": "e2", "emb": vec_3, "opt_emb": vec_3},
                {"label": "e3", "emb": vec_4, "opt_emb": None},
            ],
            2: [
                {"label": "e4", "emb": vec_2, "opt_emb": vec_2},
            ],
        }

        struct_type = pa.struct(
            [
                pa.field("label", pa.string(), nullable=True),
                pa.field("emb", pa.list_(pa.float32(), dim), nullable=False),
                pa.field("opt_emb", pa.list_(pa.float32(), dim), nullable=True),
            ]
        )
        table = pa.table(
            {
                "id": pa.array([0, 1, 2], type=pa.int64()),
                "main_vec": pa.array([vec_0, vec_1, vec_2], type=pa.list_(pa.float32(), dim)),
                "items": pa.array(
                    [expected_items[0], expected_items[1], expected_items[2]],
                    type=pa.list_(struct_type),
                ),
            }
        )
        buf = io.BytesIO()
        pq.write_table(table, buf)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", buf.getvalue())

        schema = self.create_schema(
            client,
            enable_dynamic_field=False,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "main_vec", DataType.FLOAT_VECTOR, dim=dim, external_field="main_vec")

        struct_schema = self.create_struct_field_schema(client)[0]
        struct_schema.add_field("label", DataType.VARCHAR, max_length=64, nullable=True, external_field="items[label]")
        struct_schema.add_field("emb", DataType.FLOAT_VECTOR, dim=dim, external_field="items[emb]")
        if include_opt_emb:
            struct_schema.add_field(
                "opt_emb", DataType.FLOAT_VECTOR, dim=dim, nullable=True, external_field="items[opt_emb]"
            )
        self.add_field(
            schema,
            "items",
            DataType.ARRAY,
            element_type=DataType.STRUCT,
            struct_schema=struct_schema,
            max_capacity=16,
            nullable=True,
            external_field="items",
        )

        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name="main_vec",
            index_type="HNSW",
            metric_type="COSINE",
            params={"M": 8, "efConstruction": 64},
        )
        index_params.add_index(
            field_name="items[emb]",
            index_type="HNSW",
            metric_type="MAX_SIM_COSINE",
            params={"M": 8, "efConstruction": 64},
        )
        if include_opt_emb:
            index_params.add_index(
                field_name="items[opt_emb]",
                index_type="HNSW",
                metric_type="COSINE",
                params={"M": 8, "efConstruction": 64},
            )
        self.create_index(client, coll, index_params)
        self.load_collection(client, coll)

        assert self.query_count(client, coll) == len(expected_items)
        rows = self.query(
            client,
            coll,
            filter="id in [0, 1, 2]",
            output_fields=["id", "items"],
        )[0]
        rows_by_id = {row["id"]: row["items"] for row in rows}
        assert set(rows_by_id.keys()) == set(expected_items.keys())

        expected_fields = {"label", "emb", "opt_emb"} if include_opt_emb else {"label", "emb"}
        for row_id, exp_list in expected_items.items():
            got_list = rows_by_id[row_id]
            assert len(got_list) == len(exp_list), f"row {row_id} struct length mismatch: {got_list}"
            for idx, (got, exp) in enumerate(zip(got_list, exp_list)):
                assert set(got) == expected_fields, (
                    f"row {row_id}[{idx}] unexpected struct keys: {set(got)} != {expected_fields}"
                )
                assert got["label"] == exp["label"], f"row {row_id}[{idx}] label mismatch"
                assert np.allclose(got["emb"], exp["emb"]), f"row {row_id}[{idx}] emb mismatch"
                if include_opt_emb:
                    if exp["opt_emb"] is None:
                        assert got["opt_emb"] is None, f"row {row_id}[{idx}] expected None opt_emb, got {got}"
                    else:
                        assert got["opt_emb"] is not None, f"row {row_id}[{idx}] unexpected None opt_emb"
                        assert np.allclose(got["opt_emb"], exp["opt_emb"]), f"row {row_id}[{idx}] opt_emb mismatch"

        if include_opt_emb:
            search_res = self.search(
                client,
                coll,
                data=[vec_3],
                anns_field="items[opt_emb]",
                search_params={"metric_type": "COSINE", "params": {"ef": 32}},
                output_fields=["id"],
                limit=6,
            )[0]
            hits = search_res[0]
            assert len(hits) == 4, f"expected 4 non-null opt_emb hits, got {hits}"
            top_hit = hits[0]
            assert (top_hit["entity"]["id"], top_hit["offset"]) == (1, 0), f"unexpected top hit: {top_hit}"
            hit_keys = {(h["entity"]["id"], h["offset"]) for h in hits}
            assert hit_keys == {(0, 0), (0, 1), (1, 0), (2, 0)}, f"unexpected opt_emb search hit keys: {hits}"
            assert [h["distance"] for h in hits] == pytest.approx([1.0, 0.0, 0.0, 0.0], abs=1e-5), (
                f"unexpected opt_emb COSINE distances: {hits}"
            )


class TestMilvusClientExternalTableLargeFile(ExternalTableTestBase):
    """Large single-file scenarios — multi-row-group parquet and large row
    counts that can be split into multiple Milvus segments."""

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "num_rows,row_group_size",
        [
            (5_000, 500),  # 10 row groups
            (20_000, 1_000),  # 20 row groups
        ],
        ids=["10rg", "20rg"],
    )
    def test_milvus_client_external_table_large_single_file_with_row_groups(
        self,
        num_rows,
        row_group_size,
        minio_env,
        external_prefix,
    ):
        """
        target: test MilvusClient external table large single file with row groups
        method: verify large single file with row groups
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_large_parquet_with_row_groups(num_rows, 0, row_group_size),
        )

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == num_rows

        # Spot-check rows in the first, middle, and last row group.
        for sample in (0, num_rows // 2, num_rows - 1):
            rows = self.query(
                client,
                coll,
                filter=f"id == {sample}",
                output_fields=["id", "value"],
            )[0]
            assert len(rows) == 1, f"missing id={sample}"
            assert abs(rows[0]["value"] - sample * 1.5) < 1e-3

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=10,
            anns_field="embedding",
            output_fields=["id"],
        )[0]
        assert len(hits[0]) == 10


# ============================================================
# 2.6 Schema evolution: add scalar/vector fields
# ============================================================


class TestMilvusClientExternalTableAddField(ExternalTableTestBase):
    """Schema evolution coverage for adding fields to external collections."""

    def _add_full_matrix_fields(self, client, coll):
        for name, dtype, _arrow, extra, _value_fn in FULL_MATRIX_SCALAR_FIELDS:
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name=name,
                data_type=dtype,
                nullable=True,
                external_field=name,
                **extra,
            )

        arr_name, arr_elem_dtype, _ = FULL_MATRIX_ARRAY_FIELD
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name=arr_name,
            data_type=DataType.ARRAY,
            element_type=arr_elem_dtype,
            max_capacity=8,
            nullable=True,
            external_field=arr_name,
        )
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="geo",
            data_type=DataType.GEOMETRY,
            nullable=True,
            external_field="geo",
        )

        for name, vtype, vdim, _idx, _metric, _params in FULL_MATRIX_VECTOR_FIELDS:
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name=name,
                data_type=vtype,
                dim=vdim,
                nullable=True,
                external_field=name,
            )

    def _assert_unsupported_add_field_types_rejected(self, client, coll):
        for dtype, extra in _EXTERNAL_ADD_FIELD_UNSUPPORTED_PUBLIC_TYPES.items():
            field_name = f"unsupported_{dtype.name.lower()}"
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name=field_name,
                data_type=dtype,
                nullable=True,
                external_field=field_name,
                check_task=CheckTasks.err_res,
                check_items={ct.err_code: 1100, ct.err_msg: "does not support field type"},
                **extra,
            )

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_add_scalar_field(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add scalar field
        method: add a DOUBLE field with external_field mapping, refresh, load, query, and filter it
        expected: added scalar field is described, returns values from external storage, and preserves null values
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb
        null_score_ids = _ten_percent_null_ids(nb, protected_ids=[*range(5), *range(100, 105)])

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(
                nb,
                0,
                include_new_embedding=False,
                score_array=pa.array(
                    [None if row_id in null_score_ids else float(row_id) * 0.01 for row_id in range(nb)],
                    type=pa.float64(),
                ),
            ),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )

        info = self.describe_collection(client, coll)[0]
        score_field = next((f for f in info["fields"] if f["name"] == "score"), None)
        assert score_field is not None, f"score field missing after add_collection_field: {info['fields']}"
        assert score_field.get("external_field") == "score", f"score external_field mismatch: {score_field}"
        assert score_field.get("nullable") is True, f"score should be nullable on external collection: {score_field}"

        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)

        rows = self.query(client, coll, filter="id < 5", output_fields=["id", "score"], limit=10)[0]
        _assert_score_rows(rows, [0, 1, 2, 3, 4])

        null_rows = self.query(client, coll, filter="id == 42", output_fields=["id", "score"], limit=10)[0]
        assert len(null_rows) == 1, f"missing null score row: {null_rows}"
        assert null_rows[0]["score"] is None, f"score for id=42 should be null: {null_rows}"
        null_filter_rows = self.query(
            client,
            coll,
            filter="score is null",
            output_fields=["id", "score"],
            limit=len(null_score_ids) + 10,
        )[0]
        assert {row["id"] for row in null_filter_rows} == null_score_ids, (
            f"unexpected score null rows: {null_filter_rows}"
        )
        assert all(row["score"] is None for row in null_filter_rows), f"non-null score returned: {null_filter_rows}"

        filtered = self.query(
            client,
            coll,
            filter="score >= 1.0 && score < 1.05",
            output_fields=["id", "score"],
            limit=10,
        )[0]
        _assert_score_rows(filtered, [100, 101, 102, 103, 104])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("fmt", BASIC_FORMATS[1:], ids=BASIC_FORMAT_IDS[1:])
    def test_milvus_client_external_table_add_scalar_field_non_parquet_formats(self, fmt, minio_env, external_prefix):
        """
        target: test external table add scalar field on non-parquet formats
        method: add a DOUBLE field on lance-table, iceberg-table, and vortex sources, then refresh/load/query/filter
        expected: added scalar field is readable after refresh across every supported non-parquet format
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        batches = [(0, 100)]

        source, ext_spec = write_basic_format_dataset(
            fmt,
            minio_client,
            cfg,
            ext_url,
            ext_key,
            batches,
            include_score=True,
        )
        schema = _build_basic_schema(self, client, source, ext_spec=ext_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == 100

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )

        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)

        rows = self.query(client, coll, filter="id < 5", output_fields=["id", "score"], limit=10)[0]
        _assert_score_rows(rows, [0, 1, 2, 3, 4])

        filtered = self.query(
            client,
            coll,
            filter="score >= 0.9 && score < 0.95",
            output_fields=["id", "score"],
            limit=10,
        )[0]
        _assert_score_rows(filtered, [90, 91, 92, 93, 94])

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_add_core_scalar_field_types(self, minio_env, external_prefix):
        """
        target: test external table add core scalar field types
        method: add FLOAT, INT64, VARCHAR, and TEXT fields, refresh, load, query, and filter them
        expected: core scalar types added through schema evolution are readable and filterable
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_scalar_core_types_parquet_bytes(nb, 0),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        for field_name, data_type, kwargs in (
            ("score_float", DataType.FLOAT, {}),
            ("score_i64", DataType.INT64, {}),
            ("tag", DataType.VARCHAR, {"max_length": 16}),
            ("text_body", DataType.TEXT, {}),
        ):
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name=field_name,
                data_type=data_type,
                nullable=True,
                external_field=field_name,
                **kwargs,
            )

        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)

        rows = self.query(
            client,
            coll,
            filter="id == 42",
            output_fields=["id", "score_float", "score_i64", "tag", "text_body"],
        )[0]
        assert len(rows) == 1
        row = rows[0]
        assert row["id"] == 42
        assert abs(row["score_float"] - 10.5) < 1e-3
        assert row["score_i64"] == 420
        assert row["tag"] == "tag_2"
        assert row["text_body"] == "external text body 42"

        filtered = self.query(
            client,
            coll,
            filter='score_i64 >= 1000 && score_i64 < 1050 && tag == "tag_0"',
            output_fields=["id", "score_i64", "tag", "text_body"],
            limit=10,
        )[0]
        assert {row["id"] for row in filtered} == {100}
        assert filtered[0]["text_body"] == "external text body 100"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_add_field_without_refresh_not_silent(self, minio_env, external_prefix):
        """
        target: test external table add field without refresh does not silently return wrong data
        method: add a mapped field while the old snapshot is loaded, then query/filter it without refresh
        expected: old-field search still works, and query/filter on the added field is rejected meaningfully
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(ct.default_nb, 0, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        baseline_hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=1,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(baseline_hits, [0])

        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )

        old_hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=1,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        assert [hit["id"] for hit in old_hits] == [hit["id"] for hit in baseline_hits]

        err_check = {ct.err_code: 65535, ct.err_msg: "RefreshExternalCollection"}
        self.query(
            client,
            coll,
            filter="id < 5",
            output_fields=["id", "score"],
            limit=10,
            check_task=CheckTasks.err_res,
            check_items=err_check,
        )
        self.query(
            client,
            coll,
            filter="score > 0",
            output_fields=["id", "score"],
            limit=10,
            check_task=CheckTasks.err_res,
            check_items=err_check,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_add_scalar_field_with_scalar_index(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add scalar field with scalar index
        method: add a DOUBLE field, refresh, create scalar index on it, load, and filter by the indexed field
        expected: added scalar field can build scalar index and filter results remain correct
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )
        self.refresh_and_wait(client, coll)

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name="score", index_type="INVERTED")
        self.create_index(client, coll, index_params)
        self.load_collection(client, coll)

        index_info = self.describe_index(client, coll, "score")[0]
        assert index_info.get("field_name") == "score", f"unexpected scalar index field: {index_info}"
        assert index_info.get("index_type") == "INVERTED", f"unexpected scalar index type: {index_info}"

        rows = self.query(
            client,
            coll,
            filter="score >= 1.0 && score < 1.05",
            output_fields=["id", "score"],
            limit=10,
        )[0]
        _assert_score_rows(rows, [100, 101, 102, 103, 104])

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_add_vector_field(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add vector field
        method: add a FloatVector field with external_field mapping, refresh, index, load, and search it
        expected: added vector field is searchable, preserves null values, and the original vector field remains searchable
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb
        null_vector_ids = _ten_percent_null_ids(nb, protected_ids=range(5))

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_score=False, new_embedding_null_ids=null_vector_ids),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "embedding", "FLAT", "L2")
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="new_embedding",
            data_type=DataType.FLOAT_VECTOR,
            dim=ct.default_dim,
            nullable=True,
            external_field="new_embedding",
        )

        info = self.describe_collection(client, coll)[0]
        new_vec_field = next((f for f in info["fields"] if f["name"] == "new_embedding"), None)
        assert new_vec_field is not None, f"new_embedding field missing: {info['fields']}"
        assert new_vec_field.get("external_field") == "new_embedding", (
            f"new_embedding external_field mismatch: {new_vec_field}"
        )
        assert new_vec_field.get("nullable") is True, f"new_embedding should be nullable: {new_vec_field}"

        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "new_embedding", "FLAT", "L2")
        self.load_collection(client, coll)

        new_hits = self.search(
            client,
            coll,
            data=_new_float_vectors([0], ct.default_dim).tolist(),
            limit=5,
            anns_field="new_embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(new_hits, [0, 1, 2, 3, 4])

        null_vector_rows = self.query(
            client,
            coll,
            filter=f"id in {sorted(null_vector_ids)}",
            output_fields=["id", "new_embedding"],
            limit=len(null_vector_ids) + 10,
        )[0]
        assert {row["id"] for row in null_vector_rows} == null_vector_ids, (
            f"unexpected null vector rows: {null_vector_rows}"
        )
        assert all(row["new_embedding"] is None for row in null_vector_rows), (
            f"non-null new_embedding returned: {null_vector_rows}"
        )

        old_hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(old_hits, [0, 1, 2, 3, 4])

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_add_field_refresh_load_preserves_old_fields(self, minio_env, external_prefix):
        """
        target: test add field then refresh and load publishes new field without regressing old fields
        method: add score, release, refresh, load, then query score/value and search original vector
        expected: added score is readable and pre-existing scalar/vector fields remain correct
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "embedding", "FLAT", "L2")
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )
        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)

        rows = self.query(
            client,
            coll,
            filter="id < 5",
            output_fields=["id", "value", "score"],
            limit=10,
        )[0]
        _assert_score_rows(rows, [0, 1, 2, 3, 4])
        values = {row["id"]: row["value"] for row in rows}
        for row_id in range(5):
            assert abs(values[row_id] - row_id * 1.5) < 1e-3

        old_hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(old_hits, [0, 1, 2, 3, 4])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "field_name,data_type,kwargs",
        [
            ("score", DataType.DOUBLE, {"nullable": True}),
            ("new_embedding", DataType.FLOAT_VECTOR, {"dim": ct.default_dim, "nullable": True}),
        ],
        ids=["scalar", "vector"],
    )
    def test_milvus_client_external_table_add_field_requires_external_field(
        self, field_name, data_type, kwargs, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table add field requires external_field
        method: add scalar/vector fields without external_field mapping
        expected: add_collection_field rejects the request with an external_field error
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=50)

        self.add_collection_field(
            client,
            collection_name=coll,
            field_name=field_name,
            data_type=data_type,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "external_field"},
            **kwargs,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_add_field_duplicate_external_field_rejected(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add field duplicate external_field rejected
        method: add a new field mapped to an external column already owned by another user field
        expected: add_collection_field rejects duplicate external_field ownership
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=50)

        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="value",
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "mapped by multiple fields"},
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_add_field_missing_external_column_fails_refresh(
        self, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table add field missing external column fails refresh
        method: add a field mapped to a column absent from the current external source
        expected: refresh fails with a clear reason instead of publishing bad data
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_score=False, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )
        _job_id, progress = self.refresh_or_later_must_fail(
            client,
            coll,
            later_operation=lambda: self.query(
                client,
                coll,
                filter="id < 5",
                output_fields=["id", "score"],
                limit=10,
            ),
            timeout=60,
            reason_terms=("score", "field", "column", "schema"),
        )
        log.info(f"missing added external column failed visibly: state={progress.state}, reason={progress.reason}")

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == ext_url, f"failed refresh polluted external_source: {info}"
        assert_external_spec_persisted(info.get("external_spec"), build_external_spec(cfg), "failed add field refresh")

        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb
        rows = self.query(client, coll, filter="id < 5", output_fields=["id", "value"], limit=10)[0]
        assert len(rows) == 5
        actual_values = {row["id"]: row["value"] for row in rows}
        for row_id in range(5):
            assert abs(actual_values[row_id] - row_id * 1.5) < 1e-3

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_add_field_refresh_override_source(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add field refresh override source
        method: add a scalar field, refresh with a new source that contains the new external column, then reuse it
        expected: override source is persisted and the added field is readable
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        base_key = external_prefix["key"]
        key_a, key_b = f"{base_key}/src_a", f"{base_key}/src_b"
        url_a = build_external_source(cfg, key_a)
        url_b = build_external_source(cfg, key_b)
        ext_spec = build_external_spec(cfg)
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{key_a}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_score=False, include_new_embedding=False),
        )
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{key_b}/data.parquet",
            gen_add_field_parquet_bytes(nb, 5000, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, url_a, ext_spec=ext_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )
        self.refresh_and_wait(client, coll, external_source=url_b, external_spec=ext_spec)
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb

        rows = self.query(
            client,
            coll,
            filter="id >= 5000 && id < 5005",
            output_fields=["id", "value", "score"],
            limit=10,
        )[0]
        _assert_score_rows(rows, [5000, 5001, 5002, 5003, 5004])
        actual_values = {row["id"]: row["value"] for row in rows}
        for row_id in range(5000, 5005):
            assert abs(actual_values[row_id] - row_id * 1.5) < 1e-3

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == url_b, f"override source not persisted: {info.get('external_source')}"
        assert_external_spec_persisted(info.get("external_spec"), ext_spec, "add field override external_spec")

        old_vector_hits = self.search(
            client,
            coll,
            data=_float_vectors([5000], ct.default_dim).tolist(),
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(old_vector_hits, [5000, 5001, 5002, 5003, 5004])

        self.release_collection(client, coll)
        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)
        reused = self.query(client, coll, filter="id >= 5000 && id < 5005", output_fields=["id", "score"], limit=10)[0]
        _assert_score_rows(reused, [5000, 5001, 5002, 5003, 5004])

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_field_failed_override_keeps_old_snapshot(
        self, minio_env, external_prefix
    ):
        """
        target: test add field failed refresh override keeps previous source and old snapshot
        method: add score, override refresh to a source missing score, then verify old source/spec/data survive
        expected: failed override is not published and old value/embedding data remains usable
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        base_key = external_prefix["key"]
        key_a, key_bad = f"{base_key}/src_a", f"{base_key}/src_bad"
        url_a = build_external_source(cfg, key_a)
        url_bad = build_external_source(cfg, key_bad)
        ext_spec = build_external_spec(cfg)
        nb = ct.default_nb

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{key_a}/data.parquet",
            gen_add_field_parquet_bytes(nb, 0, include_new_embedding=False),
        )
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{key_bad}/data.parquet",
            gen_add_field_parquet_bytes(nb, 5000, include_score=False, include_new_embedding=False),
        )

        schema = _build_basic_schema(self, client, url_a, ext_spec=ext_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "embedding", "FLAT", "L2")
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )

        _job_id, progress = self.refresh_or_later_must_fail(
            client,
            coll,
            external_source=url_bad,
            external_spec=ext_spec,
            later_operation=lambda: self.query(
                client,
                coll,
                filter="id >= 5000 && id < 5005",
                output_fields=["id", "score"],
                limit=10,
            ),
            timeout=60,
            reason_terms=("score", "field", "column", "schema"),
        )
        log.info(f"bad add-field override failed visibly: state={progress.state}, reason={progress.reason}")

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == url_a, f"failed add-field override polluted source: {info}"
        assert_external_spec_persisted(info.get("external_spec"), ext_spec, "failed add-field override external_spec")

        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb
        rows = self.query(client, coll, filter="id < 5", output_fields=["id", "value"], limit=10)[0]
        assert len(rows) == 5
        for row in rows:
            assert abs(row["value"] - row["id"] * 1.5) < 1e-3

        hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
            search_params={"metric_type": "L2"},
        )[0][0]
        _assert_l2_topk(hits, [0, 1, 2, 3, 4])

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_scalar_field_type_mismatch_rejected(self, minio_env, external_prefix):
        """
        target: test added scalar field Arrow type mismatch rejected
        method: add score as DOUBLE while parquet stores score as string, then refresh/load/query
        expected: mismatch fails visibly and is not silently converted into wrong double values
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = 100

        score_strings = pa.array(["abc" for _ in range(nb)], type=pa.string())
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(
                nb,
                0,
                include_new_embedding=False,
                score_array=score_strings,
            ),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="score",
            data_type=DataType.DOUBLE,
            nullable=True,
            external_field="score",
        )
        self.refresh_or_later_must_fail(
            client,
            coll,
            later_operation=lambda: self.query(
                client,
                coll,
                filter="id < 5",
                output_fields=["id", "score"],
                limit=10,
            ),
            timeout=60,
            reason_terms=("score", "double", "string", "type", "schema"),
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_field_dtype_matrix_covers_proto_and_sdk(self):
        """
        target: keep external add-field DataType coverage current
        method: classify every proto and SDK enum type without external services
        expected: each type belongs to exactly one supported, unsupported, or internal category
        """
        _assert_external_add_field_dtype_matrix_current()

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_all_supported_field_types(self, minio_env, external_prefix):
        """
        target: test external table add all supported field types
        method: add every supported parquet-backed type and reject unsupported public types
        expected: supported fields can be refreshed/indexed/queried/searched; unsupported public types remain rejected
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        nb = FULL_MATRIX_NB

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_all_supported_fields_parquet_bytes(nb, 0),
        )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(
            schema,
            "base_embedding",
            DataType.FLOAT_VECTOR,
            dim=FULL_MATRIX_DIM,
            external_field="base_embedding",
        )
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, "base_embedding", "FLAT", "L2")
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == nb

        self.release_collection(client, coll)
        self._add_full_matrix_fields(client, coll)
        self._assert_unsupported_add_field_types_rejected(client, coll)

        info = self.describe_collection(client, coll)[0]
        fields_by_name = {field["name"]: field for field in info["fields"]}
        expected_added_types = {name: dtype for name, dtype, *_ in FULL_MATRIX_SCALAR_FIELDS}
        expected_added_types[FULL_MATRIX_ARRAY_FIELD[0]] = DataType.ARRAY
        expected_added_types["geo"] = DataType.GEOMETRY
        expected_added_types.update({name: dtype for name, dtype, *_ in FULL_MATRIX_VECTOR_FIELDS})
        assert expected_added_types.keys() <= fields_by_name.keys(), (
            f"missing added full-matrix fields: {expected_added_types.keys() - fields_by_name.keys()}"
        )
        for name, dtype in expected_added_types.items():
            field = fields_by_name[name]
            assert field.get("type") == dtype, f"{name} type mismatch: {field}"
            assert field.get("external_field") == name, f"{name} external_field mismatch: {field}"
            assert field.get("nullable") is True, f"{name} should be nullable: {field}"

        self.refresh_and_wait(client, coll)
        create_full_matrix_indexes(self, client, coll)
        self.load_collection(client, coll)
        _full_matrix_assert_basic(self, client, coll, nb)

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_vector_field_dim_mismatch_rejected(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table add vector field dim mismatch rejected
        method: add a vector field whose external column width differs from schema dim
        expected: refresh fails with a dimension or field-name reason
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_field_parquet_bytes(
                100,
                0,
                include_score=False,
                new_embedding_dim=ct.default_dim // 2,
            ),
        )

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)

        self.add_collection_field(
            client,
            collection_name=coll,
            field_name="new_embedding",
            data_type=DataType.FLOAT_VECTOR,
            dim=ct.default_dim,
            nullable=True,
            external_field="new_embedding",
        )
        _job_id, progress = self.refresh_or_later_must_fail(
            client,
            coll,
            later_operation=lambda: self.search(
                client,
                coll,
                data=_new_float_vectors([0], ct.default_dim).tolist(),
                limit=1,
                anns_field="new_embedding",
                output_fields=["id"],
                search_params={"metric_type": "L2"},
            ),
            timeout=60,
            reason_terms=("dim", "new_embedding", "dimension"),
        )
        log.info(f"added vector dim mismatch failed visibly: state={progress.state}, reason={progress.reason}")

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_add_bm25_function_field_rejected(self, minio_env, external_prefix):
        """
        target: test external table add BM25 function field rejected
        method: add a BM25 function output field through add_function_field on an external collection
        expected: schema change is rejected because alter schema add-function is not supported for external collections
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_add_function_field_parquet_bytes(50, 0),
        )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "text", DataType.VARCHAR, max_length=1024, enable_analyzer=True, external_field="text")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)

        bm25_field = self.create_field_schema(client, "bm25_sparse", DataType.SPARSE_FLOAT_VECTOR)[0]
        bm25_function = Function(
            name="bm25_func",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["bm25_sparse"],
        )
        error = {
            ct.err_code: 1100,
            ct.err_msg: "alter collection schema operation is not supported for external collection",
        }
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(
            field_name="bm25_sparse",
            index_type="SPARSE_INVERTED_INDEX",
            metric_type="BM25",
        )
        self.add_function_field(
            client,
            collection_name=coll,
            field_schema=bm25_field,
            func=bm25_function,
            index_params=bound_index_params,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        info = self.describe_collection(client, coll)[0]
        field_names = {field["name"] for field in info["fields"]}
        assert "bm25_sparse" not in field_names, f"BM25 output field should not be added: {info}"
        function_names = {func["name"] for func in info.get("functions", [])}
        assert "bm25_func" not in function_names, f"BM25 function should not be added: {info}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_drop_function_rejected(self, minio_env, external_prefix):
        """
        target: test external table drop function rejected
        method: call drop_function_field on an external collection
        expected: function schema mutation is rejected for external collections
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=50)

        error = {
            ct.err_code: 1100,
            ct.err_msg: "alter collection schema operation is not supported for external collection",
        }
        self.drop_function_field(
            client,
            coll,
            "bm25_func",
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        info = self.describe_collection(client, coll)[0]
        field_names = {field["name"] for field in info["fields"]}
        for field_name in ("id", "value", "embedding"):
            assert field_name in field_names, f"drop function should not mutate external collection schema: {info}"
        assert not info.get("functions"), f"external collection should still have no functions: {info}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_drop_field_rejected(self, minio_env, external_prefix):
        """
        target: test external table drop field rejected
        method: call drop_collection_field on an external collection
        expected: alter schema drop-field is rejected for external collections and schema remains unchanged
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=50)

        error = {
            ct.err_code: 1100,
            ct.err_msg: "alter collection schema operation is not supported for external collection",
        }
        self.drop_collection_field(
            client,
            coll,
            field_name="value",
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        info = self.describe_collection(client, coll)[0]
        field_names = {field["name"] for field in info["fields"]}
        assert "value" in field_names, f"drop field should not mutate external collection schema: {info}"


# ============================================================
# 3. Indexes (Vector + Scalar)
# ============================================================


class TestMilvusClientExternalTableIndexes(ExternalTableTestBase):
    """Index creation on external collections — vector + scalar + binary."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "index_type,metric_type,params",
        [
            ("AUTOINDEX", "L2", {}),
            ("FLAT", "L2", {}),
            ("HNSW", "L2", {"M": 16, "efConstruction": 200}),
            ("IVF_FLAT", "L2", {"nlist": 16}),
            ("HNSW", "COSINE", {"M": 8}),
            ("DISKANN", "L2", {}),
        ],
        ids=["AUTOINDEX_L2", "FLAT_L2", "HNSW_L2", "IVF_FLAT_L2", "HNSW_COSINE", "DISKANN_L2"],
    )
    def test_milvus_client_external_table_vector_index(
        self, index_type, metric_type, params, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table vector index
        method: Create each supported vector index type on a FloatVector field and query
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name="embedding",
            index_type=index_type,
            metric_type=metric_type,
            **({"params": params} if params else {}),
        )
        self.create_index(client, coll, index_params)
        self.load_collection(client, coll)

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits) == 5

        idx_list = self.list_indexes(client, collection_name=coll)[0]
        assert any("embedding" in str(i) for i in idx_list), f"embedding index not in list: {idx_list}"

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "index_type,params",
        [
            ("HNSW", {"M": 16, "efConstruction": 200}),
            ("IVF_FLAT", {"nlist": 16}),
        ],
        ids=["HNSW", "IVF_FLAT"],
    )
    def test_milvus_client_external_table_vector_index_mmap_enable(
        self, index_type, params, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table vector index mmap enable
        method: verify vector index mmap enable
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(
            client,
            minio_env,
            external_prefix,
            index_type=index_type,
            index_params=params,
            num_rows=ct.default_nb,
        )

        # Alter mmap=True before load
        self.alter_index_properties(
            client,
            collection_name=coll,
            index_name="embedding",
            properties={"mmap.enabled": True},
        )

        info = self.describe_index(client, collection_name=coll, index_name="embedding")[0]
        log.info(f"[{index_type}] index info after mmap=True: {info}")
        assert str(info.get("mmap.enabled", "")).lower() == "true", f"expected mmap.enabled=True, got {info}"

        self.load_collection(client, coll)
        hits_on = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits_on) == 5

        # Flip back to False
        self.release_collection(client, coll)
        self.alter_index_properties(
            client,
            collection_name=coll,
            index_name="embedding",
            properties={"mmap.enabled": False},
        )
        info_off = self.describe_index(client, collection_name=coll, index_name="embedding")[0]
        assert str(info_off.get("mmap.enabled", "")).lower() == "false"

        self.load_collection(client, coll)
        hits_off = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits_off) == 5

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_collection_mmap_property(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table collection mmap property
        method: Collection-level mmap.enabled toggled via alter_collection_properties and surfaced through describe_collection
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)

        self.alter_collection_properties(
            client,
            collection_name=coll,
            properties={"mmap.enabled": True},
        )

        desc = self.describe_collection(client, coll)[0]
        props = desc.get("properties") or {}
        assert str(props.get("mmap.enabled", "")).lower() == "true", (
            f"expected collection mmap.enabled=True, got properties={props}"
        )

        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == ct.default_nb

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits) == 5

        # Flip back
        self.release_collection(client, coll)
        self.alter_collection_properties(
            client,
            collection_name=coll,
            properties={"mmap.enabled": False},
        )
        desc2 = self.describe_collection(client, coll)[0]
        assert str((desc2.get("properties") or {}).get("mmap.enabled", "")).lower() == "false"

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("index_type", ["BIN_FLAT", "BIN_IVF_FLAT"])
    def test_milvus_client_external_table_binary_vector_index(self, index_type, minio_env, external_prefix):
        """
        target: test MilvusClient external table binary vector index
        method: Binary-vector index types over HAMMING
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_vector_variant_parquet_bytes(ct.default_nb, 0, "bin_vec", DataType.BINARY_VECTOR, ct.default_dim),
        )
        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "bin_vec", DataType.BINARY_VECTOR, dim=ct.default_dim, external_field="bin_vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        params = {"nlist": 16} if index_type == "BIN_IVF_FLAT" else {}
        self.add_vector_index(client, coll, "bin_vec", index_type, "HAMMING", **({"params": params} if params else {}))
        self.load_collection(client, coll)

        hits = self.search(
            client,
            coll,
            data=[b"\x00" * (ct.default_dim // 8)],
            limit=5,
            anns_field="bin_vec",
            output_fields=["id"],
            search_params={"metric_type": "HAMMING"},
        )[0][0]
        assert len(hits) == 5

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "scalar_index_type,field_name",
        [
            ("INVERTED", "value"),
            ("STL_SORT", "value"),
            ("BITMAP", "id"),
        ],
    )
    def test_milvus_client_external_table_scalar_index(self, scalar_index_type, field_name, minio_env, external_prefix):
        """
        target: test MilvusClient external table scalar index
        method: Create a scalar index on an external collection field
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix)

        index_params = self.prepare_index_params(
            client,
        )[0]
        index_params.add_index(field_name="embedding", index_type="AUTOINDEX", metric_type="L2")
        index_params.add_index(field_name=field_name, index_type=scalar_index_type)
        self.create_index(client, coll, index_params)

        self.load_collection(client, coll)
        assert self.query_count(client, coll) == ct.default_nb

        idx_list = self.list_indexes(client, collection_name=coll)[0]
        log.info(f"[{scalar_index_type}] list_indexes: {idx_list}")
        field_indexes = self.list_indexes(client, collection_name=coll, field_name=field_name)[0]
        assert field_indexes, f"{scalar_index_type} index missing for field {field_name}: {idx_list}"
        index_info = self.describe_index(client, collection_name=coll, index_name=str(field_indexes[0]))[0]
        assert index_info.get("field_name") == field_name, f"unexpected scalar index field: {index_info}"
        assert index_info.get("index_type") == scalar_index_type, f"unexpected scalar index type: {index_info}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_drop_and_recreate_index(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table drop and recreate index
        method: Drop the vector index, then recreate with different params
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(client, minio_env, external_prefix)
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == ct.default_nb

        self.release_collection(client, coll)
        # Drop index by name (Milvus auto-assigns or uses field name)
        idx_list = self.list_indexes(client, collection_name=coll)[0]
        target = next((n for n in idx_list if "embedding" in str(n)), "embedding")
        self.drop_index(client, collection_name=coll, index_name=str(target))

        # Recreate with HNSW
        self.add_vector_index(client, coll, "embedding", "HNSW", "IP", params={"M": 16})
        self.load_collection(client, coll)

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=3,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits) == 3

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_list_and_describe_index(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table list and describe index
        method: verify list and describe index
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(client, minio_env, external_prefix)

        indexes = self.list_indexes(client, collection_name=coll)[0]
        assert len(indexes) >= 1, f"expected at least 1 index, got {indexes}"
        log.info(f"list_indexes: {indexes}")

        name = str(indexes[0])
        info = self.describe_index(client, collection_name=coll, index_name=name)[0]
        log.info(f"describe_index({name}) -> {info}")
        assert info is not None


# ============================================================
# 4. Blocked Write Operations (DML + DDL)
# ============================================================


class TestMilvusClientExternalTableWriteBlocked(ExternalTableTestBase):
    """DML and unsupported DDL should be rejected on external collections."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "op_name,err_msg",
        [
            ("insert", "not supported for external collection"),
            ("upsert", "not supported for external collection"),
            ("delete", "not supported for external collection"),
            ("flush", "not supported for external collection"),
            ("create_partition", "not supported for external collection"),
            ("drop_partition", "not supported for external collection"),
            ("compact", "not supported for external collection"),
            ("add_collection_field", "requires external_field mapping"),
            ("truncate_collection", "not supported on external collections"),
        ],
        ids=[
            "insert",
            "upsert",
            "delete",
            "flush",
            "create_partition",
            "drop_partition",
            "compact",
            "add_collection_field",
            "truncate_collection",
        ],
    )
    def test_milvus_client_external_table_write_operation_rejected(self, op_name, err_msg, minio_env, external_prefix):
        """
        target: test MilvusClient external table write operation rejected
        method: DML, partition, and unsupported DDL operations are blocked on external collections
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)
        check_items = {ct.err_code: 1100, ct.err_msg: err_msg}
        if op_name == "insert":
            self.insert(
                client,
                collection_name=coll,
                data=[
                    {
                        "id": 99999,
                        "value": 1.0,
                        "embedding": [0.0] * ct.default_dim,
                    }
                ],
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        elif op_name == "upsert":
            self.upsert(
                client,
                collection_name=coll,
                data=[
                    {
                        "__virtual_pk__": 0,
                        "id": 0,
                        "value": 0.0,
                        "embedding": [0.0] * ct.default_dim,
                    }
                ],
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        elif op_name == "delete":
            self.delete(
                client, collection_name=coll, filter="id >= 0", check_task=CheckTasks.err_res, check_items=check_items
            )
        elif op_name == "flush":
            self.flush(client, collection_name=coll, check_task=CheckTasks.err_res, check_items=check_items)
        elif op_name == "create_partition":
            self.create_partition(
                client,
                collection_name=coll,
                partition_name="p1",
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        elif op_name == "drop_partition":
            self.drop_partition(
                client,
                collection_name=coll,
                partition_name="_default",
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        elif op_name == "compact":
            self.compact(client, collection_name=coll, check_task=CheckTasks.err_res, check_items=check_items)
        elif op_name == "add_collection_field":
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name="new_field",
                data_type=DataType.INT64,
                nullable=True,
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        elif op_name == "truncate_collection":
            self.truncate_collection(
                client,
                collection_name=coll,
                check_task=CheckTasks.err_res,
                check_items=check_items,
            )
        log.info(f"[{op_name}] correctly rejected")

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_truncate_collection_rejected_keeps_external_source(
        self, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table truncate collection rejected keeps external source (milvus#49343)
        method: milvus#49343: truncate_collection is forbidden for external collections
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)
        before = self.describe_collection(client, coll)[0]
        self.truncate_collection(
            client,
            collection_name=coll,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "external"},
        )
        after = self.describe_collection(client, coll)[0]
        assert after.get("external_source") == before.get("external_source")
        assert after.get("external_spec") == before.get("external_spec")

        self.release_collection(client, coll)
        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == 50


# ============================================================
# 5. Refresh semantics + job management
# ============================================================


class TestMilvusClientExternalTableRefresh(ExternalTableTestBase):
    """External refresh: basic, incremental, atomic source override, concurrent, jobs."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_basic_picks_up_data(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh basic picks up data
        method: Initial refresh sees uploaded data; uploading more grows count
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = self.prepare_loaded_basic_collection(
            client,
            minio_env,
            external_prefix,
            filename="part0.parquet",
            num_rows=ct.default_nb,
        )
        ext_key = external_prefix["key"]
        assert self.query_count(client, coll) == ct.default_nb

        # Append more data, re-refresh, require release+load.
        self.release_collection(client, coll)
        upload_basic_data(
            minio_client, cfg, ext_key, filename="part1.parquet", num_rows=ct.default_nb, start_id=ct.default_nb
        )
        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)

        assert self.query_count(client, coll) == ct.default_nb * 2

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_incremental_add_remove(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh incremental add remove
        method: Add a file, remove a file — row count tracks fragment changes
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        for idx, start in enumerate([0, 500]):
            upload_parquet(
                minio_client, cfg["bucket"], f"{ext_key}/data_{idx}.parquet", gen_basic_parquet_bytes(500, start)
            )

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == 1000

        self.release_collection(client, coll)
        minio_client.remove_object(cfg["bucket"], f"{ext_key}/data_1.parquet")
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data_2.parquet", gen_basic_parquet_bytes(300, 2000))
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        assert self.query_count(client, coll) == 800
        assert len(self.query(client, coll, filter="id >= 0 && id < 500", output_fields=["id"])[0]) == 500
        assert len(self.query(client, coll, filter="id >= 500 && id < 1000", output_fields=["id"])[0]) == 0
        assert len(self.query(client, coll, filter="id >= 2000 && id < 2300", output_fields=["id"])[0]) == 300

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_override_source(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh override source
        method: refresh(external_source=NEW) atomically rebinds the collection
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_key = external_prefix["key"]

        key_a, key_b = f"{ext_key}/src_a", f"{ext_key}/src_b"
        url_a = build_external_source(cfg, key_a)
        url_b = build_external_source(cfg, key_b)
        upload_parquet(minio_client, cfg["bucket"], f"{key_a}/data.parquet", gen_basic_parquet_bytes(100, 0))
        upload_parquet(minio_client, cfg["bucket"], f"{key_b}/data.parquet", gen_basic_parquet_bytes(100, 5000))

        expected_spec = build_external_spec(cfg)
        schema = _build_basic_schema(self, client, url_a, ext_spec=expected_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        ids_a = sorted(r["id"] for r in self.query(client, coll, filter="id >= 0", output_fields=["id"], limit=200)[0])
        assert ids_a == list(range(0, 100))

        self.release_collection(client, coll)
        self.refresh_and_wait(client, coll, external_source=url_b, external_spec=expected_spec)
        self.load_collection(client, coll)

        ids_b = sorted(r["id"] for r in self.query(client, coll, filter="id >= 0", output_fields=["id"], limit=200)[0])
        assert ids_b == list(range(5000, 5100))

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == url_b, (
            f"override source was not persisted: {info.get('external_source')!r}"
        )
        assert_external_spec_persisted(info.get("external_spec"), expected_spec, "override external_spec")

        fresh_client = self._client()
        fresh_info = fresh_client.describe_collection(coll)
        assert fresh_info.get("external_source") == url_b, (
            f"fresh client sees stale source: {fresh_info.get('external_source')!r}"
        )
        assert_external_spec_persisted(fresh_info.get("external_spec"), expected_spec, "fresh external_spec")

        self.release_collection(client, coll)
        self.refresh_and_wait(client, coll)
        self.load_collection(client, coll)
        ids_reuse = sorted(
            r["id"] for r in self.query(client, coll, filter="id >= 0", output_fields=["id"], limit=200)[0]
        )
        assert ids_reuse == list(range(5000, 5100)), "reuse refresh reverted to the pre-override source"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_failed_refresh_override_keeps_previous_data_and_spec(
        self, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table failed refresh override keeps previous data and spec
        method: A failed source override must not publish new metadata or drop old data
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_key = external_prefix["key"]

        good_key = f"{ext_key}/good"
        good_url = build_external_source(cfg, good_key)
        expected_spec = build_external_spec(cfg)
        upload_basic_data(minio_client, cfg, good_key, num_rows=100, start_id=0)

        schema = _build_basic_schema(self, client, good_url, ext_spec=expected_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert sorted(
            r["id"] for r in self.query(client, coll, filter="id >= 0", output_fields=["id"], limit=100)[0]
        ) == list(range(100))

        self.release_collection(client, coll)
        missing_bucket = f"nosuchbucket-{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
        bad_url = f"s3://{cfg['address']}/{missing_bucket}/external/path/"
        self.refresh_and_expect_failed(
            client,
            coll,
            timeout=60,
            external_source=bad_url,
            external_spec=expected_spec,
            reason_terms=("bucket", "nosuchbucket", "no_such_bucket"),
        )

        info = self.describe_collection(client, coll)[0]
        assert info.get("external_source") == good_url, (
            f"failed refresh override polluted external_source: {info.get('external_source')!r}"
        )
        assert_external_spec_persisted(info.get("external_spec"), expected_spec, "failed override external_spec")

        self.load_collection(client, coll)
        ids = sorted(r["id"] for r in self.query(client, coll, filter="id >= 0", output_fields=["id"], limit=100)[0])
        assert ids == list(range(100)), f"old data unavailable after failed override: {ids[:10]}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_refresh_second_concurrent_returns_existing_or_rejects(
        self, minio_env, external_prefix
    ):
        """
        target: verify duplicate external table refresh behavior (milvus#49231)
        method: submit two back-to-back refreshes and inspect the first job if the second creates a new job
        expected: reject/reuse while active, or create a new job only after the first job is terminal
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_large_parquet_with_row_groups(20_000, 0, row_group_size=500),
        )

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        job_first = self.refresh_external_collection(client, collection_name=coll)[0]
        second_result, second_succeeded = self.refresh_external_collection(
            client,
            collection_name=coll,
            check_task=CheckTasks.check_nothing,
        )

        first_progress = self.wait_refresh_progress(client, job_first)
        assert first_progress.state == "RefreshCompleted"

        if second_succeeded:
            if second_result != job_first:
                second_progress = self.wait_refresh_progress(client, second_result)
                assert second_progress.state == "RefreshCompleted", (
                    f"second refresh job {second_result} ended in {second_progress.state}: {second_progress.reason}"
                )
                assert first_progress.end_time <= second_progress.start_time, (
                    "duplicate refresh jobs overlapped: "
                    f"first={job_first} (end_time={first_progress.end_time}), "
                    f"second={second_result} (start_time={second_progress.start_time})"
                )
        else:
            assert second_result.code == 703, second_result
            assert "in progress" in second_result.message, second_result
            assert str(job_first) in second_result.message, second_result

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_list_refresh_jobs(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table list refresh jobs
        method: After refreshes, list_refresh_external_collection_jobs returns them
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", gen_basic_parquet_bytes(100, 0))

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        job_id = self.refresh_and_wait(client, coll)
        jobs = self.list_refresh_external_collection_jobs(client, collection_name=coll)[0]
        assert len(jobs) >= 1, f"expected ≥1 job, got {jobs}"
        job_ids = [j.job_id for j in jobs]
        assert job_id in job_ids, f"job {job_id} missing from {job_ids}"
        log.info(f"refresh jobs: {[(j.job_id, j.state) for j in jobs]}")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "num_files,rows_per_file",
        [
            (1, 500),  # single large file
            (5, 100),  # small uniform files
            (10, 50),  # many tiny files
        ],
        ids=["1x500", "5x100", "10x50"],
    )
    def test_milvus_client_external_table_refresh_many_files(
        self, num_files, rows_per_file, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table refresh many files
        method: Refresh aggregates rows correctly across many parquet files in one prefix
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        # Upload num_files sibling parquet files at <prefix>/file_<n>.parquet
        for idx in range(num_files):
            upload_parquet(
                minio_client,
                cfg["bucket"],
                f"{ext_key}/file_{idx:03d}.parquet",
                gen_basic_parquet_bytes(rows_per_file, idx * rows_per_file),
            )

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        total = num_files * rows_per_file
        assert self.query_count(client, coll) == total

        # Spot-check a row from each file survived ingestion
        for idx in range(num_files):
            first_id = idx * rows_per_file
            rows = self.query(
                client,
                coll,
                filter=f"id == {first_id}",
                output_fields=["id", "value"],
            )[0]
            assert len(rows) == 1, f"row id={first_id} missing after refresh"
            assert abs(rows[0]["value"] - first_id * 1.5) < 1e-4

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "case_name", ["non_existent_collection", "normal_collection"], ids=["non_existent", "normal"]
    )
    def test_milvus_client_external_table_refresh_invalid_target_rejected(self, case_name):
        """
        target: test MilvusClient external table refresh invalid target rejected
        method: Refresh on a non-existent or normal collection must fail at RPC
        expected: behavior matches the case assertion.
        """
        client = self._client()
        if case_name == "non_existent_collection":
            coll = "non_existent_xyz"
        else:
            coll = cf.gen_collection_name_by_testcase_name()
            schema = self.create_schema(
                client,
            )[0]
            self.add_field(schema, "id", DataType.INT64, is_primary=True)
            self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=4)
            self.create_collection(client, collection_name=coll, schema=schema)
        err_hint = "collection" if case_name == "non_existent_collection" else "external"
        self.refresh_external_collection(
            client,
            collection_name=coll,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: err_hint},
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_empty_source_behavior(self, external_prefix):
        """
        target: test MilvusClient external table refresh empty source behavior
        method: Refresh on an empty external source — accepted job either completes with 0 rows or fails with a clear reason
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url = external_prefix["url"]
        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        job_id = self.refresh_external_collection(client, collection_name=coll)[0]
        progress = self.wait_refresh_progress(client, job_id, timeout=60)
        assert progress.state in ("RefreshCompleted", "RefreshFailed"), (
            f"empty-source refresh stuck in {progress.state} (expected terminal state)"
        )
        log.info(f"empty-source refresh terminal state={progress.state}")

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_empty_external_source_rejected_or_failed(self, external_prefix):
        """
        target: test MilvusClient external table refresh empty external source rejected or failed (milvus#49230)
        method: milvus#49230: external_source="" must not leave refresh Pending forever
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = _build_basic_schema(self, client, external_prefix["url"])
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_external_collection(
            client,
            coll,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "both provided or both omitted"},
            external_source="",
            external_spec=build_external_spec(),
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "fmt",
        BASIC_FORMATS,
        ids=BASIC_FORMAT_IDS,
    )
    def test_milvus_client_external_table_refresh_zero_row_format_terminal(self, fmt, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh zero row format terminal (milvus#49225)
        method: milvus#49225: 0-row external files must not crash or hang refresh
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        source, ext_spec = write_basic_format_dataset(
            fmt,
            minio_client,
            cfg,
            ext_url,
            ext_key,
            batches=[(0, 0)],
        )
        schema = _build_basic_schema(self, client, source, ext_spec=ext_spec)

        self.create_collection(client, collection_name=coll, schema=schema)
        job_id = self.refresh_external_collection(client, collection_name=coll)[0]
        progress = self.wait_refresh_progress(client, job_id, timeout=60)
        assert progress.state in ("RefreshCompleted", "RefreshFailed"), (
            f"[{fmt}] zero-row refresh stuck in {progress.state}"
        )

        if progress.state == "RefreshCompleted":
            self.index_and_load(client, coll)
            assert self.query_count(client, coll) == 0
        else:
            assert progress.reason, f"[{fmt}] failed zero-row refresh should expose a reason"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_nonexistent_bucket_fails_terminal(self, minio_env):
        """
        target: test MilvusClient external table refresh nonexistent bucket fails terminal (milvus#49233)
        method: milvus#49233: NoSuchBucket must fail terminally, not retry forever
        expected: behavior matches the case assertion.
        """
        _minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        missing_bucket = f"nosuchbucket-{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
        ext_url = f"s3://{cfg['address']}/{missing_bucket}/external/path/"

        schema = _build_basic_schema(self, client, ext_url, ext_spec=build_external_spec(cfg))
        self.create_collection(client, collection_name=coll, schema=schema)
        job_id, progress = self.refresh_and_expect_failed(
            client,
            coll,
            timeout=60,
            reason_terms=("bucket", "no_such_bucket", "nosuchbucket"),
        )
        assert progress.state == "RefreshFailed", f"NoSuchBucket refresh should fail terminally, got {progress.state}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_refresh_schema_mismatch_caught_eventually(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh schema mismatch caught eventually
        method: verify refresh schema mismatch caught eventually
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_basic_data(minio_client, cfg, ext_key, num_rows=100)

        # Mismatched mappings — parquet has columns id/value/embedding;
        # the schema points at wrong_col_a/wrong_col_b.
        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "x", DataType.INT64, external_field="wrong_col_a")
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="wrong_col_b")

        self.create_collection(client, collection_name=coll, schema=schema)

        job_id = self.refresh_external_collection(client, collection_name=coll)[0]

        progress = self.wait_refresh_progress(client, job_id, timeout=60, return_on_reason=True)
        if progress.state == "RefreshFailed" or progress.reason:
            log.info(f"refresh caught the mismatch: state={progress.state}, reason={progress.reason}")
            return

        # Refresh accepted; the mismatch must surface at create_index/load/query.
        idx = self.prepare_index_params(client)[0]
        idx.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        self.create_index(client, coll, idx)
        self.load_collection(client, coll, timeout=60)
        self.query(
            client,
            coll,
            filter="x == 0",
            output_fields=["x"],
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "wrong_col"},
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_case_mismatched_external_fields_rejected(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table case mismatched external fields rejected (milvus#49232)
        method: milvus#49232: case-mismatched parquet column names must not load silently
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_basic_data(minio_client, cfg, ext_key, num_rows=50)

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="ID")
        self.add_field(schema, "value", DataType.FLOAT, external_field="Value")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="Embedding")

        self.create_collection(client, collection_name=coll, schema=schema)

        job_id = self.refresh_external_collection(client, collection_name=coll)[0]
        progress = self.wait_refresh_progress(client, job_id, timeout=60)
        if progress.state == "RefreshFailed":
            return
        assert progress.state == "RefreshCompleted", f"case-mismatch refresh stuck in {progress.state}"

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name="embedding", index_type="AUTOINDEX", metric_type="L2")
        self.create_index(client, coll, index_params)
        self.load_collection(
            client,
            coll,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "Embedding"},
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_schemaless_reader_extra_columns_ignored(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table schemaless reader extra columns ignored
        method: Parquet has 9 scalar columns plus embedding; the external schema only projects 3 of them
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        nb = 100
        # gen_all_scalar_parquet_bytes writes id + 9 scalars + embedding.
        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_all_scalar_parquet_bytes(nb, 0),
        )

        # Project only id, val_int32, embedding — the other 7 scalar columns
        # exist in the file but are not declared in the schema.
        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "val_int32", DataType.INT32, external_field="val_int32")
        self.add_field(schema, "embedding", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="embedding")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb

        res = self.query(client, coll, filter="id == 5", output_fields=["id", "val_int32"])[0]
        assert len(res) == 1
        assert res[0]["id"] == 5
        assert res[0]["val_int32"] == 5 * 7  # value_fn for val_int32 was i*7

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_refresh_scans_flat_prefix_only(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh scans flat prefix only
        method: verify refresh scans flat prefix only
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        # 3 files directly under the prefix — should be ingested
        flat_files = [
            ("flat_a.parquet", 100, 0),
            ("flat_b.parquet", 100, 100),
            ("flat_c.parquet", 100, 200),
        ]
        for name, nrows, start_id in flat_files:
            upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/{name}", gen_basic_parquet_bytes(nrows, start_id))

        # 2 files inside subdirs — should be ignored by refresh
        nested_files = [
            ("year=2025/month=01/nested_a.parquet", 100, 10000),
            ("subdir/nested_b.parquet", 100, 20000),
        ]
        for rel, nrows, start_id in nested_files:
            upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/{rel}", gen_basic_parquet_bytes(nrows, start_id))

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)

        # Only the 3 flat files should count (300 rows), not the 2 nested
        assert self.query_count(client, coll) == 300

        # Nested-file id ranges must be absent
        for _, _, start_id in nested_files:
            got = self.query(
                client,
                coll,
                filter=f"id >= {start_id} && id < {start_id + 100}",
                output_fields=["id"],
                limit=200,
            )[0]
            assert len(got) == 0, f"ids [{start_id}..{start_id + 100}) unexpectedly present (subdir ingested)"


# ============================================================
# 6. DQL — query / search / hybrid_search / iterators / get / pagination
# ============================================================


class TestMilvusClientExternalTableDQL(ExternalTableTestBase):
    """Read-side operations on external collections."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("fmt,representation", _EXTERNAL_SPARSE_INVALID_LAYOUTS)
    def test_milvus_client_external_precomputed_sparse_invalid(self, minio_env, external_prefix, fmt, representation):
        """A malformed source row must fail refresh with conversion context."""
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        if representation == "map":
            column = pa.array([{3: -1.0}], type=pa.map_(pa.int32(), pa.float32()))
        elif representation == "struct":
            column = pa.array(
                [{"indices": [3], "values": [-1.0]}],
                type=pa.struct([("indices", pa.list_(pa.int32())), ("values", pa.list_(pa.float32()))]),
            )
        else:
            column = pa.array([b"\x00"], type=pa.binary())
        _write_external_sparse_dataset(fmt, minio_client, cfg, external_prefix["key"], pa.table({"sparse": column}))
        schema = self.create_schema(
            client, external_source=external_prefix["url"], external_spec=build_external_spec(cfg, fmt=fmt)
        )[0]
        self.add_field(schema, "sparse", DataType.SPARSE_FLOAT_VECTOR, external_field="sparse")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_expect_failed(client, coll, reason_terms=("invalid external sparse vector",))

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("fmt,representation", _EXTERNAL_SPARSE_LAYOUTS)
    @pytest.mark.parametrize("add_after_create", [False, True], ids=["create", "add-field"])
    def test_milvus_client_external_precomputed_sparse(
        self, minio_env, external_prefix, fmt, representation, add_after_create
    ):
        """Compare external sparse search, hybrid search and take with inserted data."""
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        reference = f"{coll}_reference"
        count = 32
        sparse = [None, {}] + [{17: float(i + 1), 3: 0.5} for i in range(2, count)]
        dense = [[float(i), 1.0, 0.0, 0.0] for i in range(count)]
        if representation == "map":
            column = pa.array(sparse, type=pa.map_(pa.int64(), pa.float64()))
        else:
            column = pa.array(
                [None if row is None else {"indices": list(row), "values": list(row.values())} for row in sparse],
                type=pa.struct([("indices", pa.list_(pa.int64())), ("values", pa.list_(pa.float64()))]),
            )
        table = pa.table(
            {
                "id": pa.array(range(count), type=pa.int64()),
                "dense": pa.array(dense, type=pa.list_(pa.float32())),
                "sparse": column,
            }
        )
        _write_external_sparse_dataset(fmt, minio_client, cfg, external_prefix["key"], table)

        schema = self.create_schema(
            client, external_source=external_prefix["url"], external_spec=build_external_spec(cfg, fmt=fmt)
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "dense", DataType.FLOAT_VECTOR, dim=4, external_field="dense")
        if not add_after_create:
            self.add_field(schema, "sparse", DataType.SPARSE_FLOAT_VECTOR, external_field="sparse")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        if add_after_create:
            initial_index = self.prepare_index_params(client)[0]
            initial_index.add_index(field_name="dense", index_type="FLAT", metric_type="L2")
            self.create_index(client, coll, initial_index)
            self.load_collection(client, coll)
            assert self.query_count(client, coll) == count
            self.release_collection(client, coll)
            self.add_collection_field(
                client,
                collection_name=coll,
                field_name="sparse",
                data_type=DataType.SPARSE_FLOAT_VECTOR,
                nullable=True,
                external_field="sparse",
            )
            self.refresh_and_wait(client, coll)

        normal = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        self.add_field(normal, "id", DataType.INT64, is_primary=True)
        self.add_field(normal, "dense", DataType.FLOAT_VECTOR, dim=4)
        self.add_field(normal, "sparse", DataType.SPARSE_FLOAT_VECTOR, nullable=True)
        self.create_collection(client, collection_name=reference, schema=normal)
        self.insert(client, reference, [{"id": i, "dense": dense[i], "sparse": sparse[i]} for i in range(count)])
        for name in (coll, reference):
            idx = self.prepare_index_params(client)[0]
            if name != coll or not add_after_create:
                idx.add_index(field_name="dense", index_type="FLAT", metric_type="L2")
            idx.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="IP")
            self.create_index(client, name, idx)
            self.load_collection(client, name)

        def search(name):
            return self.search(
                client,
                name,
                data=[{17: 1.0}],
                anns_field="sparse",
                search_params={"metric_type": "IP"},
                limit=10,
                output_fields=["id", "sparse"],
                consistency_level="Strong",
            )[0][0]

        expected = search(reference)
        actual = search(coll)
        assert [hit["entity"]["id"] for hit in actual] == [hit["entity"]["id"] for hit in expected]
        assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in expected])
        assert [hit["entity"]["sparse"] for hit in actual] == [hit["entity"]["sparse"] for hit in expected]

        # Exercise nullable and empty rows in raw query output, not just index hits.
        def query(name):
            rows = self.query(
                client,
                name,
                filter="id >= 0",
                output_fields=["id", "sparse"],
                consistency_level="Strong",
            )[0]
            return sorted([{"id": row["id"], "sparse": row["sparse"]} for row in rows], key=lambda row: row["id"])

        assert query(coll) == query(reference)
        requests = [
            AnnSearchRequest(data=[[4.1, 1.0, 0.0, 0.0]], anns_field="dense", limit=10, param={"metric_type": "L2"}),
            AnnSearchRequest(data=[{17: 1.0}], anns_field="sparse", limit=10, param={"metric_type": "IP"}),
        ]
        results = []
        for name in (coll, reference):
            hits = self.hybrid_search(
                client,
                name,
                reqs=requests,
                ranker=RRFRanker(),
                limit=6,
                output_fields=["id"],
                consistency_level="Strong",
            )[0][0]
            results.append({hit["entity"]["id"]: hit["distance"] for hit in hits})
        assert results[0] == pytest.approx(results[1])
        self.release_collection(client, coll)
        self.load_collection(client, coll)
        assert query(coll) == query(reference)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "filter_expr,expected",
        [
            ("", ct.default_nb),
            ("id < 10", 10),
            ("id >= 100 && id < 150", 50),
            ("value > 0.0 && id < 50", 49),  # value=1.5*id, id==0 excluded
            ("id in [0, 1, 2, 3, 99]", 5),
        ],
    )
    def test_milvus_client_external_table_query_filter(self, filter_expr, expected, minio_env, external_prefix):
        """
        target: test MilvusClient external table query filter
        method: Scalar filters return the expected row count
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix)

        if filter_expr == "":
            assert self.query_count(client, coll) == expected
        else:
            res = self.query(client, coll, filter=filter_expr, output_fields=["id"], limit=ct.default_nb)[0]
            assert len(res) == expected

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("metric", ["L2", "IP", "COSINE"])
    def test_milvus_client_external_table_search_metric(self, metric, minio_env, external_prefix):
        """
        target: test MilvusClient external table search metric
        method: Search under each metric returns topK with correctly ordered distances
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(
            client,
            minio_env,
            external_prefix,
            index_type="FLAT",
            metric_type=metric,
        )
        self.load_collection(client, coll)

        hits = self.search(
            client,
            coll,
            data=_float_vectors([0], ct.default_dim).tolist(),
            limit=5,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits) == 5
        distances = [h["distance"] for h in hits]
        if metric == "L2":
            assert distances == sorted(distances)
        else:
            assert distances == sorted(distances, reverse=True)
        expected_top_id = ct.default_nb - 1 if metric == "IP" else 0
        assert hits[0]["id"] == expected_top_id, (
            f"{metric} top hit mismatch: got id={hits[0]['id']}, expected {expected_top_id}"
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_search_with_scalar_filter(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table search with scalar filter
        method: Vector search combined with scalar filter (hybrid via `search(filter=...)`)
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix)

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=10,
            anns_field="embedding",
            output_fields=["id"],
            filter="id >= 50 && id < 100",
        )[0][0]
        assert len(hits) == 10
        assert all(50 <= h["id"] < 100 for h in hits), f"filter violated: {[h['id'] for h in hits]}"

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_client_external_table_text_embedding_function_search(
        self,
        minio_env,
        external_prefix,
        tei_endpoint,
    ):
        """
        target: test external table TextEmbedding function output search
        method: refresh a Parquet-backed external collection with doc -> dense TextEmbedding, index/load, and search
        expected: dense FloatVector function output is searchable and retrievable
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        dim = 768
        phrases = [
            "machine learning models process large datasets",
            "vector databases store high dimensional embeddings",
            "distributed systems handle concurrent requests",
            "natural language processing enables text understanding",
            "cloud computing provides elastic infrastructure",
        ]
        num_files = 5
        rows_per_file = 200
        nb = num_files * rows_per_file

        for file_idx in range(num_files):
            upload_parquet(
                minio_client,
                cfg["bucket"],
                f"{ext_key}/data{file_idx}.parquet",
                gen_text_embedding_function_parquet_bytes(rows_per_file, file_idx * rows_per_file, phrases),
            )

        schema = self.create_schema(
            client,
            external_source=ext_url,
            external_spec=build_external_spec(cfg),
        )[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "doc", DataType.VARCHAR, max_length=1024, external_field="doc")
        self.add_field(schema, "dense", DataType.FLOAT_VECTOR, dim=dim)
        schema.add_function(
            Function(
                name="tei_fn",
                function_type=FunctionType.TEXTEMBEDDING,
                input_field_names=["doc"],
                output_field_names=["dense"],
                params={"provider": "TEI", "endpoint": tei_endpoint},
            )
        )
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        stats = self.get_collection_stats(client, coll)[0]
        assert stats.get("row_count") == nb

        self.add_vector_index(client, coll, "dense", "FLAT", "L2")
        self.load_collection(client, coll)

        for class_id, phrase in enumerate(phrases):
            hits = self.search(
                client,
                coll,
                data=[phrase],
                limit=10,
                anns_field="dense",
                output_fields=["id"],
                search_params={"metric_type": "L2"},
            )[0][0]
            assert len(hits) == 10
            hit_ids = [hit["id"] for hit in hits]
            matched = sum(1 for row_id in hit_ids if row_id % len(phrases) == class_id)
            min_matched = max(1, len(hits) // len(phrases))
            assert matched >= min_matched, (
                f"TextEmbedding search for {phrase!r} returned {matched}/{len(hits)} same-class ids: {hit_ids}"
            )

        take_hits = self.search(
            client,
            coll,
            data=[phrases[0]],
            limit=5,
            anns_field="dense",
            output_fields=["id", "dense"],
            search_params={"metric_type": "L2"},
        )[0][0]
        dense_values = [hit.get("entity", hit).get("dense") for hit in take_hits]
        assert all(vec is not None for vec in dense_values), f"dense output missing from hits: {take_hits}"
        assert all(len(vec) == dim for vec in dense_values), f"dense output dim mismatch: {dense_values}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_hybrid_search_multi_vector(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table hybrid search multi vector
        method: hybrid_search over two vector fields with RRF reranker
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_parquet(
            minio_client, cfg["bucket"], f"{ext_key}/data.parquet", gen_multi_vector_parquet_bytes(ct.default_nb, 0)
        )

        schema = self.create_schema(client, external_source=ext_url, external_spec=build_external_spec(cfg))[0]
        self.add_field(schema, "id", DataType.INT64, external_field="id")
        self.add_field(schema, "value", DataType.FLOAT, external_field="value")
        self.add_field(schema, "dense_vec", DataType.FLOAT_VECTOR, dim=ct.default_dim, external_field="dense_vec")
        self.add_field(schema, "bin_vec", DataType.BINARY_VECTOR, dim=ct.default_dim, external_field="bin_vec")
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        idx = self.prepare_index_params(
            client,
        )[0]
        idx.add_index(field_name="dense_vec", index_type="AUTOINDEX", metric_type="L2")
        idx.add_index(field_name="bin_vec", index_type="BIN_FLAT", metric_type="HAMMING")
        self.create_index(client, coll, idx)
        self.load_collection(client, coll)

        req1 = AnnSearchRequest(
            data=[[0.0] * ct.default_dim],
            anns_field="dense_vec",
            limit=10,
            param={"metric_type": "L2"},
        )
        req2 = AnnSearchRequest(
            data=[b"\x00" * (ct.default_dim // 8)],
            anns_field="bin_vec",
            limit=10,
            param={"metric_type": "HAMMING"},
        )
        hits = self.hybrid_search(
            client,
            collection_name=coll,
            reqs=[req1, req2],
            ranker=RRFRanker(),
            limit=5,
            output_fields=["id"],
        )[0]
        assert len(hits) == 1 and len(hits[0]) == 5, f"hybrid_search returned {hits}"
        ids = [h["id"] for h in hits[0]]
        assert len(set(ids)) == len(ids), f"hybrid_search returned duplicate ids: {ids}"
        assert all(0 <= row_id < ct.default_nb for row_id in ids), f"hybrid_search ids out of range: {ids}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_query_iterator(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table query iterator
        method: query_iterator lazily paginates through rows in batch_size chunks
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)

        it = self.query_iterator(
            client,
            collection_name=coll,
            filter="id >= 0",
            batch_size=50,
            output_fields=["id"],
        )[0]
        total = 0
        while True:
            batch = it.next()
            if not batch:
                break
            total += len(batch)
            assert len(batch) <= 50
        it.close()
        assert total == ct.default_nb, f"iterator yielded {total}, expected {ct.default_nb}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_search_iterator(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table search iterator
        method: search_iterator lazily paginates vector search results
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)

        it = self.search_iterator(
            client,
            collection_name=coll,
            data=[[0.0] * ct.default_dim],
            anns_field="embedding",
            batch_size=20,
            limit=80,
            output_fields=["id"],
        )[0]
        total = 0
        while True:
            batch = it.next()
            if not batch:
                break
            total += len(batch)
        it.close()
        assert total == 80, f"iterator yielded {total}, expected 80"

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_get_by_virtual_pk(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table get by virtual pk
        method: get() by virtual PK returns the requested rows
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)

        # Resolve virtual PKs of the first 5 rows via query
        first_five = self.query(
            client,
            coll,
            filter="id >= 0 && id < 5",
            output_fields=["id", "__virtual_pk__"],
            limit=5,
        )[0]
        vpks = [r["__virtual_pk__"] for r in first_five]
        assert len(vpks) == 5

        fetched = self.get(client, collection_name=coll, ids=vpks, output_fields=["id"])[0]
        assert len(fetched) == 5
        assert {r["id"] for r in fetched} == {r["id"] for r in first_five}

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_pagination_offset_limit(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table pagination offset limit
        method: query(offset=..., limit=...) paginates correctly
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)

        page1 = self.query(client, coll, filter="id >= 0", output_fields=["id"], offset=0, limit=10)[0]
        page2 = self.query(client, coll, filter="id >= 0", output_fields=["id"], offset=10, limit=10)[0]
        assert len(page1) == 10 and len(page2) == 10
        ids1 = {r["id"] for r in page1}
        ids2 = {r["id"] for r in page2}
        assert ids1.isdisjoint(ids2), "paginated pages should not overlap"
        assert all(0 <= row_id < 50 for row_id in ids1 | ids2), f"paginated ids out of range: {ids1 | ids2}"


# ============================================================
# 7. Lifecycle: alias, release/reload, drop+recreate
# ============================================================


class TestMilvusClientExternalTableLifecycle(ExternalTableTestBase):
    """Alias lifecycle and coarse lifecycle edges."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_alias_create_alter_drop(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table alias create alter drop
        method: Alias can be created, rebound, and dropped for external collections
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll_a = cf.gen_collection_name_by_testcase_name() + "_a"
        coll_b = cf.gen_collection_name_by_testcase_name() + "_b"
        ext_key = external_prefix["key"]
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/a/data.parquet", gen_basic_parquet_bytes(30, 0))
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/b/data.parquet", gen_basic_parquet_bytes(40, 10000))

        url_a = build_external_source(cfg, f"{ext_key}/a")
        url_b = build_external_source(cfg, f"{ext_key}/b")
        schema_a = _build_basic_schema(self, client, url_a)
        schema_b = _build_basic_schema(self, client, url_b)
        self.create_collection(client, collection_name=coll_a, schema=schema_a)
        self.create_collection(client, collection_name=coll_b, schema=schema_b)

        alias = f"alias_{random.randint(10000, 99999)}"
        self.refresh_and_wait(client, coll_a)
        self.refresh_and_wait(client, coll_b)
        self.index_and_load(client, coll_a)
        self.index_and_load(client, coll_b)

        self.create_alias(client, collection_name=coll_a, alias=alias)
        via_alias_a = self.query(client, alias, filter="id >= 0", output_fields=["id"], limit=100)[0]
        assert len(via_alias_a) == 30

        self.alter_alias(client, collection_name=coll_b, alias=alias)
        via_alias_b = self.query(client, alias, filter="id >= 0", output_fields=["id"], limit=100)[0]
        assert len(via_alias_b) == 40
        assert all(r["id"] >= 10000 for r in via_alias_b)

        self.drop_alias(client, alias=alias)
        self.query(
            client,
            alias,
            filter="id >= 0",
            output_fields=["id"],
            limit=1,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "collection"},
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_refresh_requires_release_to_see_new_data(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table refresh requires release to see new data
        method: Without release+load, queries still see pre-refresh data
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = self.prepare_loaded_basic_collection(
            client,
            minio_env,
            external_prefix,
            filename="part0.parquet",
            num_rows=100,
        )
        ext_key = external_prefix["key"]
        assert self.query_count(client, coll) == 100

        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/part1.parquet", gen_basic_parquet_bytes(100, 100))
        self.refresh_and_wait(client, coll)

        stale = self.query_count(client, coll)
        assert stale == 100, f"without release+load expected 100, got {stale}"

        self.release_collection(client, coll)
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == 200

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_concurrent_query_during_refresh_release_load(
        self, minio_env, external_prefix
    ):
        """
        target: test MilvusClient external table concurrent query during refresh release load
        method: Continuous query thread keeps running while the main thread uploads a new file, refreshes, releases, and reloads
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = self.prepare_loaded_basic_collection(
            client,
            minio_env,
            external_prefix,
            filename="data0.parquet",
            num_rows=500,
        )
        ext_key = external_prefix["key"]
        assert self.query_count(client, coll) == 500

        # Upload a new file and submit refresh while the old loaded snapshot is still queryable.
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data1.parquet", gen_basic_parquet_bytes(300, 500))
        job_id = self.refresh_external_collection(client, collection_name=coll)[0]
        assert self.query_count(client, coll) == 500, "loaded snapshot should remain stable during refresh"
        progress = self.wait_refresh_progress(client, job_id)
        assert progress.state == "RefreshCompleted", f"refresh job {job_id} did not complete: {progress}"
        self.release_collection(client, coll)
        self.load_collection(client, coll)
        assert self.query_count(client, coll) == 800, "release+load should publish refreshed snapshot"

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_file_deleted_then_reload(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table file deleted then reload
        method: Delete a source parquet file (without a refresh), then release+load
        expected: reload fails because the published refresh metadata still references the deleted file.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data0.parquet", gen_basic_parquet_bytes(100, 0))
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data1.parquet", gen_basic_parquet_bytes(100, 100))

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == 200

        # Delete a backing file with no refresh in between.
        minio_client.remove_object(cfg["bucket"], f"{ext_key}/data1.parquet")
        log.info("deleted data1.parquet without a follow-up refresh")

        self.release_collection(client, coll)
        self.load_collection(
            client,
            coll,
            timeout=10,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1, ct.err_msg: "wait for loading collection timeout"},
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_drop_and_recreate_same_name(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table drop and recreate same name
        method: Drop then recreate with the same name should succeed and serve data
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)
        ext_url = external_prefix["url"]
        assert self.query_count(client, coll) == 50

        self.drop_collection(client, coll)
        assert not self.has_collection(client, coll)[0]

        schema2 = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema2)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == 50


# ============================================================
# 8. Cross-bucket external sources
# ============================================================


class TestMilvusClientExternalTableCrossBucket(ExternalTableTestBase):
    """External data living in a separate MinIO bucket from Milvus's own."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_cross_bucket_source(self, minio_env):
        """
        target: test MilvusClient external table cross bucket source
        method: End-to-end refresh/load/query against a different bucket
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        cross_bucket = "external-cross-bucket"
        if not minio_client.bucket_exists(cross_bucket):
            minio_client.make_bucket(cross_bucket)

        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        key_prefix = f"external-e2e-cross/{coll}"
        nb = 500
        for i in range(2):
            upload_parquet(
                minio_client,
                cross_bucket,
                f"{key_prefix}/data{i}.parquet",
                gen_basic_parquet_bytes(nb, i * nb),
            )
        external_source = f"s3://{cfg['address']}/{cross_bucket}/{key_prefix}/"
        schema = _build_basic_schema(
            self,
            client,
            external_source,
            ext_spec=build_external_spec(cfg),
        )
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        assert self.query_count(client, coll) == nb * 2
        log.info(f"cross-bucket: {nb * 2} rows loaded from {cross_bucket} while milvus uses {cfg['bucket']}")
        cleanup_minio_prefix(minio_client, cross_bucket, f"{key_prefix}/")


# ============================================================
# 9. Parquet compression codecs
# ============================================================


class TestMilvusClientExternalTableParquetCodecs(ExternalTableTestBase):
    """Parquet compression codec compatibility for external collections.

    Milvus's bundled Arrow needs `arrow:with_snappy=True` and
    `arrow:with_lz4=True` (added in Part8-1/4 #49061). If either is
    dropped or rebuilt without codec support, compressed parquet
    silently breaks at query time. This test guards against regressions.
    """

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("codec", ["snappy", "lz4", "gzip", "zstd", "none"])
    def test_milvus_client_external_table_parquet_codec_readable(self, codec, minio_env, external_prefix):
        """
        target: test MilvusClient external table parquet codec readable
        method: Upload a parquet compressed with `codec`, refresh, query the count back
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name() + f"_{codec}"
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        nb = 256
        # pyarrow accepts 'NONE' (uppercase) for uncompressed; lowercase 'none' fails.
        pq_codec = "NONE" if codec == "none" else codec
        data = gen_parquet_bytes_with_codec(nb, 0, pq_codec)
        upload_parquet(minio_client, cfg["bucket"], f"{ext_key}/data.parquet", data)

        schema = _build_basic_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        count = self.query_count(client, coll)
        assert count == nb, f"codec={codec}: expected {nb}, got {count}"
        log.info(f"codec={codec}: {nb} rows round-tripped")


# ============================================================
# 10. Read-only / admin operations allowed on external collections
# ============================================================


class TestMilvusClientExternalTableReadOps(ExternalTableTestBase):
    """Operations normal collections support that should also work on
    external collections: stats, state, partitions, segments, rename,
    refresh_load, property alter/drop, database scoping."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "op_name",
        [
            "list_partitions",
            "get_collection_stats",
            "get_partition_stats",
            "list_segments",
            "refresh_load",
        ],
        ids=[
            "list_partitions",
            "get_collection_stats",
            "get_partition_stats",
            "list_segments",
            "refresh_load",
        ],
    )
    def test_milvus_client_external_table_read_operation(self, op_name, minio_env, external_prefix):
        """
        target: test MilvusClient external table read operation
        method: Read/admin operations supported by normal collections work on external collections
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix)

        if op_name == "list_partitions":
            parts = self.list_partitions(client, collection_name=coll)[0]
            assert list(parts) == ["_default"], f"expected only _default, got {parts}"
            assert self.has_partition(client, collection_name=coll, partition_name="_default")[0] is True
            assert self.has_partition(client, collection_name=coll, partition_name="nonexistent_xyz")[0] is False
        elif op_name == "get_collection_stats":
            stats = self.get_collection_stats(client, collection_name=coll)[0]
            log.info(f"collection stats: {stats}")
            row_count = int(stats.get("row_count", 0))
            assert row_count == ct.default_nb, f"expected row_count={ct.default_nb}, got {row_count}"
        elif op_name == "get_partition_stats":
            stats = self.get_partition_stats(client, collection_name=coll, partition_name="_default")[0]
            log.info(f"partition stats: {stats}")
            row_count = int(stats.get("row_count", 0))
            assert row_count == ct.default_nb
        elif op_name == "list_segments":
            persistent = self.list_persistent_segments(client, collection_name=coll)[0]
            assert persistent is not None
            log.info(f"persistent segments (len={len(list(persistent))}): {persistent}")
        elif op_name == "refresh_load":
            self.refresh_load(client, collection_name=coll)
            assert self.query_count(client, coll) == ct.default_nb

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_get_load_state_transitions(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table get load state transitions
        method: get_load_state reports Loaded after load, NotLoad after release
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)

        # Before load
        state = self.get_load_state(client, collection_name=coll)[0]
        log.info(f"[pre-load] state={state}")
        assert "not" in str(state).lower() or "notload" in str(state).lower().replace("_", "")

        # After load
        self.load_collection(client, coll)
        state2 = self.get_load_state(client, collection_name=coll)[0]
        log.info(f"[post-load] state={state2}")
        assert "load" in str(state2).lower() and "not" not in str(state2).lower().split("state")[-1]

        # After release
        self.release_collection(client, coll)
        state3 = self.get_load_state(client, collection_name=coll)[0]
        log.info(f"[post-release] state={state3}")
        assert "not" in str(state3).lower() or "notload" in str(state3).lower().replace("_", "")

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_partition_load_release_default(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table partition load release default
        method: verify partition load release default
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_indexed_basic_collection(client, minio_env, external_prefix, num_rows=ct.default_nb)

        self.load_partitions(client, collection_name=coll, partition_names=["_default"])
        assert self.query_count(client, coll) == ct.default_nb

        self.release_partitions(client, collection_name=coll, partition_names=["_default"])
        state = self.get_load_state(client, collection_name=coll)[0]
        log.info(f"state after release_partitions: {state}")

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_rename_collection(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table rename collection
        method: rename_collection should succeed; new name answers queries
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix, num_rows=50)
        new_name = coll + "_renamed"
        self.rename_collection(client, old_name=coll, new_name=new_name)

        assert not self.has_collection(client, coll)[0]
        assert self.has_collection(client, new_name)[0]
        assert self.query_count(client, new_name) == 50

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_alter_and_drop_collection_description(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table alter and drop collection description
        method: alter_collection_properties(description=...) surfaces via describe; drop_collection_properties removes the property key
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_refreshed_basic_collection(client, minio_env, external_prefix, num_rows=20)
        self.alter_collection_properties(
            client,
            collection_name=coll,
            properties={"collection.description": "ext-table description"},
        )

        desc = self.describe_collection(client, coll)[0]
        props = desc.get("properties") or {}
        log.info(f"after alter: properties={props}, description={desc.get('description')}")
        desc_value = desc.get("description") or props.get("collection.description")
        assert desc_value == "ext-table description", f"description was not updated: {desc}"

        self.drop_collection_properties(
            client,
            collection_name=coll,
            property_keys=["collection.description"],
        )
        desc_after_drop = self.describe_collection(client, coll)[0]
        props_after_drop = desc_after_drop.get("properties") or {}
        assert desc_after_drop.get("description") == "ext-table description", (
            f"description should remain top-level collection metadata: {desc_after_drop}"
        )
        assert "collection.description" not in props_after_drop, (
            f"collection.description property should not be persisted in properties: {desc_after_drop}"
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_drop_index_property(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table drop index property
        method: drop_index_properties removes mmap.enabled that was set earlier
        expected: behavior matches the case assertion.
        """
        client = self._client()
        coll = self.prepare_loaded_basic_collection(client, minio_env, external_prefix)
        self.release_collection(client, coll)
        self.alter_index_properties(
            client,
            collection_name=coll,
            index_name="embedding",
            properties={"mmap.enabled": True},
        )

        info = self.describe_index(client, collection_name=coll, index_name="embedding")[0]
        assert str(info.get("mmap.enabled", "")).lower() == "true"

        self.drop_index_properties(
            client,
            collection_name=coll,
            index_name="embedding",
            property_keys=["mmap.enabled"],
        )

        info2 = self.describe_index(client, collection_name=coll, index_name="embedding")[0]
        log.info(f"after drop mmap property: {info2}")
        # Property should be absent or default "false"
        assert str(info2.get("mmap.enabled", "false")).lower() in ("false", "")

    @pytest.mark.tags(CaseLabel.L2)
    def test_milvus_client_external_table_external_collection_in_custom_database(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table external collection in custom database
        method: Create an external collection inside a non-default database
        expected: behavior matches the case assertion.
        """
        client = self._client()
        db_name = f"ext_db_{random.randint(10000, 99999)}"

        self.create_database(client, db_name=db_name)

        coll = cf.gen_collection_name_by_testcase_name()
        self.use_database(client, db_name=db_name)
        self.prepare_loaded_basic_collection(
            client,
            minio_env,
            external_prefix,
            num_rows=30,
            collection_name=coll,
        )
        assert self.query_count(client, coll) == 30

        dbs = self.list_databases(
            client,
        )[0]
        assert db_name in list(dbs)

        self.drop_collection(client, coll)
        self.use_database(client, db_name="default")
        self.drop_database(client, db_name=db_name)


# ============================================================
# 9. External file formats — parquet / lance-table / iceberg-table
# ============================================================


class TestMilvusClientExternalTableFormats(ExternalTableTestBase):
    """Coverage for the `external_spec.format` string values."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("fmt", BASIC_FORMATS, ids=BASIC_FORMAT_IDS)
    def test_milvus_client_external_table_basic_format_matrix(self, fmt, minio_env, external_prefix):
        """
        target: test MilvusClient external table basic format matrix
        method: Every format uses the shared writer/spec/source registry
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        batches = [(idx * FORMAT_ROWS_PER_FILE, FORMAT_ROWS_PER_FILE) for idx in range(FORMAT_NUM_FILES)]
        source, ext_spec = write_basic_format_dataset(
            fmt,
            minio_client,
            cfg,
            ext_url,
            ext_key,
            batches,
        )
        schema = _build_basic_schema(self, client, source, ext_spec=ext_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        self.index_and_load(client, coll)
        _assert_basic_format_rows(self, client, coll, fmt, batches)

        hits = self.search(
            client,
            coll,
            data=[[0.0] * ct.default_dim],
            limit=3,
            anns_field="embedding",
            output_fields=["id"],
        )[0][0]
        assert len(hits) == 3
        assert all(0 <= hit["id"] < FORMAT_TOTAL_ROWS for hit in hits), f"[{fmt}] invalid search ids: {hits}"


# ============================================================
# 10. Full-matrix coverage: every DataType × every Index × every Format
# ============================================================


class TestMilvusClientExternalTableFullMatrix(ExternalTableTestBase):
    """End-to-end coverage of every supported DataType × Index combination
    on every external file format. A single collection per format carries
    21 fields wired to 8 scalar indexes + 9 vector indexes (4 FloatVector
    variants for AUTOINDEX/FLAT/HNSW/IVF_FLAT, plus Float16/BFloat16/
    Int8/Binary vectors with their canonical indexes)."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_full_matrix_parquet(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table full matrix parquet
        method: Parquet × full DataType × full Index matrix
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        upload_parquet(
            minio_client,
            cfg["bucket"],
            f"{ext_key}/data.parquet",
            gen_full_matrix_parquet_bytes(FULL_MATRIX_NB, 0),
        )
        schema = build_full_matrix_schema(self, client, ext_url)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        create_full_matrix_indexes(self, client, coll)
        self.load_collection(client, coll)
        _full_matrix_assert_basic(self, client, coll, FULL_MATRIX_NB)

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_full_matrix_lance(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table full matrix lance
        method: Lance × full DataType × full Index matrix
        expected: behavior matches the case assertion.
        """
        import tempfile

        import lance

        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        columns = _full_matrix_arrow_columns(FULL_MATRIX_NB, 0)
        table = pa.table(columns)

        with tempfile.TemporaryDirectory(prefix="ext_lance_fm_") as tmpdir:
            local_path = os.path.join(tmpdir, "dataset.lance")
            lance.write_dataset(table, local_path)
            for root, _dirs, files in os.walk(local_path):
                for fname in files:
                    absolute = os.path.join(root, fname)
                    relative = os.path.relpath(absolute, local_path)
                    minio_client.fput_object(
                        cfg["bucket"],
                        f"{ext_key}/{relative}",
                        absolute,
                    )

        schema = build_full_matrix_schema(
            self,
            client,
            ext_url,
            ext_spec=build_external_spec(cfg, fmt="lance-table"),
        )
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        create_full_matrix_indexes(self, client, coll)
        self.load_collection(client, coll)
        _full_matrix_assert_basic(self, client, coll, FULL_MATRIX_NB)

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_full_matrix_vortex(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table full matrix vortex
        method: Vortex × full DataType × full Index matrix
        expected: behavior matches the case assertion.
        """
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_url, ext_key = external_prefix["url"], external_prefix["key"]

        table = pa.table(
            _full_matrix_arrow_columns(
                FULL_MATRIX_NB,
                0,
                vortex_compatible=True,
            )
        )
        write_vortex_table(minio_client, cfg["bucket"], f"{ext_key}/data.vortex", table)
        schema = build_full_matrix_schema(
            self,
            client,
            ext_url,
            ext_spec=build_external_spec(cfg, fmt="vortex"),
        )
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        create_full_matrix_indexes(self, client, coll)
        self.load_collection(client, coll)
        _full_matrix_assert_basic(self, client, coll, FULL_MATRIX_NB)

    @pytest.mark.tags(CaseLabel.L1)
    def test_milvus_client_external_table_full_matrix_iceberg(self, minio_env, external_prefix):
        """
        target: test MilvusClient external table full matrix iceberg
        method: Iceberg × full DataType × full Index matrix
        expected: behavior matches the case assertion.
        """
        _minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        ext_key = external_prefix["key"]

        snapshot_id, ext_url = _build_iceberg_full_matrix_table(
            ext_key,
            cfg,
            num_rows=FULL_MATRIX_NB,
        )
        ext_spec = build_external_spec(
            cfg,
            fmt="iceberg-table",
            snapshot_id=int(snapshot_id),
        )
        schema = build_iceberg_full_matrix_schema(self, client, ext_url, ext_spec)
        self.create_collection(client, collection_name=coll, schema=schema)
        self.refresh_and_wait(client, coll)
        create_iceberg_full_matrix_indexes(self, client, coll)
        self.load_collection(client, coll)
        _iceberg_full_matrix_assert(self, client, coll, FULL_MATRIX_NB)


class TestExternalNoRawData(ExternalTableTestBase):
    mode = "external.no_raw_data_mode"
    frozen = "external.no_raw_data_frozen"
    locator = "__source_location__"
    pk = "__virtual_pk__"
    dim = 16
    row_group_size = 97

    def _no_raw_schema(self, client, source, spec, extra_fields=False):
        schema = client.create_schema(external_source=source, external_spec=spec)
        schema.add_field("oracle_id", DataType.INT64, external_field="oracle_id")
        schema.add_field("cold_marker", DataType.INT64, external_field="cold_marker")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="embedding")
        if extra_fields:
            schema.add_field("geo", DataType.GEOMETRY, external_field="geo")
            schema.add_field("caption", DataType.VARCHAR, max_length=128, external_field="caption")
        return schema

    def _write_no_raw_source(
        self,
        minio_env,
        prefix,
        files,
        null_every=16,
        extra_fields=False,
        extra_embedding=False,
        first_id=0,
    ):
        minio_client, cfg = minio_env
        rng = np.random.default_rng(42527 + first_id)
        oracle = {}
        for name, row_count in files:
            key = f"{prefix['key']}/{name}"
            ids = list(range(first_id, first_id + row_count))
            vectors = rng.normal(size=(row_count, self.dim)).astype(np.float32).tolist()
            vectors = [None if row % null_every == 0 else vector for row, vector in enumerate(vectors)]
            columns = {
                "oracle_id": pa.array(ids, type=pa.int64()),
                "cold_marker": pa.array(ids, type=pa.int64()),
                # Variable-length Arrow lists preserve null rows across Parquet round trips.
                "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
            }
            if extra_fields:
                columns["geo"] = pa.array(["POINT (10 20)"] * row_count)
                columns["caption"] = pa.array([f"retained candidate {row_id}" for row_id in ids])
            if extra_embedding:
                columns["extra_embedding"] = columns["embedding"]
            buf = io.BytesIO()
            pq.write_table(pa.table(columns), buf, row_group_size=self.row_group_size)
            upload_parquet(minio_client, cfg["bucket"], key, buf.getvalue())
            response = minio_client.get_object(cfg["bucket"], key)
            try:
                actual = pq.read_table(io.BytesIO(response.read()), columns=["oracle_id", "embedding"])
            finally:
                response.close()
                response.release_conn()
            assert actual.to_pydict() == {"oracle_id": ids, "embedding": vectors}
            oracle[key.encode()] = actual.to_pylist()
            first_id += row_count
        return oracle

    def _physical_row(self, locator, source, oracle):
        uri = urlsplit(locator)
        source_uri = urlsplit(source)
        assert uri.scheme == source_uri.scheme
        assert uri.netloc == source_uri.netloc
        assert not uri.query and not uri.username and not uri.password
        _, bucket, path = uri.path.split("/", 2)
        assert bucket == source_uri.path.split("/", 2)[1]
        assert path.isascii() and " " not in path
        key = unquote_to_bytes(path)
        match = re.fullmatch(r"row=(0|[1-9][0-9]*)", uri.fragment)
        assert match, locator
        row = int(match[1])
        assert key in oracle and row < len(oracle[key]), locator
        return key, row

    def _bind_physical_row(self, client, coll, source, oracle, key, row):
        marker = oracle[key][row]["oracle_id"]
        rows = client.query(coll, filter=f"oracle_id == {marker}", output_fields=[self.pk, self.locator], timeout=30)
        assert len(rows) == 1, (marker, rows)
        assert set(rows[0]) == {self.pk, self.locator}
        assert self._physical_row(rows[0][self.locator], source, oracle) == (key, row)
        return rows[0][self.pk]

    def _ann(self, client, coll, query_vectors, search_params):
        return client.search(
            coll,
            data=query_vectors,
            anns_field="embedding",
            limit=5,
            output_fields=[self.locator],
            search_params={"metric_type": "L2", "params": search_params},
            timeout=30,
        )

    def _ann_rows(self, results, source, oracle, query_vectors, exact_scores):
        assert len(results) == len(query_vectors)
        batches = []
        for query, hits in zip(query_vectors, results):
            assert len(hits) == 5
            batch = {}
            for hit in hits:
                pk = hit.id
                assert isinstance(pk, int)
                key, row = self._physical_row(hit["entity"][self.locator], source, oracle)
                vector = oracle[key][row]["embedding"]
                assert vector is not None, (key, row)
                assert pk not in batch
                score = hit["distance"]
                assert math.isfinite(score)
                if exact_scores:
                    delta = np.asarray(query, dtype=np.float32) - np.asarray(vector, dtype=np.float32)
                    expected = float(np.dot(delta, delta))
                    # Cardinal HNSW uses quantized L2 (~1e-2 drift vs FP32); IVF_FLAT stays within 1e-5.
                    tol = 5e-2 if exact_scores == "hnsw" else 1e-5
                    assert score == pytest.approx(expected, rel=tol, abs=tol)
                batch[pk] = (key, row, score)
            batches.append(batch)
        return batches

    def _assert_same_ann(self, actual, expected):
        assert len(actual) == len(expected)
        for new_hits, old_hits in zip(actual, expected):
            assert new_hits.keys() == old_hits.keys()
            for pk, (key, row, score) in old_hits.items():
                assert new_hits[pk][:2] == (key, row)
                assert new_hits[pk][2] == pytest.approx(score)

    def _assert_split_segments(self, client, coll, oracle, min_segments: int = 1):
        segments = client.list_loaded_segments(coll)
        seg_ids = {segment.segment_id for segment in segments}
        assert len(seg_ids) >= min_segments, seg_ids
        assert sum(segment.num_rows for segment in segments) == sum(map(len, oracle.values()))
        assert all(segment.index_id > 0 for segment in segments)
        return segments

    def _add_scalar_index(self, client, collection_name, field_name, index_type="INVERTED"):
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name=field_name, index_type=index_type)
        self.create_index(client, collection_name, index_params)

    def _wait_index_finished(self, client, collection_name, index_name, timeout=120):
        deadline = time.time() + timeout
        while time.time() < deadline:
            desc = client.describe_index(collection_name, index_name)
            if (
                desc.get("state") == "Finished"
                and desc.get("pending_index_rows", -1) == 0
                and desc.get("total_rows", 0) > 0
                and desc.get("indexed_rows", 0) == desc.get("total_rows", 0)
            ):
                return desc
            if desc.get("state") == "Failed":
                raise AssertionError(f"Index {index_name} failed on {collection_name}: {desc}")
            time.sleep(0.5)
        raise TimeoutError(
            f"Index {index_name} did not finish on {collection_name}: {client.describe_index(collection_name, index_name)}"
        )

    def _freeze_collection(self, client, coll, wait_indexes=(), retry_not_ready=False, timeout=120):
        for index_name in wait_indexes:
            self._wait_index_finished(client, coll, index_name, timeout=timeout)
        if not retry_not_ready:
            client.alter_collection_properties(coll, {self.frozen: "true"})
            return
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            try:
                client.alter_collection_properties(coll, {self.frozen: "true"})
                return
            except MilvusException as exc:
                last_err = exc
                if not re.search(r"not built yet|still active|still building|not finished yet", str(exc), re.I):
                    raise
                time.sleep(0.5)
        raise TimeoutError(f"Freeze did not become ready on {coll}: {last_err}")

    def _remove_source_and_cold_reload(self, client, coll, minio_env, prefix, oracle):
        minio_client, cfg = minio_env
        for key in oracle:
            minio_client.remove_object(cfg["bucket"], key.decode())
        remaining = minio_client.list_objects(cfg["bucket"], prefix=f"{prefix['key']}/", recursive=True)
        assert list(remaining) == []
        client.release_collection(coll)
        self.load_collection(client, coll)

    def _prepare_source_removal(
        self,
        minio_env,
        external_prefix,
        index_type,
        index_params,
        search_params,
        exact_scores,
        file_rows=768,
    ):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name(module_index=2)
        files = (("raw #? %20 雪.parquet", file_rows), ("raw #?   雪.parquet", file_rows))
        oracle = self._write_no_raw_source(minio_env, external_prefix, files[:1])
        source = external_prefix["url"]
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        # Keep the first file's segments and create separate segments for the new file.
        oracle.update(self._write_no_raw_source(minio_env, external_prefix, files[1:], first_id=file_rows))
        self.refresh_and_wait(client, coll)
        if index_params:
            self.add_vector_index(client, coll, index_type=index_type, params=index_params)
        else:
            self.add_vector_index(client, coll, index_type=index_type)
        self._add_scalar_index(client, coll, "oracle_id")
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"))
        self.load_collection(client, coll)
        segments = self._assert_split_segments(client, coll, oracle, min_segments=2)
        query_vectors = [rows[row]["embedding"] for rows in oracle.values() for row in (3, 511, 513, 767)]
        before = self._ann_rows(
            self._ann(client, coll, query_vectors, search_params), source, oracle, query_vectors, exact_scores
        )
        bound = {}
        for key, rows in oracle.items():
            boundaries = {0, 1, len(rows) - 1}
            for start in range(self.row_group_size, len(rows), self.row_group_size):
                boundaries.update((start - 1, start))
            for row in sorted(boundaries):
                if row < len(rows):
                    bound[key, row] = self._bind_physical_row(client, coll, source, oracle, key, row)
        for hits in before:
            for pk, (key, row, _) in hits.items():
                if (key, row) not in bound:
                    bound[key, row] = self._bind_physical_row(client, coll, source, oracle, key, row)
                assert bound[key, row] == pk, (key, row, pk)
        minio_client, cfg = minio_env
        for key in oracle:
            minio_client.remove_object(cfg["bucket"], key.decode())
        remaining = minio_client.list_objects(cfg["bucket"], prefix=f"{external_prefix['key']}/", recursive=True)
        assert list(remaining) == []
        return client, coll, source, oracle, query_vectors, before, segments

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "index_type,index_params,search_params,exact_scores",
        [
            pytest.param("HNSW", {"M": 16, "efConstruction": 64}, {"ef": 128}, "hnsw", id="hnsw"),
            pytest.param(
                "HNSW_SQ",
                {"M": 16, "efConstruction": 64, "sq_type": "SQ4U", "refine": True, "refine_type": "FP16"},
                {"ef": 128},
                False,
                id="hnsw-sq",
            ),
            pytest.param("AUTOINDEX", {}, {}, False, id="autoindex"),
            pytest.param("IVF_FLAT", {"nlist": 4}, {"nprobe": 4}, True, id="ivf-flat"),
            pytest.param("IVF_SQ8", {"nlist": 4}, {"nprobe": 4}, False, id="ivf-sq8"),
            pytest.param("IVF_PQ", {"nlist": 4, "m": 4, "nbits": 4}, {"nprobe": 4}, False, id="ivf-pq"),
            pytest.param("DISKANN", {}, {"search_list": 32}, False, id="diskann"),
        ],
    )
    def test_search_after_removing_parquet(
        self,
        minio_env,
        external_prefix,
        index_type,
        index_params,
        search_params,
        exact_scores,
    ):
        client, coll, source, oracle, queries, before, _ = self._prepare_source_removal(
            minio_env, external_prefix, index_type, index_params, search_params, exact_scores
        )
        client.release_collection(coll)
        self.load_collection(client, coll)
        after = self._ann_rows(self._ann(client, coll, queries, search_params), source, oracle, queries, exact_scores)
        self._assert_same_ann(after, before)
        self.refresh_and_expect_failed(client, coll)
        after_refresh = self._ann_rows(
            self._ann(client, coll, queries, search_params), source, oracle, queries, exact_scores
        )
        self._assert_same_ann(after_refresh, before)

    def _prepare_public_contract(self, minio_env, prefix, remove_source=False):
        client = self._client()
        coll = cf.gen_unique_str("no_raw_contract")
        source = prefix["url"]
        oracle = self._write_no_raw_source(minio_env, prefix, (("contract.parquet", 64),))
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"))
        self.load_collection(client, coll)
        if remove_source:
            self._remove_source_and_cold_reload(client, coll, minio_env, prefix, oracle)
        return client, coll, oracle

    @pytest.mark.tags(CaseLabel.L1)
    def test_sdk_projection(self, minio_env, external_prefix):
        client, coll, oracle = self._prepare_public_contract(minio_env, external_prefix, remove_source=True)
        key = next(iter(oracle))
        query = oracle[key][1]["embedding"]
        pk = self._bind_physical_row(client, coll, external_prefix["url"], oracle, key, 1)
        results = client.get(coll, ids=[pk], output_fields=[self.locator])
        assert len(results) == 1 and set(results[0]) == {self.pk, self.locator}
        location = results[0][self.locator]
        assert self._physical_row(location, external_prefix["url"], oracle) == (key, 1)
        # The SDK fills the omitted Get projection with a wildcard.
        with pytest.raises(MilvusException, match="allows only the primary key"):
            client.get(coll, ids=[pk])
        assert client.get(coll, ids=[pk], output_fields=[self.pk]) == [{self.pk: pk}]
        assert client.query(coll, filter="oracle_id == 1", output_fields=[self.pk]) == [{self.pk: pk}]
        assert client.query(coll, filter="oracle_id == -1", output_fields=[self.locator]) == []
        with pytest.raises(MilvusException, match=r"(?i)no_raw_data|unsupported|source data"):
            client.query(coll, filter="cold_marker >= 0", output_fields=[self.locator])

        search = dict(data=[query], anns_field="embedding", limit=5, search_params={"params": {"ef": 64}})
        default_hits = client.search(coll, **search)[0]
        projected_hits = client.search(coll, output_fields=[self.locator], **search)[0]
        filtered_hits = client.search(coll, filter="oracle_id >= 0", output_fields=[self.locator], **search)[0]
        assert len(default_hits) == len(projected_hits) == len(filtered_hits) == 5
        assert (
            [hit.id for hit in default_hits] == [hit.id for hit in projected_hits] == [hit.id for hit in filtered_hits]
        )
        assert all(not hit.get("entity") for hit in default_hits)
        assert all(set(hit["entity"]) == {self.locator} for hit in projected_hits)
        with pytest.raises(MilvusException, match=r"(?i)no_raw_data|unsupported|source data"):
            client.search(coll, filter="cold_marker >= 0", output_fields=[self.locator], **search)

        ann_request = AnnSearchRequest([query], "embedding", {"metric_type": "L2", "params": {"ef": 64}}, 5)
        hybrid = client.hybrid_search(
            coll, [ann_request, ann_request], RRFRanker(), limit=5, output_fields=[self.locator]
        )[0]
        assert len(hybrid) == 5
        assert {hit.id: hit["entity"][self.locator] for hit in hybrid} == {
            hit.id: hit["entity"][self.locator] for hit in projected_hits
        }
        iterator = client.query_iterator(
            coll, filter="oracle_id in [1, 2, 3]", batch_size=2, output_fields=[self.locator]
        )
        try:
            rows = iterator.next() + iterator.next()
            assert len(rows) == 3 and iterator.next() == []
            assert all(set(row) == {self.pk, self.locator} for row in rows)
            assert {self._physical_row(row[self.locator], external_prefix["url"], oracle) for row in rows} == {
                (key, 1),
                (key, 2),
                (key, 3),
            }
        finally:
            iterator.close()

        search_iterator = client.search_iterator(
            coll, data=[query], anns_field="embedding", batch_size=2, limit=4, output_fields=[self.locator]
        )
        try:
            hits = list(search_iterator.next()) + list(search_iterator.next())
            assert len(hits) == 4 and not search_iterator.next()
            assert len({hit.id for hit in hits}) == len(hits)
            for hit in hits:
                assert set(hit["entity"]) == {self.locator}
                file_key, ordinal = self._physical_row(hit["entity"][self.locator], external_prefix["url"], oracle)
                assert hit.id == self._bind_physical_row(
                    client, coll, external_prefix["url"], oracle, file_key, ordinal
                )
        finally:
            search_iterator.close()

    @pytest.mark.tags(CaseLabel.L1)
    def test_reject_forbidden_outputs(self, minio_env, external_prefix):
        client, coll, oracle = self._prepare_public_contract(minio_env, external_prefix)
        query = next(iter(oracle.values()))[1]["embedding"]
        search = dict(data=[query], anns_field="embedding", limit=5, search_params={"params": {"ef": 64}})
        for fields in (["*"], ["oracle_id"], [self.locator, "embedding"], ["count(*)"]):
            with pytest.raises(MilvusException, match="allows only the primary key"):
                client.query(coll, filter="oracle_id == 1", output_fields=fields)
            with pytest.raises(MilvusException, match="allows only the primary key"):
                client.search(coll, output_fields=fields, **search)
        with pytest.raises(MilvusException, match="group by is not supported"):
            client.search(coll, group_by_field="cold_marker", **search)
        with pytest.raises(MilvusException, match=self.locator):
            client.query(coll, filter=f'{self.locator} == "x"', output_fields=[self.locator])
        with pytest.raises(MilvusException, match=self.locator):
            client.search(coll, order_by_fields=[{"field": self.locator, "order": "asc"}], **search)
        with pytest.raises(MilvusException, match=self.locator):
            client.search(coll, **{**search, "anns_field": self.locator})
        indexes = client.prepare_index_params()
        indexes.add_index(field_name=self.locator, index_type="INVERTED")
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.create_index(coll, indexes)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "mode_value,format_name,ttl_field,supply_builtin,error",
        [
            pytest.param(
                "True", "parquet", None, False, "must be specified once as true or false", id="invalid-boolean"
            ),
            pytest.param("true", "lance-table", None, False, "only supports Parquet", id="non-parquet"),
            pytest.param("true", "parquet", "oracle_id", False, r"ttl[_ ]field", id="invalid-ttl-type"),
            pytest.param("true", "parquet", None, True, "is reserved", id="client-supplied-builtin"),
        ],
    )
    def test_create_rejects_invalid_mode(
        self, minio_env, external_prefix, mode_value, format_name, ttl_field, supply_builtin, error
    ):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        schema = self._no_raw_schema(client, external_prefix["url"], build_external_spec(minio_env[1], fmt=format_name))
        if supply_builtin:
            schema.add_field(self.locator, DataType.VARCHAR, max_length=64, external_field="oracle_id")
        properties = {self.mode: mode_value}
        if ttl_field is not None:
            properties["ttl_field"] = ttl_field
        self.tear_down_collection_names.append(coll)
        with pytest.raises(MilvusException, match=error):
            client.create_collection(coll, schema=schema, properties=properties)
        assert not client.has_collection(coll)

    @pytest.mark.tags(CaseLabel.L1)
    def test_builtin_definition_and_mutation(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_unique_str("no_raw_builtin")
        source = external_prefix["url"]
        self._write_no_raw_source(minio_env, external_prefix, (("contract.parquet", 64),))
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")

        # Mutable build-phase guards: verify each specific guard fires before Freeze.
        locator_indexes = client.prepare_index_params()
        locator_indexes.add_index(field_name=self.locator, index_type="INVERTED")
        with pytest.raises(MilvusException, match=r"(?i)__source_location__|output-only"):
            client.create_index(coll, locator_indexes)
        with pytest.raises(MilvusException, match=r"(?i)ttl[_ ]field"):
            client.alter_collection_properties(coll, {"ttl_field": "oracle_id"})
        with pytest.raises(MilvusException, match=r"(?i)alter field.*not supported|__source_location__"):
            client.alter_collection_field(coll, self.locator, {"max_length": 64})

        # Transition to frozen serving state and verify immutable read-only guards.
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"))
        self.load_collection(client, coll)
        description = client.describe_collection(coll)
        assert description["properties"][self.mode] == "true"
        assert description["properties"][self.frozen] == "true"
        fields = {field["name"]: field for field in description["fields"]}
        locator = fields[self.locator]
        assert locator["type"] == DataType.VARCHAR
        assert locator["field_id"] >= 100
        assert int(locator["params"]["max_length"]) == 8192
        assert not locator.get("is_primary")
        assert not locator.get("auto_id")
        assert not locator.get("nullable")
        assert not locator.get("external_field")
        assert fields[self.pk]["is_primary"]

        # Re-freezing an already frozen collection alone is idempotent.
        client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match="cannot alter external[.]no_raw_data_mode"):
            client.alter_collection_properties(coll, {self.mode: "true"})
        with pytest.raises(MilvusException, match="cannot delete external[.]no_raw_data_mode"):
            client.drop_collection_properties(coll, [self.mode])
        with pytest.raises(MilvusException, match="can only be set to true"):
            client.alter_collection_properties(coll, {self.frozen: "false"})
        with pytest.raises(MilvusException, match="cannot delete external[.]no_raw_data_frozen"):
            client.drop_collection_properties(coll, [self.frozen])
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.alter_collection_properties(coll, {"ttl_field": "oracle_id"})
        with pytest.raises(MilvusException, match=r"(?i)alter field.*not supported|read-only|frozen"):
            client.alter_collection_field(coll, self.locator, {"max_length": 64})
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.drop_index(coll, "embedding")
        after = client.describe_collection(coll)
        assert after["properties"][self.mode] == "true"
        assert after["properties"][self.frozen] == "true"
        assert next(field for field in after["fields"] if field["name"] == self.locator) == locator

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("mode_value", [pytest.param(None, id="absent"), pytest.param("false", id="false")])
    def test_ordinary_same_named_field(self, minio_env, external_prefix, mode_value):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        self._write_no_raw_source(minio_env, external_prefix, (("ordinary.parquet", 64),))
        schema = client.create_schema(
            external_source=external_prefix["url"], external_spec=build_external_spec(minio_env[1])
        )
        schema.add_field(self.locator, DataType.INT64, external_field="oracle_id")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="embedding")
        properties = {} if mode_value is None else {self.mode: mode_value}
        self.create_collection(client, coll, schema=schema, properties=properties)
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self.load_collection(client, coll)
        rows = client.query(coll, filter=f"{self.locator} == 1", output_fields=["*"])
        assert len(rows) == 1 and rows[0][self.locator] == 1
        assert len(rows[0]["embedding"]) == self.dim
        assert client.describe_collection(coll)["properties"].get(self.mode) == mode_value
        with pytest.raises(MilvusException, match="cannot alter external[.]no_raw_data_mode"):
            client.alter_collection_properties(coll, {self.mode: "false"})

    @pytest.mark.tags(CaseLabel.L1)
    def test_partial_load_requires_all_ann_fields(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        spec = build_external_spec(minio_env[1])
        oracle = self._write_no_raw_source(minio_env, external_prefix, (("partial.parquet", 64),), extra_embedding=True)
        schema = self._no_raw_schema(client, source, spec)
        schema.add_field(
            "extra_embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="extra_embedding"
        )
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self.add_vector_index(
            client, coll, vec_field="extra_embedding", index_type="HNSW", params={"M": 16, "efConstruction": 64}
        )
        with pytest.raises(MilvusException, match=r"(?i)zero rows|refresh"):
            client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match=r"(?i)frozen"):
            client.load_collection(coll, timeout=30)

        self.refresh_and_wait(client, coll)
        client.drop_index(coll, index_name="extra_embedding")
        with pytest.raises(MilvusException, match=r"(?i)index"):
            client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match=r"(?i)frozen"):
            client.load_collection(coll, load_fields=[self.pk, "embedding"], timeout=30)
        self.add_vector_index(
            client, coll, vec_field="extra_embedding", index_type="HNSW", params={"M": 16, "efConstruction": 64}
        )
        self._freeze_collection(client, coll, wait_indexes=("embedding", "extra_embedding"))
        self.load_collection(client, coll, load_fields=[self.pk, "embedding"])
        assert client.get_load_state(coll)["state"] == LoadState.Loaded

        # Delete source Parquet and cold-reload with partial load_fields.
        query = next(iter(oracle.values()))[1]["embedding"]
        before = self._ann_rows(
            self._ann(client, coll, [query], {"ef": 64}), source, oracle, [query], exact_scores="hnsw"
        )
        minio_client, cfg = minio_env
        for key in oracle:
            minio_client.remove_object(cfg["bucket"], key.decode())
        assert list(minio_client.list_objects(cfg["bucket"], prefix=f"{external_prefix['key']}/", recursive=True)) == []
        client.release_collection(coll)
        self.load_collection(client, coll, load_fields=[self.pk, "embedding"])
        assert client.get_load_state(coll)["state"] == LoadState.Loaded
        after = self._ann_rows(
            self._ann(client, coll, [query], {"ef": 64}), source, oracle, [query], exact_scores="hnsw"
        )
        self._assert_same_ann(after, before)

    def _http_connection(self, request):
        endpoint = request.config.getoption("--uri")
        if not endpoint:
            host = request.config.getoption("--host")
            port = request.config.getoption("--port")
            endpoint = f"http://{host}:{port}"
        headers = {"Accept-Type-Allow-Int64": "true"}
        token = request.config.getoption("--token")
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return endpoint.rstrip("/"), headers

    @pytest.mark.tags(CaseLabel.L1)
    def test_rest_projection(self, request, minio_env, external_prefix):
        client, coll, oracle = self._prepare_public_contract(minio_env, external_prefix, remove_source=True)
        endpoint, headers = self._http_connection(request)
        source = external_prefix["url"]
        key = next(iter(oracle))
        query = oracle[key][1]["embedding"]
        pk = self._bind_physical_row(client, coll, source, oracle, key, 1)
        search = {"data": [query], "annsField": "embedding", "limit": 3}
        sub_search = {**search, "metricType": "L2", "params": {"ef": 64}}
        calls = (
            ("query", {"filter": "oracle_id == 1"}, 1, False),
            ("get", {"id": [pk]}, 1, False),
            ("search", {**search, "searchParams": {"metricType": "L2", "params": {"ef": 64}}}, 3, True),
            (
                "advanced_search",
                {"search": [sub_search, sub_search], "rerank": {"strategy": "rrf", "params": {"k": 60}}, "limit": 3},
                3,
                True,
            ),
        )
        with requests.Session() as session:
            for action, payload, expected_count, has_distance in calls:
                url = f"{endpoint}/v2/vectordb/entities/{action}"
                body = {"collectionName": coll, **payload}
                response = session.post(url, headers=headers, json=body, timeout=30)
                response.raise_for_status()
                default = response.json()
                assert default["code"] == 0 and len(default["data"]) == expected_count, (action, default)
                # REST Search and Hybrid use the schema's primary field name.
                fields = {self.pk, "distance"} if has_distance else {self.pk}
                assert all(set(row) == fields for row in default["data"]), (action, default)

                projected = session.post(
                    url, headers=headers, json={**body, "outputFields": [self.locator]}, timeout=30
                )
                projected.raise_for_status()
                result = projected.json()
                assert result["code"] == 0 and len(result["data"]) == expected_count, (action, result)
                assert {row[self.pk] for row in result["data"]} == {row[self.pk] for row in default["data"]}
                for row in result["data"]:
                    assert set(row) == fields | {self.locator}
                    file_key, ordinal = self._physical_row(row[self.locator], source, oracle)
                    assert row[self.pk] == self._bind_physical_row(client, coll, source, oracle, file_key, ordinal)
                    if has_distance:
                        assert math.isfinite(row["distance"])
                        assert oracle[file_key][ordinal]["embedding"] is not None

                forbidden = session.post(url, headers=headers, json={**body, "outputFields": ["*"]}, timeout=30)
                forbidden.raise_for_status()
                failure = forbidden.json()
                assert failure["code"] != 0 and "allows only the primary key" in failure["message"], (action, failure)

    @pytest.mark.tags(CaseLabel.L1)
    def test_reject_flat_index(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        self._write_no_raw_source(minio_env, external_prefix, (("flat.parquet", 64),))
        schema = self._no_raw_schema(client, external_prefix["url"], build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="embedding", index_type="FLAT", metric_type="L2")
        with pytest.raises(MilvusException, match=r"(?i)FLAT|unsupported"):
            client.create_index(coll, indexes)
        with pytest.raises(MilvusException, match=r"(?i)index"):
            client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match=r"(?i)frozen"):
            client.load_collection(coll, timeout=30)
        assert client.get_load_state(coll)["state"] != LoadState.Loaded

    @pytest.mark.tags(CaseLabel.L1)
    def test_post_delete_small_segment_scalars_json_text_and_array(self, minio_env, external_prefix):
        client = self._client()
        minio_client, cfg = minio_env
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        nrows = 32
        rng = np.random.default_rng(42528)
        vectors = rng.normal(size=(nrows, self.dim)).astype(np.float32).tolist()
        key = f"{external_prefix['key']}/small_mixed.parquet"
        table = pa.table(
            {
                "id_inv": pa.array(list(range(nrows)), type=pa.int64()),
                "id_sort": pa.array([i * 10 for i in range(nrows)], type=pa.int64()),
                "flag_bmp": pa.array(["alpha" if i % 2 == 0 else "beta" for i in range(nrows)], type=pa.string()),
                "tag_trie": pa.array([f"prefix_{i}" for i in range(nrows)], type=pa.string()),
                "tags": pa.array(
                    [[10, 20] if i % 3 == 0 else [30, 100 + i] for i in range(nrows)], type=pa.list_(pa.int64())
                ),
                "payload": pa.array([json.dumps({"k": i, "arr": [i, i + 1]}) for i in range(nrows)], type=pa.string()),
                "caption": pa.array([f"item candidate {i}" for i in range(nrows)], type=pa.string()),
                "unindexed_col": pa.array(list(range(nrows)), type=pa.int64()),
                "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
            }
        )
        buf = io.BytesIO()
        pq.write_table(table, buf)
        upload_parquet(minio_client, cfg["bucket"], key, buf.getvalue())
        oracle = {key.encode(): [{"id_inv": i, "embedding": vectors[i]} for i in range(nrows)]}

        schema = client.create_schema(external_source=source, external_spec=build_external_spec(cfg))
        schema.add_field("id_inv", DataType.INT64, external_field="id_inv")
        schema.add_field("id_sort", DataType.INT64, external_field="id_sort")
        schema.add_field("flag_bmp", DataType.VARCHAR, max_length=32, external_field="flag_bmp")
        schema.add_field("tag_trie", DataType.VARCHAR, max_length=32, external_field="tag_trie")
        schema.add_field("tags", DataType.ARRAY, element_type=DataType.INT64, max_capacity=8, external_field="tags")
        schema.add_field("payload", DataType.JSON, external_field="payload")
        schema.add_field("caption", DataType.VARCHAR, max_length=128, external_field="caption")
        schema.add_field("unindexed_col", DataType.INT64, external_field="unindexed_col")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, external_field="embedding")
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)

        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="embedding", index_type="AUTOINDEX", metric_type="L2")
        indexes.add_index(field_name="id_inv", index_type="INVERTED")
        indexes.add_index(field_name="id_sort", index_type="STL_SORT")
        indexes.add_index(field_name="flag_bmp", index_type="BITMAP")
        indexes.add_index(field_name="tag_trie", index_type="TRIE")
        indexes.add_index(field_name="tags", index_type="INVERTED")
        self.create_index(client, coll, indexes)
        self._freeze_collection(
            client,
            coll,
            wait_indexes=("embedding", "id_inv", "id_sort", "flag_bmp", "tag_trie", "tags"),
            retry_not_ready=True,
        )
        self.load_collection(client, coll)

        # Delete ALL Parquet objects and cold reload before running queries/searches.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)

        rows = client.query(
            coll,
            filter='id_inv == 6 and id_sort == 60 and flag_bmp == "alpha" and tag_trie like "prefix_6%"',
            output_fields=[self.pk, self.locator],
        )
        assert len(rows) == 1
        assert self._physical_row(rows[0][self.locator], source, oracle) == (key.encode(), 6)

        arr_rows = client.query(coll, filter="ARRAY_CONTAINS(tags, 10)", output_fields=[self.locator])
        assert len(arr_rows) == len([i for i in range(nrows) if i % 3 == 0])

        # ARRAY == [...] on an indexed ARRAY requires raw verification and must
        # fail cleanly with Unsupported (not UnexpectedError / AssertInfo).
        with pytest.raises(MilvusException, match=r"(?i)no_raw_data|unsupported|source data"):
            client.query(coll, filter="tags == [10, 20]", output_fields=[self.locator])

        # Filtered ANN search on AUTOINDEX + indexed scalar after Parquet deletion.
        hits = client.search(
            coll,
            data=[vectors[6]],
            anns_field="embedding",
            filter='flag_bmp == "alpha" and id_sort >= 60',
            limit=3,
            output_fields=[self.locator],
            search_params={"metric_type": "L2", "params": {}},
            timeout=30,
        )[0]
        assert len(hits) == 3
        for hit in hits:
            self._physical_row(hit["entity"][self.locator], source, oracle)

        # JSON key stats (shredding) built before Freeze serves JSON filters
        # after Parquet deletion without reading external source files.
        json_rows = client.query(coll, filter='payload["k"] == 6', output_fields=[self.locator])
        assert len(json_rows) == 1
        assert self._physical_row(json_rows[0][self.locator], source, oracle) == (key.encode(), 6)

        # Unindexed scalar, VarChar, and unsupported array-indexed JSON path
        # expressions fail cleanly without source I/O.
        for expr in ("unindexed_col == 6", 'payload["arr"][0] == 6', 'caption == "item candidate 6"'):
            with pytest.raises(MilvusException, match=r"(?i)no_raw_data|unsupported|source data"):
                client.query(coll, filter=expr, output_fields=[self.locator])

    @pytest.mark.tags(CaseLabel.L1)
    def test_reject_all_null_ann_domain(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        self._write_no_raw_source(minio_env, external_prefix, (("all_null.parquet", 64),), null_every=1)
        schema = self._no_raw_schema(client, external_prefix["url"], build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        indexes = client.prepare_index_params()
        indexes.add_index(
            field_name="embedding", index_type="HNSW", metric_type="L2", params={"M": 16, "efConstruction": 64}
        )
        try:
            client.create_index(coll, indexes, timeout=60)
        except MilvusException as error:
            assert re.search(r"(?i)all.null|zero|no (valid|effective)|empty", str(error)), error
        with pytest.raises(MilvusException, match=r"(?i)ann|index|failed|artifact"):
            client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match=r"(?i)frozen"):
            client.load_collection(coll, timeout=45)
        assert client.get_load_state(coll)["state"] != LoadState.Loaded

    @pytest.mark.tags(CaseLabel.L1)
    def test_rebuild_after_removing_parquet_fails(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        oracle = self._write_no_raw_source(minio_env, external_prefix, (("rebuild.parquet", 64),))
        schema = self._no_raw_schema(client, external_prefix["url"], build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        client.drop_index(coll, "embedding")

        minio_client, cfg = minio_env
        key = next(iter(oracle)).decode()
        minio_client.remove_object(cfg["bucket"], key)
        assert list(minio_client.list_objects(cfg["bucket"], prefix=key)) == []

        indexes = client.prepare_index_params()
        indexes.add_index(
            field_name="embedding", index_type="HNSW", metric_type="L2", params={"M": 16, "efConstruction": 64}
        )
        with pytest.raises(MilvusException, match=r"(?i)parquet|NoSuchKey|not found|does not exist|404"):
            client.create_index(coll, indexes, timeout=120)
        with pytest.raises(MilvusException, match=r"(?i)ann|index|failed"):
            client.alter_collection_properties(coll, {self.frozen: "true"})
        with pytest.raises(MilvusException, match=r"(?i)frozen"):
            client.load_collection(coll, timeout=30)
        assert client.get_load_state(coll)["state"] != LoadState.Loaded

    @pytest.mark.tags(CaseLabel.L1)
    def test_mapped_field_refresh_preserves_locations(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        oracle = self._write_no_raw_source(
            minio_env, external_prefix, (("one.parquet", 513), ("two.parquet", 141)), extra_fields=True
        )
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        builtin_id = next(
            field["field_id"] for field in client.describe_collection(coll)["fields"] if field["name"] == self.locator
        )

        # Build phase allows adding mapped fields, re-refreshing, and creating indexes before freeze.
        client.add_collection_field(
            coll, "mapped_caption", DataType.VARCHAR, nullable=True, max_length=128, external_field="caption"
        )
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        self._add_scalar_index(client, coll, "mapped_caption")
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id", "mapped_caption"))
        self.load_collection(client, coll)
        desc = client.describe_collection(coll)
        assert desc["properties"][self.mode] == "true"
        assert desc["properties"][self.frozen] == "true"
        assert next(field["field_id"] for field in desc["fields"] if field["name"] == self.locator) == builtin_id
        for key, rows in oracle.items():
            for boundary in (0, 96, 97, len(rows) - 1):
                self._bind_physical_row(client, coll, source, oracle, key, boundary)
        rows = client.query(coll, filter='mapped_caption == "retained candidate 1"', output_fields=[self.locator])
        assert len(rows) == 1
        assert self._physical_row(rows[0][self.locator], source, oracle) == (next(iter(oracle)), 1)

        # Delete source Parquet and cold-reload with multi-column-group manifest.
        queries = [rows[1]["embedding"] for rows in oracle.values()]
        before = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 64}), source, oracle, queries, exact_scores="hnsw"
        )
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)
        for key, rows in oracle.items():
            for boundary in (0, 96, 97, len(rows) - 1):
                self._bind_physical_row(client, coll, source, oracle, key, boundary)
        rows = client.query(coll, filter='mapped_caption == "retained candidate 1"', output_fields=[self.locator])
        assert len(rows) == 1
        assert self._physical_row(rows[0][self.locator], source, oracle) == (next(iter(oracle)), 1)
        after = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 64}), source, oracle, queries, exact_scores="hnsw"
        )
        self._assert_same_ann(after, before)

        # Once frozen, further field additions are rejected.
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.add_collection_field(
                coll, "post_freeze_col", DataType.VARCHAR, nullable=True, max_length=128, external_field="caption"
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_fifty_files_share_one_segment(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        files = [(f"part_{number:02d}.parquet", 3 + number % 7) for number in range(50)]
        oracle = self._write_no_raw_source(minio_env, external_prefix, files, null_every=3)
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"))
        self.load_collection(client, coll)
        segments = self._assert_split_segments(client, coll, oracle)
        assert len(segments) == 1
        assert len(oracle) == 50 and sum(map(len, oracle.values())) < 512

        bound = {}
        for key, rows in oracle.items():
            assert rows[0]["embedding"] is None
            for ordinal in (0, len(rows) - 1):
                bound[key, ordinal] = self._bind_physical_row(client, coll, source, oracle, key, ordinal)
        assert len(set(bound.values())) == 100
        assert any(rows[-1]["embedding"] is None for rows in oracle.values())

        queries = [rows[1]["embedding"] for rows in list(oracle.values())[::7]]
        results = self._ann(client, coll, queries, {"ef": 128})
        before = self._ann_rows(results, source, oracle, queries, exact_scores="hnsw")
        for hits in before:
            for pk, (key, ordinal, _) in hits.items():
                if (key, ordinal) not in bound:
                    bound[key, ordinal] = self._bind_physical_row(client, coll, source, oracle, key, ordinal)
                assert pk == bound[key, ordinal]

        # Delete all 50 Parquet files and cold-reload the single packed segment.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)
        for key, rows in oracle.items():
            for ordinal in (0, len(rows) - 1):
                assert self._bind_physical_row(client, coll, source, oracle, key, ordinal) == bound[key, ordinal]
        after = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 128}), source, oracle, queries, exact_scores="hnsw"
        )
        self._assert_same_ann(after, before)

    @pytest.mark.tags(CaseLabel.L1)
    def test_post_delete_mmap_and_frozen_control_guards(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        oracle = self._write_no_raw_source(minio_env, external_prefix, (("mmap_a.parquet", 64), ("mmap_b.parquet", 64)))
        schema = self._no_raw_schema(client, source, build_external_spec(minio_env[1]))
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true", "mmap.enabled": "true"})
        self.refresh_and_wait(client, coll)

        # Build phase allows index property updates and rejects snapshots.
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        client.alter_index_properties(coll, "embedding", {"mmap.enabled": True})
        with pytest.raises(MilvusException, match=r"(?i)snapshot|no-raw-data|not supported"):
            client.create_snapshot(f"{coll}_snap_build", coll)

        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"))
        self.load_collection(client, coll)
        queries = [rows[1]["embedding"] for rows in oracle.values()]
        before = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 64}), source, oracle, queries, exact_scores="hnsw"
        )

        # Delete source Parquet objects and cold-reload with mmap enabled.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)
        after = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 64}), source, oracle, queries, exact_scores="hnsw"
        )
        self._assert_same_ann(after, before)
        for key in oracle:
            self._bind_physical_row(client, coll, source, oracle, key, 1)

        # Frozen collection rejects all mutating control-plane operations cleanly.
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.rename_collection(coll, f"{coll}_renamed")
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.alter_index_properties(coll, "embedding", {"mmap.enabled": False})
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.drop_index_properties(coll, "embedding", ["mmap.enabled"])
        with pytest.raises(MilvusException, match=r"(?i)snapshot|no-raw-data|not supported|read-only|frozen"):
            client.create_snapshot(f"{coll}_snap_frozen", coll)
        with pytest.raises(MilvusException, match=r"(?i)external|read-only|frozen|not supported"):
            client.truncate_collection(coll)
        with pytest.raises(MilvusException, match=r"(?i)external|read-only|frozen|not supported"):
            client.create_partition(coll, "p1")
        with pytest.raises(MilvusException, match=r"(?i)external|read-only|frozen|not supported"):
            client.drop_partition(coll, "_default")
        with pytest.raises(MilvusException, match=r"(?i)parquet"):
            client.refresh_external_collection(
                coll,
                external_source=source,
                external_spec=build_external_spec(minio_env[1], fmt="milvus-table"),
            )
        self.refresh_and_expect_failed(client, coll)

        # Serving state remains intact after rejected mutations.
        after_guards = self._ann_rows(
            self._ann(client, coll, queries, {"ef": 64}), source, oracle, queries, exact_scores="hnsw"
        )
        self._assert_same_ann(after_guards, before)

    @pytest.mark.tags(CaseLabel.L1)
    def test_post_delete_enable_match_text_index(self, minio_env, external_prefix):
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        rng = np.random.default_rng(77101)
        row_count = 64
        key = f"{external_prefix['key']}/text_match.parquet"
        ids = list(range(row_count))
        vectors = rng.normal(size=(row_count, self.dim)).astype(np.float32).tolist()
        captions = []
        for idx in ids:
            if idx % 8 == 0:
                captions.append(None)
            elif idx % 4 == 1:
                captions.append(f"quick brown fox doc {idx}")
            elif idx % 4 == 2:
                captions.append(f"fox jumps swiftly doc {idx}")
            else:
                captions.append(f"lazy amber dog doc {idx}")
        buf = io.BytesIO()
        pq.write_table(
            pa.table(
                {
                    "oracle_id": pa.array(ids, type=pa.int64()),
                    "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
                    "caption": pa.array(captions, type=pa.string()),
                }
            ),
            buf,
        )
        upload_parquet(minio_client, cfg["bucket"], key, buf.getvalue())
        oracle = {
            key.encode(): [{"oracle_id": i, "embedding": v, "caption": c} for i, v, c in zip(ids, vectors, captions)]
        }

        schema = client.create_schema(external_source=source, external_spec=build_external_spec(cfg))
        schema.add_field("oracle_id", DataType.INT64, external_field="oracle_id")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="embedding")
        schema.add_field(
            "caption",
            DataType.VARCHAR,
            max_length=128,
            nullable=True,
            enable_match=True,
            enable_analyzer=True,
            external_field="caption",
        )
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        # Retry Freeze while background TextIndexJob finishes during the build phase.
        self._freeze_collection(client, coll, wait_indexes=("embedding", "oracle_id"), retry_not_ready=True)
        self.load_collection(client, coll)

        # Delete source Parquet and cold-reload to prove TEXT_MATCH / PHRASE_MATCH
        # execute purely from persisted Tantivy text index files.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)

        expected_fox = {i for i, c in enumerate(captions) if c is not None and "fox" in c}
        expected_not_fox = {i for i, c in enumerate(captions) if c is not None and "fox" not in c}
        expected_phrase = {i for i, c in enumerate(captions) if c is not None and "quick brown" in c}

        fox_rows = client.query(
            coll,
            filter='TEXT_MATCH(caption, "fox")',
            output_fields=[self.pk, self.locator],
            limit=row_count,
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle)[1] for r in fox_rows} == expected_fox

        # NOT TEXT_MATCH preserves 3-valued NULL semantics via the text index's
        # null bitmap (NULL rows remain excluded).
        not_fox_rows = client.query(
            coll,
            filter='NOT TEXT_MATCH(caption, "fox")',
            output_fields=[self.pk, self.locator],
            limit=row_count,
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle)[1] for r in not_fox_rows} == expected_not_fox

        phrase_rows = client.query(
            coll,
            filter='PHRASE_MATCH(caption, "quick brown")',
            output_fields=[self.pk, self.locator],
            limit=row_count,
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle)[1] for r in phrase_rows} == expected_phrase

        # Filtered ANN Search with TEXT_MATCH works after deletion.
        hits = client.search(
            coll,
            data=[vectors[1]],
            anns_field="embedding",
            filter='TEXT_MATCH(caption, "fox")',
            limit=10,
            output_fields=[self.locator],
            search_params={"metric_type": "L2", "params": {"ef": 64}},
            timeout=30,
        )
        assert len(hits[0]) > 0
        for hit in hits[0]:
            _, row = self._physical_row(hit["entity"][self.locator], source, oracle)
            assert row in expected_fox

        # Unindexed equality / IS NULL on caption without a scalar index still
        # fail closed without poisoning ANN/TEXT_MATCH.
        for bad_filter in ('caption == "quick brown fox doc 1"', "caption is null"):
            with pytest.raises(MilvusException, match=r"(?i)unsupported|no_raw_data"):
                client.query(
                    coll,
                    filter=bad_filter,
                    output_fields=[self.pk, self.locator],
                    timeout=30,
                )
        after_err = client.query(
            coll,
            filter='PHRASE_MATCH(caption, "quick brown")',
            output_fields=[self.pk, self.locator],
            limit=row_count,
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle)[1] for r in after_err} == expected_phrase

    @pytest.mark.tags(CaseLabel.L1)
    def test_post_delete_entity_ttl_with_stl_sort(self, minio_env, external_prefix):
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        rng = np.random.default_rng(77102)
        row_count = 60
        key = f"{external_prefix['key']}/entity_ttl.parquet"
        ids = list(range(row_count))
        vectors = rng.normal(size=(row_count, self.dim)).astype(np.float32).tolist()
        now_us = int(time.time() * 1_000_000)
        past_us = now_us - 3600 * 1_000_000
        future_us = now_us + 24 * 3600 * 1_000_000
        expire_vals = []
        for idx in ids:
            if idx % 3 == 0:
                expire_vals.append(past_us)
            elif idx % 3 == 1:
                expire_vals.append(None)
            else:
                expire_vals.append(future_us)
        buf = io.BytesIO()
        pq.write_table(
            pa.table(
                {
                    "oracle_id": pa.array(ids, type=pa.int64()),
                    "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
                    "expire_at": pa.array(expire_vals, type=pa.timestamp("us", tz="UTC")),
                }
            ),
            buf,
        )
        upload_parquet(minio_client, cfg["bucket"], key, buf.getvalue())
        oracle = {
            key.encode(): [
                {"oracle_id": i, "embedding": v, "expire_at": t} for i, v, t in zip(ids, vectors, expire_vals)
            ]
        }

        schema = client.create_schema(external_source=source, external_spec=build_external_spec(cfg))
        schema.add_field("oracle_id", DataType.INT64, external_field="oracle_id")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="embedding")
        schema.add_field("expire_at", DataType.TIMESTAMPTZ, nullable=True, external_field="expire_at")
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true", "ttl_field": "expire_at"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._wait_index_finished(client, coll, "embedding")

        # Freeze must reject ttl_field until a visible STL_SORT index is created and finished.
        with pytest.raises(MilvusException, match=r"(?i)STL_SORT|ttl_field"):
            client.alter_collection_properties(coll, {self.frozen: "true"})

        ttl_idx = client.prepare_index_params()
        ttl_idx.add_index(field_name="expire_at", index_type="STL_SORT", index_name="expire_at_stl")
        client.create_index(coll, ttl_idx)
        self._freeze_collection(client, coll, wait_indexes=("embedding", "expire_at_stl"))
        self.load_collection(client, coll)

        # Delete source Parquet and cold-reload; Entity TTL must filter via STL_SORT
        # with zero source I/O.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)
        expected_alive = {i for i, t in enumerate(expire_vals) if t is None or t > now_us}
        assert len(expected_alive) == 40

        # Pure ANN Search (no user filter) must automatically exclude expired rows.
        hits = client.search(
            coll,
            data=[vectors[0], vectors[1], vectors[2]],
            anns_field="embedding",
            limit=row_count,
            output_fields=[self.locator],
            search_params={"metric_type": "L2", "params": {"ef": 128}},
            timeout=30,
        )
        for batch in hits:
            returned_rows = {self._physical_row(hit["entity"][self.locator], source, oracle)[1] for hit in batch}
            assert returned_rows == expected_alive

        # Unfiltered Query must return exactly the unexpired + NULL rows.
        q_rows = client.query(
            coll,
            filter="",
            output_fields=[self.pk, self.locator],
            limit=row_count,
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle)[1] for r in q_rows} == expected_alive

    def _build_frozen_generation(self, client, coll, source, spec):
        schema = client.create_schema(external_source=source, external_spec=spec)
        schema.add_field("oracle_id", DataType.INT64, external_field="oracle_id")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=self.dim, nullable=True, external_field="embedding")
        schema.add_field(
            "caption",
            DataType.VARCHAR,
            max_length=128,
            nullable=True,
            enable_match=True,
            enable_analyzer=True,
            external_field="caption",
        )
        schema.add_field("expire_at", DataType.TIMESTAMPTZ, nullable=True, external_field="expire_at")
        self.create_collection(client, coll, schema=schema, properties={self.mode: "true", "ttl_field": "expire_at"})
        self.refresh_and_wait(client, coll)
        self.add_vector_index(client, coll, index_type="HNSW", params={"M": 16, "efConstruction": 64})
        self._add_scalar_index(client, coll, "oracle_id")
        ttl_idx = client.prepare_index_params()
        ttl_idx.add_index(field_name="expire_at", index_type="STL_SORT", index_name="expire_at_stl")
        client.create_index(coll, ttl_idx)
        self._freeze_collection(
            client, coll, wait_indexes=("embedding", "oracle_id", "expire_at_stl"), retry_not_ready=True
        )
        self.load_collection(client, coll)

    def _write_frozen_generation(self, minio_env, root, version, files, rows, wrong_dimension=False):
        store, cfg = minio_env
        prefix_key = f"{root['key']}/{version}"
        prefix = {"key": prefix_key, "url": build_external_source(cfg, prefix_key)}
        oracle = {}
        rng = np.random.default_rng(1049)
        future_us = int((time.time() + 86400) * 1_000_000)
        for file_id in range(files):
            key = f"{prefix_key}/{version}-{file_id}.parquet"
            vectors = rng.normal(size=(rows, self.dim)).astype(np.float32).tolist()
            if wrong_dimension:
                # DataNode normalizes the sampled prefix (100 rows by default).
                # Put the bad vector in a later row group read by the ANN builder.
                vectors[-1] = vectors[-1][: self.dim // 2]
            table = pa.table(
                {
                    "oracle_id": pa.array(range(file_id * rows, (file_id + 1) * rows), type=pa.int64()),
                    "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
                    "caption": pa.array(["record"] * rows),
                    "expire_at": pa.array([future_us] * rows, type=pa.timestamp("us", tz="UTC")),
                }
            )
            buf = io.BytesIO()
            pq.write_table(table, buf, row_group_size=128)
            upload_parquet(store, cfg["bucket"], key, buf.getvalue())
            oracle[key.encode()] = range(rows)
        return prefix, oracle

    def _assert_frozen_generation(self, client, coll, source, *generations):
        # Each RPC may straddle a commit with the preceding RPC. Validate the
        # complete physical row set of each response independently.
        oracle = {key: rows for generation in generations for key, rows in generation.items()}
        expected = [{(key, row) for key, rows in generation.items() for row in rows} for generation in generations]
        limit = max(map(len, expected))
        assert int(client.get_collection_stats(coll)["row_count"]) in {len(rows) for rows in expected}

        def check(locators):
            actual = [self._physical_row(locator, source, oracle) for locator in locators]
            assert len(actual) == len(set(actual))
            assert set(actual) in expected

        for predicate in ("oracle_id >= 0", 'TEXT_MATCH(caption, "record")'):
            rows = client.query(coll, filter=predicate, output_fields=[self.locator], limit=limit + 1, timeout=60)
            check(row[self.locator] for row in rows)

        hits = client.search(
            coll,
            data=[[0.0] * self.dim],
            anns_field="embedding",
            limit=limit + 1,
            search_params={"metric_type": "L2", "params": {"ef": max(1024, limit + 2)}},
            output_fields=[self.locator],
            timeout=60,
        )
        check(hit["entity"][self.locator] for hit in hits[0])

    @pytest.mark.tags(CaseLabel.L1)
    def test_frozen_refresh_failed_build_preserves_cold_load(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        spec = build_external_spec(minio_env[1])
        v1, old = self._write_frozen_generation(minio_env, external_prefix, "v1", 1, 60)
        self._build_frozen_generation(client, coll, v1["url"], spec)
        self._assert_frozen_generation(client, coll, v1["url"], old)
        self._remove_source_and_cold_reload(client, coll, minio_env, v1, old)

        bad, _ = self._write_frozen_generation(minio_env, external_prefix, "v2", 1, 4097, wrong_dimension=True)
        _, progress = self.refresh_and_poll_terminal(
            client, coll, timeout=REFRESH_TIMEOUT, external_source=bad["url"], external_spec=spec
        )
        assert progress.state == "RefreshFailed", progress
        assert 90 <= progress.progress < 100, progress
        assert re.search(r"index.*build.*failed", progress.reason, re.I), progress.reason
        assert self.describe_collection(client, coll)[0].get("external_source") == v1["url"]
        client.release_collection(coll)
        client.load_collection(coll)
        self._assert_frozen_generation(client, coll, v1["url"], old)

        v3, new = self._write_frozen_generation(minio_env, external_prefix, "v3", 1, 100)
        self.refresh_and_wait(client, coll, external_source=v3["url"], external_spec=spec)
        assert self.describe_collection(client, coll)[0].get("external_source") == v3["url"]
        self._remove_source_and_cold_reload(client, coll, minio_env, v3, new)
        self._assert_frozen_generation(client, coll, v3["url"], new)

    @pytest.mark.tags(CaseLabel.L1)
    def test_frozen_refresh_concurrent_cold_load_consistency(self, minio_env, external_prefix):
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        spec = build_external_spec(minio_env[1])
        v1, old = self._write_frozen_generation(minio_env, external_prefix, "v1", 1, 60)
        self._build_frozen_generation(client, coll, v1["url"], spec)
        self._assert_frozen_generation(client, coll, v1["url"], old)
        v2, new = self._write_frozen_generation(minio_env, external_prefix, "v2", 4, 120)
        job = self.refresh_external_collection(
            client, collection_name=coll, external_source=v2["url"], external_spec=spec
        )[0]
        deadline = time.monotonic() + REFRESH_TIMEOUT
        attempts = 0
        observed_in_flight = []
        while time.monotonic() < deadline:
            progress = self.get_refresh_external_collection_progress(client, job_id=job)[0]
            assert progress.state != "RefreshFailed", progress.reason
            if progress.state == "RefreshCompleted":
                break
            client.release_collection(coll)
            client.load_collection(coll)
            stats_rows = int(client.get_collection_stats(coll)["row_count"])
            self._assert_frozen_generation(client, coll, v1["url"], old, new)
            attempts += 1
            observed_in_flight.append((progress.state, progress.progress, stats_rows))
        else:
            pytest.fail(f"Frozen refresh {job} did not complete")
        log.info(f"concurrent cold-load summary: attempts={attempts}, observed={observed_in_flight}")
        assert attempts > 0, "refresh finished before any concurrent cold load ran"
        self._remove_source_and_cold_reload(client, coll, minio_env, v2, new)
        self._assert_frozen_generation(client, coll, v2["url"], new)

    @pytest.mark.tags(CaseLabel.L1)
    def test_frozen_incremental_refresh_and_source_removal(self, minio_env, external_prefix):
        minio_client, cfg = minio_env
        client = self._client()
        coll = cf.gen_collection_name_by_testcase_name()
        source = external_prefix["url"]
        rng = np.random.default_rng(77103)
        now_us = int(time.time() * 1_000_000)
        past_us = now_us - 3600 * 1_000_000
        future_us = now_us + 24 * 3600 * 1_000_000

        def write_batch(prefix_key, filename, start_id, count, token_a, token_b, include_expired=True):
            key = f"{prefix_key}/{filename}"
            ids = list(range(start_id, start_id + count))
            vectors = rng.normal(size=(count, self.dim)).astype(np.float32).tolist()
            captions = []
            expire_vals = []
            for offset, oid in enumerate(ids):
                if offset % 6 == 0:
                    captions.append(None)
                elif offset % 2 == 1:
                    captions.append(f"{token_a} record {oid}")
                else:
                    captions.append(f"{token_b} record {oid}")
                if include_expired and offset % 3 == 0:
                    expire_vals.append(past_us)
                elif offset % 3 == 1:
                    expire_vals.append(None)
                else:
                    expire_vals.append(future_us)
            buf = io.BytesIO()
            pq.write_table(
                pa.table(
                    {
                        "oracle_id": pa.array(ids, type=pa.int64()),
                        "embedding": pa.array(vectors, type=pa.list_(pa.float32())),
                        "caption": pa.array(captions, type=pa.string()),
                        "expire_at": pa.array(expire_vals, type=pa.timestamp("us", tz="UTC")),
                    }
                ),
                buf,
            )
            upload_parquet(minio_client, cfg["bucket"], key, buf.getvalue())
            rows = [
                {"oracle_id": oid, "embedding": vec, "caption": cap, "expire_at": exp}
                for oid, vec, cap, exp in zip(ids, vectors, captions, expire_vals)
            ]
            return key.encode(), rows

        # Phase 1: initial build and Freeze on batch_a.parquet.
        key_a, rows_a = write_batch(external_prefix["key"], "batch_a.parquet", 0, 60, "fox", "dog")
        oracle = {key_a: rows_a}

        self._build_frozen_generation(client, coll, source, build_external_spec(cfg))

        segs_before = client.list_loaded_segments(coll)
        seg_ids_before = {s.segment_id for s in segs_before}
        assert len(seg_ids_before) >= 1
        assert sum(s.num_rows for s in segs_before) == len(rows_a)

        # Phase 2: frozen incremental refresh — keep batch_a.parquet and add batch_b.parquet.
        # Refresh must keep existing segment IDs unchanged and wait for ANN + scalar +
        # TTL STL_SORT + TextIndexJob on the new segment before reporting RefreshCompleted.
        key_b, rows_b = write_batch(external_prefix["key"], "batch_b.parquet", 60, 60, "lynx", "wolf")
        oracle[key_b] = rows_b
        self.refresh_and_wait(client, coll)

        # Delete ALL Parquet objects immediately after RefreshCompleted and cold-reload to prove
        # every required artifact for both kept and new segments is already persisted.
        self._remove_source_and_cold_reload(client, coll, minio_env, external_prefix, oracle)

        segs_after = client.list_loaded_segments(coll)
        seg_ids_after = {s.segment_id for s in segs_after}
        assert seg_ids_before.issubset(seg_ids_after), (seg_ids_before, seg_ids_after)
        assert len(seg_ids_after) > len(seg_ids_before), (seg_ids_before, seg_ids_after)
        assert sum(s.num_rows for s in segs_after) == len(rows_a) + len(rows_b)

        expected_alive = {
            (k, idx)
            for k, rows in oracle.items()
            for idx, r in enumerate(rows)
            if r["expire_at"] is None or r["expire_at"] > now_us
        }
        assert len(expected_alive) == 80

        hits = client.search(
            coll,
            data=[rows_a[1]["embedding"], rows_b[1]["embedding"]],
            anns_field="embedding",
            limit=len(rows_a) + len(rows_b),
            output_fields=[self.locator],
            search_params={"metric_type": "L2", "params": {"ef": 128}},
            timeout=30,
        )
        for batch in hits:
            returned = {self._physical_row(hit["entity"][self.locator], source, oracle) for hit in batch}
            assert returned == expected_alive

        expected_fox = {
            (key_a, idx)
            for idx, r in enumerate(rows_a)
            if r["caption"] is not None
            and "fox" in r["caption"]
            and (r["expire_at"] is None or r["expire_at"] > now_us)
        }
        expected_lynx = {
            (key_b, idx)
            for idx, r in enumerate(rows_b)
            if r["caption"] is not None
            and "lynx" in r["caption"]
            and (r["expire_at"] is None or r["expire_at"] > now_us)
        }
        fox_rows = client.query(
            coll,
            filter='TEXT_MATCH(caption, "fox")',
            output_fields=[self.pk, self.locator],
            limit=len(rows_a) + len(rows_b),
            timeout=30,
        )
        lynx_rows = client.query(
            coll,
            filter='TEXT_MATCH(caption, "lynx")',
            output_fields=[self.pk, self.locator],
            limit=len(rows_a) + len(rows_b),
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], source, oracle) for r in fox_rows} == expected_fox
        assert {self._physical_row(r[self.locator], source, oracle) for r in lynx_rows} == expected_lynx
        self._bind_physical_row(client, coll, source, oracle, key_b, 1)

        # Phase 3: frozen refresh switching external_source to a new Parquet directory.
        v2_prefix = {
            "key": f"{external_prefix['key']}/v2",
            "url": build_external_source(cfg, f"{external_prefix['key']}/v2"),
        }
        key_c, rows_c = write_batch(
            v2_prefix["key"], "batch_c.parquet", 200, 30, "otter", "seal", include_expired=False
        )
        oracle_v2 = {key_c: rows_c}
        self.refresh_and_wait(client, coll, external_source=v2_prefix["url"], external_spec=build_external_spec(cfg))
        self._remove_source_and_cold_reload(client, coll, minio_env, v2_prefix, oracle_v2)

        segs_v2 = client.list_loaded_segments(coll)
        seg_ids_v2 = {s.segment_id for s in segs_v2}
        assert seg_ids_v2.isdisjoint(seg_ids_after), (seg_ids_after, seg_ids_v2)
        assert sum(s.num_rows for s in segs_v2) == len(rows_c)

        desc = client.describe_collection(coll)
        assert desc["properties"][self.frozen] == "true"
        assert desc.get("external_source") == v2_prefix["url"]

        expected_otter = {
            (key_c, idx) for idx, r in enumerate(rows_c) if r["caption"] is not None and "otter" in r["caption"]
        }
        otter_rows = client.query(
            coll,
            filter='TEXT_MATCH(caption, "otter")',
            output_fields=[self.pk, self.locator],
            limit=len(rows_c),
            timeout=30,
        )
        assert {self._physical_row(r[self.locator], v2_prefix["url"], oracle_v2) for r in otter_rows} == expected_otter
        assert (
            client.query(
                coll, filter='TEXT_MATCH(caption, "lynx")', output_fields=[self.pk, self.locator], limit=10, timeout=30
            )
            == []
        )
        with pytest.raises(MilvusException, match=r"(?i)read-only|frozen"):
            client.rename_collection(coll, f"{coll}_renamed")
