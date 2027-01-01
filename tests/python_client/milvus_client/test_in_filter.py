"""Black-box checks for the explicit in_filter hint on an indexed sealed segment."""

import math
import os
import time
from urllib.parse import urlsplit

import numpy as np
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel, default_nb
from pymilvus import DataType

K = 10
NQ = 40
DIM = 128
TIMEOUT = 120


def _runtime_config():
    """Fetch the same Proxy configuration used by the Grep and snapshot tests."""
    api = os.getenv("MILVUS_WEBUI_API_URL")
    if not api:
        management = os.getenv("MILVUS_MANAGEMENT_URI")
        if not management:
            uri = cf.param_info.param_uri or f"http://{cf.param_info.param_host}"
            parsed = urlsplit(uri if "://" in uri else f"//{uri}")
            host = parsed.hostname
            assert host, "Set MILVUS_MANAGEMENT_URI to the Proxy management endpoint"
            host = f"[{host}]" if ":" in host else host
            secure = parsed.scheme == "https" or cf.param_info.param_secure
            scheme = "https" if secure else "http"
            management = f"{scheme}://{host}:9091"
        api = f"{management.rstrip('/')}/api/v1"

    token = cf.param_info.param_token or ""
    user, separator, password = token.partition(":")
    headers = {"X-Milvus-Admin-Request": "true"}
    if token and not separator:
        headers["Authorization"] = f"Bearer {token}"
    response = requests.get(
        f"{api.rstrip('/')}/_cluster/configs",
        headers=headers,
        auth=(user, password) if separator else None,
        timeout=10,
        allow_redirects=False,
    )
    response.raise_for_status()
    config = response.json()
    return {k.lower().replace(".", ""): v for k, v in config.items()}


def _graph_rows():
    """Use the deployment's HNSW threshold. Explicit hints do not require Auto admission."""
    threshold = os.getenv("MILVUS_MIN_SEGMENT_NUM_ROWS_TO_ENABLE_INDEX")
    endpoint = os.getenv("MILVUS_WEBUI_API_URL") or os.getenv("MILVUS_MANAGEMENT_URI")
    source = "CI"
    if threshold is None or endpoint:
        config = _runtime_config()
        threshold = config["indexcoordsegmentminsegmentnumrowstoenableindex"]
        source = "Proxy"
    index_min = int(str(threshold).split("[", 1)[0])
    assert index_min >= 0, index_min
    # Keep complete grid rows and complete 20-row predicate cycles.
    alignment = math.lcm(32, 20)
    size = math.ceil(max(default_nb, index_min + 1) / alignment) * alignment
    if size >= 100_000:
        pytest.skip(f"PR smoke needs {size} rows, use the dedicated suite")
    return size, {"index_min_rows": index_min, "index_source": source}


def _wait_for_graph(client, name, size):
    deadline = time.monotonic() + TIMEOUT
    while True:
        index = client.describe_index(name, "vec", timeout=15)
        segments = {
            s.segment_id: (s.state_name, s.num_rows)
            for s in client.list_loaded_segments(name, timeout=15)
            if s.num_rows > 0
        }
        if (
            index["state"] == "Finished"
            and index["indexed_rows"] == size
            and list(segments.values()) == [("Sealed", size)]
            and client.get_load_state(name, timeout=15)["state"].name == "Loaded"
        ):
            assert index["index_type"] == "HNSW", index
            return
        assert time.monotonic() < deadline, (size, index, segments)
        time.sleep(1)


@pytest.mark.xdist_group("TestInFilterSealedOnly")
class TestInFilterSealedOnly(TestMilvusClientV2Base):
    """Add read-only filtered searches here. All parameters share the sealed_graph fixture."""

    @pytest.fixture(scope="class")
    def sealed_graph(self, request):
        size, sizing = _graph_rows()
        ids = np.arange(size)
        # A regular grid keeps the exact neighbors well defined across CI runs.
        vectors = np.zeros((size, DIM), dtype=np.float32)
        vectors[:, 0] = ids % 32
        vectors[:, 1] = ids // 32
        labels = ("milvus-a", "x-milvus", "a-milvus-b")
        bodies = [labels[i % 3] for i in range(size)]
        bodies[::4] = ["miss"] * (size // 4)
        bodies[::20] = [None] * (size // 20)
        buckets = (ids * 7 % 20).tolist()
        name = cf.gen_unique_str("in_filter")
        client = self._client(alias=name)
        request.addfinalizer(client.close)
        schema = client.create_schema(auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=DIM)
        schema.add_field("body", DataType.VARCHAR, max_length=256, nullable=True)
        schema.add_field("bucket", DataType.INT64)
        client.create_collection(
            name,
            schema=schema,
            num_shards=1,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        request.addfinalizer(lambda: client.drop_collection(name, timeout=TIMEOUT))
        for start in range(0, size, 2000):
            rows = [
                {"id": i, "vec": vectors[i], "body": bodies[i], "bucket": buckets[i]}
                for i in range(start, min(start + 2000, size))
            ]
            count = client.insert(name, rows, timeout=TIMEOUT)["insert_count"]
            assert count == len(rows)
        client.flush(name, timeout=TIMEOUT)
        index = client.prepare_index_params()
        index.add_index(
            field_name="vec",
            index_name="vec",
            index_type="HNSW",
            metric_type="L2",
            params={"M": 16, "efConstruction": 200, "refine_quant_type": "NONE"},
        )
        client.create_index(name, index, timeout=TIMEOUT)
        client.load_collection(name, timeout=TIMEOUT)
        _wait_for_graph(client, name, size)
        return client, name, vectors, bodies, buckets, sizing

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "expression, matches",
        [
            pytest.param(
                'body like "%milvus%"',
                lambda body, bucket: "milvus" in (body or ""),
                id="nullable-like",
            ),
            pytest.param(
                "bucket in [1,2,3,4,5,6,7,8,9,10,11]",
                lambda body, bucket: 1 <= bucket <= 11,
                id="integer-in",
            ),
            pytest.param(
                'body like "%milvus%" and bucket in [1,2,3,4,5,6,7,8,9,10,11]',
                lambda body, bucket: "milvus" in (body or "") and 1 <= bucket <= 11,
                id="like-and-in",
            ),
        ],
    )
    def test_explicit_in_filter_results(
        self,
        sealed_graph,
        expression,
        matches,
        record_property,
    ):
        """
        target: Explicit in_filter preserves correct filtered results on an indexed segment.
        method: Search the same HNSW graph with disable and in_filter using identical inputs.
        expected: Each query returns K unique, eligible hits with the original fields and squared L2 distances.
        """
        client, name, vectors, bodies, buckets, sizing = sealed_graph
        for key, value in sizing.items():
            record_property(key, value)
        valid = np.array([matches(b, n) for b, n in zip(bodies, buckets)])
        assert K < valid.sum() < len(vectors)
        record_property("rows", len(vectors))
        record_property("eligible_rows", int(valid.sum()))
        queries = vectors[np.linspace(0, len(vectors) - 1, NQ, dtype=int)].copy()
        # Offset both coordinates to avoid ties and exact self matches.
        queries[:, :2] += (1 / 32, 1 / 512)
        for hint in ("disable", "in_filter"):
            results = client.search(
                name,
                data=queries.tolist(),
                anns_field="vec",
                filter=expression,
                limit=K,
                search_params={
                    "metric_type": "L2",
                    "params": {"ef": 128},
                    "hints": hint,
                },
                output_fields=["body", "bucket"],
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            assert len(results) == NQ, hint
            for q, result in enumerate(results):
                ids = [item["id"] for item in result]
                scores = [item["distance"] for item in result]
                assert len(ids) == len(set(ids)) == K, (hint, q, ids)
                assert np.isfinite(scores).all(), (hint, q, scores)
                assert scores == sorted(scores), (hint, q, scores)
                for i, item in zip(ids, result):
                    assert 0 <= i < len(valid) and valid[i], (hint, q, i)
                    entity = item["entity"]
                    assert entity["body"] == bodies[i], (hint, q, i)
                    assert entity["bucket"] == buckets[i], (hint, q, i)
                # Check only the returned rows. ANN rankings can differ across the two hints.
                delta = vectors[ids] - queries[q].astype(np.float64)
                expected = np.sum(delta**2, axis=1)
                np.testing.assert_allclose(
                    scores,
                    expected,
                    rtol=1e-5,
                    atol=1e-5,
                    err_msg=f"{hint} q={q}",
                )
            record_property(f"{hint}_queries_checked", len(results))
