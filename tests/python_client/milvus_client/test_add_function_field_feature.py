import json
import math
import time
from uuid import uuid4

import grpc
import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from common.common_type import CaseLabel, CheckTasks
from common.vectorless_common import (
    _bounded_reader,
    _CleanupPoll,
    _create_collection_once,
    _flush_once,
    _lost_reply,
    _ScopedClient,
    _service_busy,
    _wait_for_ready,
)
from common.vectorless_common import _protect_rpc_reports as _protect_rpc_reports
from pymilvus import (
    AnnSearchRequest,
    DataType,
    FieldSchema,
    Function,
    FunctionType,
    MilvusException,
    RRFRanker,
    WeightedRanker,
)
from pymilvus.exceptions import ErrorCode
from pymilvus.grpc_gen import common_pb2
from utils.util_log import test_log as log

_pending_function_drop = pytest.StashKey[dict]()


class TestMilvusClientAddFunctionFieldFeature(_ScopedClient, TestMilvusClientV2Base):
    def _reload_after_release(self, client, name):
        _wait_for_ready(client.release_collection, name, timeout=120)
        reader = _bounded_reader(client, name, time.monotonic() + 10, "get_load_state", "get_loading_progress")
        state = reader.get_load_state(name)
        assert state["state"].name == "NotLoad", (name, state)
        _wait_for_ready(client.load_collection, name, timeout=180)

    @staticmethod
    def _wait_for_backfill_index(client, name, field, sealed_rows, index_type, metric):
        # Growing rows can seal during backfill. The original flushed rows must all be covered.
        deadline = time.monotonic() + 180
        reader = _bounded_reader(client, name, deadline, "describe_index")
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, "Timed out waiting for backfill info"
            info = reader.describe_index(name, field, timeout=min(10, remaining))
            assert time.monotonic() < deadline, info
            if info is not None:
                assert info["state"] != "Failed", info
                if (
                    info["state"] == "Finished"
                    and info["pending_index_rows"] == 0
                    and info["indexed_rows"] == info["total_rows"] >= sealed_rows
                ):
                    assert info["field_name"] == field and info["metric_type"] == metric, info
                    assert info["index_type"] == index_type, info
                    assert info["index_name"] == field, info
                    return info
            time.sleep(min(1, max(0, deadline - time.monotonic())))

    @staticmethod
    def _assert_bm25_scores(hits, label):
        previous = math.inf
        for hit in hits:
            score = hit["distance"]
            assert type(score) in (int, float) and math.isfinite(score) and 0 < score <= previous, (
                label,
                hit["id"],
                previous,
                score,
            )
            previous = score

    @staticmethod
    def _check_bm25_fields(description, text, max_length, output=None):
        fields = {item["name"]: item for item in description["fields"]}
        expected = {"id": DataType.INT64, text: DataType.VARCHAR}
        if output:
            expected[output] = DataType.SPARSE_FLOAT_VECTOR
        assert len(description["fields"]) == len(expected)
        assert {key: item["type"] for key, item in fields.items()} == expected
        assert description["auto_id"] is False and description["enable_dynamic_field"] is False
        field_ids = [item["field_id"] for item in fields.values()]
        assert all(type(fid) is int and fid > 0 for fid in field_ids) and len(set(field_ids)) == len(fields), fields
        for key, item in fields.items():
            assert item.get("is_primary", False) is (key == "id"), item
            if key != output:
                assert item.get("nullable", False) is False, item
            assert item.get("is_function_output", False) is (key == output), item
        params = fields[text]["params"]
        assert type(params["max_length"]) is int and params["max_length"] == max_length, params
        assert isinstance(params["enable_analyzer"], str) and params["enable_analyzer"].lower() == "true", params
        if output:
            [bound] = description["functions"]
            assert type(bound["id"]) is int and bound["id"] > 0, bound
        else:
            assert not description.get("functions"), description
        return fields

    @staticmethod
    def _assert_strong_count(client, name, expected):
        count = client.query(name, filter="", output_fields=["count(*)"], consistency_level="Strong")
        assert count == [{"count(*)": expected}] and type(count[0]["count(*)"]) is int, count

    @staticmethod
    def _assert_bm25_write(reply, operation, expected_ids):
        count = reply[f"{operation}_count"]
        assert type(count) is int and count == len(expected_ids), reply
        ids = reply["ids"]
        assert len(ids) == count, reply
        assert all(type(pk) is int and pk == want for pk, want in zip(ids, expected_ids, strict=True)), reply

    @staticmethod
    def _create_owned_function_collection(client, request, name, description, schema, **kwargs):
        pending = request.node.stash.setdefault(_pending_function_drop, {})

        def describe_owned():
            nonlocal identity
            deadline = time.monotonic() + 30
            poll = _CleanupPoll(deadline)
            reader = _bounded_reader(
                client, collection_name, deadline, "describe_collection", before_attempt=poll.record_send
            )
            retry_delay = 0.25
            while True:
                assert client._generate_call_context().get_db_name() == database
                start = time.monotonic()
                remaining = deadline - start
                assert remaining > 0, (collection_name, "Ownership check timed out")
                try:
                    info = reader.describe_collection(collection_name, timeout=min(10, remaining))
                except (grpc.RpcError, grpc.FutureTimeoutError, MilvusException, TimeoutError) as exc:
                    if isinstance(exc, MilvusException) and exc.code == ErrorCode.COLLECTION_NOT_FOUND:
                        # The bounded reader already checks the per-RPC deadline, including misses.
                        assert time.monotonic() < deadline, (collection_name, "Ownership check timed out")
                        if identity is not None or settled:
                            return None
                        # A timed-out Create may still publish after an initial miss.
                        retry_delay = 0.25
                    elif _lost_reply(exc) or _service_busy(exc):
                        # Do not multiply the SDK read retries by a fixed, rapid outer loop.
                        retry_delay = min(3, retry_delay * 2)
                    else:
                        raise
                    if time.monotonic() >= deadline:
                        raise
                    poll.wait(retry_delay)
                    continue
                assert time.monotonic() < deadline, (collection_name, "Ownership check timed out")
                assert info["collection_name"] == collection_name and info["description"] == owner, collection_name
                current = info["collection_id"]
                assert type(current) is int and current > 0, current
                if identity is None:
                    identity = current
                assert identity == current, (collection_name, identity, current)
                return info

        def cleanup():
            lost_reply = False
            for attempt in range(2):
                if describe_owned() is None:
                    return
                if "drop_rejected" in pending:
                    raise AssertionError(f"Drop previously rejected for {collection_name}: {pending['drop_rejected']}")
                context = client._generate_call_context()
                assert context.get_db_name() == database
                handler = client._get_connection()
                try:
                    # Recheck ownership ourselves before any retry of a name-based Drop.
                    started = time.monotonic()
                    drop_deadline = started + 30
                    handler.drop_collection.__wrapped__(handler, collection_name, timeout=30, context=context)
                except (grpc.RpcError, grpc.FutureTimeoutError, MilvusException, TimeoutError) as exc:
                    if isinstance(exc, MilvusException) and (
                        _service_busy(exc)
                        or exc.code == ErrorCode.RATE_LIMIT
                        or exc.compatible_code == common_pb2.RateLimit
                    ):
                        if attempt:
                            if lost_reply and describe_owned() is None:
                                return
                            raise
                        time.sleep(max(0, started + 2 - time.monotonic()))
                        continue
                    if not _lost_reply(exc):
                        # A rerun may confirm absence but must not replay a permanent rejection.
                        pending["drop_rejected"] = exc.code() if isinstance(exc, grpc.RpcError) else exc.code
                        raise
                    lost_reply = True
                    if not attempt:
                        time.sleep(max(0, started + 2 - time.monotonic()))
                    elif describe_owned() is not None:
                        raise
                else:
                    late = time.monotonic() >= drop_deadline
                    assert describe_owned() is None, collection_name
                    assert not late, (collection_name, "Drop acknowledgement timed out")
                    return

        def finalize():
            try:
                cleanup()
            except BaseException:
                pending["target"] = (database, collection_name, owner, identity, settled)
                raise
            pending.clear()

        # pytest-rerunfailures may otherwise hide a failed teardown behind a fresh collection.
        if pending:
            database, collection_name, owner, identity, settled = pending["target"]
            finalize()

        collection_name, owner, identity, settled = name, description, None, False
        database = client._generate_call_context().get_db_name()

        request.addfinalizer(finalize)
        # Inline index_params would let the SDK replay CreateIndex and LoadCollection.
        indexes = kwargs.pop("index_params", None)
        try:
            _create_collection_once(client, collection_name, schema, consistency_level="Strong", **kwargs)
        except (MilvusException, grpc.RpcError) as exc:
            # After a definitive rejection, cleanup can accept the first confirmed absence.
            settled = (
                (
                    isinstance(exc, grpc.RpcError)
                    and exc.code()
                    in (
                        grpc.StatusCode.PERMISSION_DENIED,
                        grpc.StatusCode.UNAUTHENTICATED,
                        grpc.StatusCode.INVALID_ARGUMENT,
                    )
                )
                or _service_busy(exc)
                or (
                    isinstance(exc, MilvusException)
                    and exc.code
                    in {
                        8,
                        9,
                        102,
                        105,
                        107,
                        800,
                        1100,
                        1101,
                        1102,
                        1400,
                        1401,
                        1701,
                        1800,
                        1801,
                        1802,
                        1803,
                        1806,
                        1807,
                    }
                )
            )
            raise

        if indexes:
            assert describe_owned() is not None, collection_name
            _wait_for_ready(client.create_index, collection_name, indexes, timeout=30)
            _wait_for_ready(client.load_collection, collection_name, timeout=30)
        return describe_owned

    @pytest.mark.parametrize(
        "kind",
        [
            pytest.param("bm25", marks=pytest.mark.tags(CaseLabel.L1)),
        ],
    )
    def test_vectorless_embedding_create_control(self, kind, record_property, request):
        """
        target: classify a generated vector at collection creation
        method: try Load before indexing, then search both documents before and after reload
        expected: missing index returns 700 and indexed text searches find their original documents
        """
        assert kind == "bm25"
        dtype = DataType.SPARSE_FLOAT_VECTOR
        function_type = FunctionType.BM25
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        owner = uuid4().hex
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False, description=owner)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=512, enable_analyzer=True)
        schema.add_field("generated", dtype)
        schema.add_function(
            Function(
                name="embed",
                function_type=function_type,
                input_field_names=["doc"],
                output_field_names=["generated"],
                params={},
            )
        )
        describe_owned = self._create_owned_function_collection(client, request, name, owner, schema)
        initial = describe_owned()
        identity = initial["collection_id"]
        mutation_options = {"retry_times": 0}
        assert not client.list_indexes(name)

        with pytest.raises(MilvusException) as missing:
            _wait_for_ready(client.load_collection, name, timeout=180)
        reason = f"index not found[collection={name}]"
        assert missing.value.code == 700 and reason in missing.value.message, missing.value
        assert client.get_load_state(name)["state"].name == "NotLoad"
        record_property("function_missing_index", repr((kind, missing.value.code, missing.value.message)))
        index = client.prepare_index_params()
        index.add_index("generated", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        assert len(index) == 1
        _wait_for_ready(client.create_index, name, index, timeout=180)
        rows = [{"id": 1, "doc": "snowy mountain landscape"}, {"id": 2, "doc": "software database engineering"}]
        reply = client.insert(name, [row.copy() for row in rows], **mutation_options)
        self._assert_bm25_write(reply, "insert", [1, 2])
        _flush_once(client, name)
        for reload in (False, True):
            if reload:
                self._reload_after_release(client, name)
            else:
                _wait_for_ready(client.load_collection, name, timeout=180)
            assert client.get_load_state(name)["state"].name == "Loaded"
            description = client.describe_collection(name)
            assert (description["collection_name"], description["description"]) == (name, owner), name
            assert description["collection_id"] == identity
            [bound] = description["functions"]
            assert bound["name"] == "embed" and bound["type"] == function_type
            assert list(bound["input_field_names"]) == ["doc"]
            assert list(bound["output_field_names"]) == ["generated"]
            fields = {f["name"]: f for f in description["fields"]}
            assert set(fields) == {"id", "doc", "generated"}
            field = fields["generated"]
            assert list(bound["input_field_ids"]) == [fields["doc"]["field_id"]]
            assert list(bound["output_field_ids"]) == [field["field_id"]]
            spec = self._wait_for_backfill_index(client, name, "generated", len(rows), "SPARSE_INVERTED_INDEX", "BM25")
            assert spec["total_rows"] == len(rows), spec
            assert field["type"] == dtype and field["is_function_output"]
            result = client.query(name, filter="id >= 0", output_fields=["id", "doc"], consistency_level="Strong")
            assert all(type(row["id"]) is int for row in result), result
            assert sorted(result, key=lambda item: item["id"]) == rows
            probes = rows if reload else rows[::-1]
            assert len(description["fields"]) == len(initial["fields"]) == 3
            assert fields == {f["name"]: f for f in initial["fields"]}
            assert len({f["field_id"] for f in fields.values()}) == 3, fields
            assert fields["id"]["type"] == DataType.INT64 and fields["doc"]["type"] == DataType.VARCHAR
            assert type(description["collection_id"]) is int
            assert initial["auto_id"] is False and initial["enable_dynamic_field"] is False
            self._check_bm25_fields(description, "doc", 512, "generated")
            assert initial["functions"] == description["functions"], bound
            self._assert_strong_count(client, name, len(rows))
            hits = client.search(
                name,
                data=[row["doc"] for row in probes],
                anns_field="generated",
                search_params={"metric_type": "BM25"},
                limit=1,
                output_fields=["doc"],
                consistency_level="Strong",
            )
            assert len(hits) == len(rows)
            for row, group in zip(probes, hits):
                [hit] = group
                assert hit["id"] == row["id"] and hit["entity"]["doc"] == row["doc"]
                assert type(hit["id"]) is int, hit
                self._assert_bm25_scores(group, row["id"])
            record_property("embedding_control", repr((reload, [group[0]["id"] for group in hits])))

    @staticmethod
    def _search_hit_ids_match(
        hit_ids,
        expected_id,
        exact_ids=False,
        expected_ids=None,
        expected_count=None,
    ):
        if expected_count is not None and len(hit_ids) != expected_count:
            return False
        if expected_ids is not None:
            if exact_ids:
                return hit_ids == expected_ids
            return bool(hit_ids) and all(hit_id in expected_ids for hit_id in hit_ids)
        if exact_ids:
            return hit_ids == [expected_id]
        return bool(hit_ids) if expected_id is None else expected_id in hit_ids

    @staticmethod
    def _is_known_backfill_type_mismatch(exc):
        message = str(exc).lower()
        return "vector_sparse_u32_f32 vs varchar" in message or (
            "vector type must be the same" in message and "vector_sparse_u32_f32" in message and "varchar" in message
        )

    @classmethod
    def _search_error_category(cls, exc):
        message = str(exc).lower()
        if cls._is_known_backfill_type_mismatch(exc):
            return "known_backfill_type_mismatch"
        if "field index" in message and "not loaded" in message:
            return "field_index_not_loaded"
        if "field index meta not found" in message:
            return "field_index_meta_not_found"
        if "vchannel" in message and "not found" in message:
            return "vchannel_not_found"
        return type(exc).__name__

    def _assert_post_hit_search_rounds(
        self,
        client,
        search_kwargs,
        expected_id,
        label,
        rounds=5,
        exact_ids=False,
        expected_ids=None,
        expected_count=None,
    ):
        verification_start = time.monotonic()
        last_search_res = None

        for round_no in range(1, rounds + 1):
            round_search_kwargs = dict(search_kwargs)
            round_search_kwargs["timeout"] = 5
            try:
                last_search_res = client.search(**round_search_kwargs)
            except Exception as exc:
                category = self._search_error_category(exc)
                raise AssertionError(
                    f"{label} post-hit search failed on round={round_no}/{rounds}, category={category}: {exc}"
                ) from exc

            hit_ids = [hit["id"] for hit in last_search_res[0]]
            matched = self._search_hit_ids_match(
                hit_ids,
                expected_id,
                exact_ids=exact_ids,
                expected_ids=expected_ids,
                expected_count=expected_count,
            )
            assert matched, (
                f"{label} post-hit search returned unexpected ids on round={round_no}/{rounds}: "
                f"expected_id={expected_id}, expected_ids={expected_ids}, "
                f"expected_count={expected_count}, hit_ids={hit_ids}"
            )

        log.info(
            f"{label} remained searchable for {rounds} fixed post-hit rounds in "
            f"{time.monotonic() - verification_start:.2f}s"
        )
        return last_search_res

    def wait_for_search_hit(
        self,
        client,
        collection_name,
        data,
        anns_field,
        expected_id,
        label,
        search_params=None,
        output_fields=None,
        limit=5,
        timeout=30,
        interval=1,
        filter=None,
        expected_ids=None,
        expected_count=None,
        exact_ids=False,
    ):
        poll_start = time.monotonic()
        deadline = poll_start + timeout
        last_error = None
        attempts = 0
        error_counts = {}
        first_error_seconds = {}
        last_error_seconds = {}
        last_errors = {}
        empty_result_count = 0
        first_empty_result_seconds = None
        last_empty_result_seconds = None

        while time.monotonic() < deadline:
            attempts += 1
            remaining = deadline - time.monotonic()
            search_kwargs = {
                "collection_name": collection_name,
                "data": data,
                "anns_field": anns_field,
                "limit": limit,
                "output_fields": output_fields or ["id"],
                "timeout": min(5, remaining),
            }
            if search_params is not None:
                search_kwargs["search_params"] = search_params
            if filter is not None:
                search_kwargs["filter"] = filter

            try:
                search_res = client.search(**search_kwargs)
            except Exception as exc:
                elapsed = time.monotonic() - poll_start
                category = self._search_error_category(exc)
                error_counts[category] = error_counts.get(category, 0) + 1
                first_error_seconds.setdefault(category, elapsed)
                last_error_seconds[category] = elapsed
                last_errors[category] = str(exc)
                last_error = f"{category}: {exc}"
                count = error_counts[category]
                if count == 1 or count % 10 == 0:
                    log.warning(
                        f"{label} search error category={category}, count={count}, elapsed={elapsed:.2f}s: {exc}"
                    )
            else:
                hit_ids = [hit["id"] for hit in search_res[0]]
                if self._search_hit_ids_match(
                    hit_ids,
                    expected_id,
                    exact_ids=exact_ids,
                    expected_ids=expected_ids,
                    expected_count=expected_count,
                ):
                    log.info(
                        f"{label} search ready after {time.monotonic() - poll_start:.2f}s, "
                        f"attempts={attempts}, hit_ids={hit_ids}, "
                        f"empty_result_count={empty_result_count}, error_counts={error_counts}, "
                        f"first_error_seconds={first_error_seconds}, "
                        f"last_error_seconds={last_error_seconds}, last_errors={last_errors}"
                    )
                    log.info(f"{label} waiting 2s after the first hit before fixed post-hit verification")
                    time.sleep(2)
                    return self._assert_post_hit_search_rounds(
                        client,
                        search_kwargs,
                        expected_id,
                        label,
                        exact_ids=exact_ids,
                        expected_ids=expected_ids,
                        expected_count=expected_count,
                    )
                if hit_ids:
                    raise AssertionError(
                        f"{label} search returned unexpected ids={hit_ids}, "
                        f"expected_id={expected_id}, expected_ids={expected_ids}, "
                        f"expected_count={expected_count}, exact_ids={exact_ids}"
                    )
                elapsed = time.monotonic() - poll_start
                empty_result_count += 1
                if first_empty_result_seconds is None:
                    first_empty_result_seconds = elapsed
                last_empty_result_seconds = elapsed
                last_error = f"{label} search returned no hits"

            time.sleep(min(interval, max(0, deadline - time.monotonic())))

        try:
            index_info = client.describe_index(collection_name, index_name=anns_field)
        except Exception as exc:
            index_info = f"describe_index failed: {exc}"
        raise AssertionError(
            f"{label} search was not ready within {timeout}s, attempts={attempts}, "
            f"expected_id={expected_id}, expected_ids={expected_ids}, expected_count={expected_count}, "
            f"exact_ids={exact_ids}, "
            f"last_error={last_error}, empty_result_count={empty_result_count}, "
            f"first_empty_result_seconds={first_empty_result_seconds}, "
            f"last_empty_result_seconds={last_empty_result_seconds}, "
            f"error_counts={error_counts}, first_error_seconds={first_error_seconds}, "
            f"last_error_seconds={last_error_seconds}, last_errors={last_errors}, "
            f"{anns_field}_index={index_info}"
        )

    def wait_for_search_ids(
        self,
        client,
        collection_name,
        data,
        anns_field,
        expected_ids,
        label,
        search_params=None,
        output_fields=None,
        limit=3,
        timeout=30,
        interval=1,
    ):
        """Wait for an exact ordered topK and verify that it remains stable.

        Empty results and search errors use the bounded readiness budget. A
        non-empty wrong ID list fails immediately. After the first exact match,
        wait 10 seconds and require five more exact successful searches.
        """
        search_res = self.wait_for_search_hit(
            client,
            collection_name,
            data=data,
            anns_field=anns_field,
            expected_id=None,
            label=label,
            search_params=search_params,
            output_fields=output_fields,
            limit=limit,
            timeout=timeout,
            interval=interval,
            expected_ids=expected_ids,
            expected_count=len(expected_ids),
            exact_ids=True,
        )
        return search_res[0]

    @pytest.mark.tags(CaseLabel.L0)
    def test_add_bm25_function_field_main_path(self):
        """
        TC-01: BM25 add_function_field main path.

        target: verify old sealed rows, new growing rows, and new sealed rows are searchable via added BM25 field
        method: add BM25 function field, create sparse index, search old data, insert new data, then flush and search again
        expected: schema has new field/function; old sealed, new growing, and new sealed rows are searchable
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 0: Create a collection with analyzer-enabled text input field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        # Step 0: Insert old rows and flush them to sealed segment before add_function_field.
        old_rows = [
            {"id": 0, "text": "alpha milvus old sealed document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "beta milvus old sealed document", "vec": [1.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=old_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 1: Execute add_function_field with the bound sparse index params.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        # Step 2: Verify the new output field and function are visible in collection schema.
        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 3: The bound sparse index is created atomically by add_function_field; wait for build.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)

        # Step 4: Load collection after sparse index is ready.
        client.load_collection(collection_name)

        # Step 5 and Step 6: Search old sealed rows and wait until backfilled BM25 output is readable.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 old sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 7: Insert new rows after add_function_field without manually providing sparse values.
        new_rows = [
            {"id": 100, "text": "gamma milvus new growing document", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 101, "text": "delta milvus new sealed document", "vec": [0.0, 0.0, 1.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=new_rows)

        # Step 8: Search add-after growing rows before flush.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            expected_id=100,
            label="BM25 new growing",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 9: Flush add-after rows and verify they are still searchable as sealed data.
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["delta"],
            anns_field="sparse",
            expected_id=101,
            label="BM25 new sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 10: Release and load collection, then verify the added BM25 field still works after reload.
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 after release/load",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L0)
    def test_add_bm25_function_field_creates_bound_index(self):
        """
        TC-02: add_function_field atomically creates the bound index meta.

        target: verify the bound index meta is created together with the schema change
        method: add BM25 function field with bound index params, then describe the index right away
        expected: describe_index shows the bound SPARSE_INVERTED_INDEX immediately; BM25 search works after load
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 0: Create a base collection with analyzer-enabled text field and dense vector index.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        sealed_rows = [
            {"id": 0, "text": "alpha milvus old sealed document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "beta milvus old sealed document", "vec": [1.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=sealed_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 1: Execute add_function_field with the bound sparse index params.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 2: The bound index meta is created atomically with the schema change,
        # so describe_index shows it right after add_function_field returns.
        bound_index_info = client.describe_index(collection_name, index_name="sparse")
        assert bound_index_info is not None
        assert bound_index_info["index_type"] == "SPARSE_INVERTED_INDEX"

        # Step 3: Wait for the bound index build and load collection.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)
        client.load_collection(collection_name)

        # Step 4: Search and wait until BM25 search becomes ready.
        # Expected: BM25 search succeeds through the bound index after load.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 bound index",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=30,
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L0)
    def test_add_bm25_function_field_pre_add_growing_data(self):
        """
        TC-03: Add function field after pre-add growing data exists.

        target: verify growing rows inserted before add_function_field are not lost at DDL boundary
        method: insert old sealed rows, insert old growing rows without flush, add BM25 field, then search all batches
        expected: old sealed, pre-add growing, and post-add growing rows are searchable via added BM25 field
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create collection and load it before writing old data.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 2: Insert the first batch and flush it to sealed segment before add_function_field.
        sealed_rows = [
            {"id": 0, "text": "alpha pre add sealed document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "beta pre add sealed document", "vec": [1.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=sealed_rows)
        client.flush(collection_name)

        # Step 3: Insert the second batch before add_function_field, but do not flush manually.
        growing_rows = [
            {"id": 10, "text": "theta pre add growing document", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 11, "text": "iota pre add growing document", "vec": [0.0, 0.0, 1.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=growing_rows)

        # Step 4: Execute add_function_field with bound sparse index params while pre-add growing rows exist.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 5: Wait for the bound sparse index build and load collection.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=30)
        client.load_collection(collection_name)

        # Step 6: Search old sealed rows and verify backfilled BM25 output is readable.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 pre-add sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 6: Search pre-add growing rows that should be handled at schema change boundary.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["theta"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 pre-add growing",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 7: Insert post-add rows and verify new growing data is searchable.
        post_add_rows = [
            {"id": 100, "text": "gamma post add growing document", "vec": [1.0, 1.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=post_add_rows)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            expected_id=100,
            label="BM25 post-add growing",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_schema_metadata(self):
        """
        TC-05: Schema version, field ID, and function ID metadata.

        target: verify add_function_field updates schema metadata consistently
        method: describe schema before/after add_function_field and validate version/id/function mapping
        expected: schema_version increases; new field/function IDs are allocated; max_field_id is updated
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create base collection and record schema metadata before add_function_field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        before_desc = client.describe_collection(collection_name)
        before_schema_version = before_desc["schema_version"]
        before_field_ids = {field["name"]: field["field_id"] for field in before_desc["fields"]}
        before_function_ids = {func["id"] for func in before_desc.get("functions", [])}
        before_max_field_id = max(before_field_ids.values())

        assert "sparse" not in before_field_ids
        assert "bm25_fn" not in [func["name"] for func in before_desc.get("functions", [])]
        assert int(before_desc["properties"]["max_field_id"]) == before_max_field_id

        # Step 2: Execute add_function_field with the bound sparse index params.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        # Step 3: Describe collection again and verify metadata has been updated.
        after_desc = client.describe_collection(collection_name)
        after_fields = {field["name"]: field for field in after_desc["fields"]}
        after_functions = {func["name"]: func for func in after_desc.get("functions", [])}

        # Step 4: Verify schema_version increases and new field/function are visible.
        assert after_desc["schema_version"] > before_schema_version
        assert "sparse" in after_fields
        assert "bm25_fn" in after_functions

        # Step 5: Verify new field ID is allocated after historical field IDs.
        sparse_field_id = after_fields["sparse"]["field_id"]
        assert sparse_field_id > before_max_field_id
        assert int(after_desc["properties"]["max_field_id"]) == sparse_field_id
        assert after_fields["sparse"].get("is_function_output") is True

        # Step 6: Verify function ID and input/output field mapping are stable.
        bm25_func = after_functions["bm25_fn"]
        assert bm25_func["id"] not in before_function_ids
        assert bm25_func["input_field_names"] == ["text"]
        assert bm25_func["output_field_names"] == ["sparse"]
        assert bm25_func["input_field_ids"] == [before_field_ids["text"]]
        assert bm25_func["output_field_ids"] == [sparse_field_id]

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_invalid_params(self):
        """
        TC-06: add_function_field negative parameter matrix for BM25.

        target: verify invalid BM25 add_function_field requests are rejected without partial schema mutation
        method: send invalid field/function combinations and compare schema before/after each failure
        expected: each invalid request fails clearly; schema_version, fields, functions, and max_field_id stay
                  unchanged; a request without index params succeeds via server-side AutoIndex resolution
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 0: Create a base collection with valid and invalid candidate input fields.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("plain_text", DataType.VARCHAR, max_length=1024)
        schema.add_field("int_text", DataType.INT64)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        before_desc = client.describe_collection(collection_name)
        before_schema_version = before_desc["schema_version"]
        before_field_names = [field["name"] for field in before_desc["fields"]]
        before_function_names = [func["name"] for func in before_desc.get("functions", [])]
        before_max_field_id = before_desc["properties"]["max_field_id"]

        # Step 1: Invalid add_function_field requests from TC-06 BM25 matrix.
        invalid_cases = [
            (
                "input field does not exist",
                FieldSchema(name="sparse_missing_input", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_missing_input",
                    function_type=FunctionType.BM25,
                    input_field_names=["missing_text"],
                    output_field_names=["sparse_missing_input"],
                ),
                {ct.err_code: 1100, ct.err_msg: "function input field not found: missing_text"},
            ),
            (
                "output field is not the newly added field",
                FieldSchema(name="sparse_orphan", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_output_not_new",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["sparse_missing_output"],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: 'function output field "sparse_missing_output" must be the newly-added field "sparse_orphan"',
                },
            ),
            (
                "output field name already exists",
                FieldSchema(name="vec", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_existing_output",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["vec"],
                ),
                {ct.err_code: 1100, ct.err_msg: "duplicated field name vec"},
            ),
            (
                "function name is empty",
                FieldSchema(name="sparse_empty_function_name", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["sparse_empty_function_name"],
                ),
                {ct.err_code: 1101, ct.err_msg: "function name cannot be empty"},
            ),
            (
                "input field is not analyzer-enabled",
                FieldSchema(name="sparse_no_analyzer", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_no_analyzer",
                    function_type=FunctionType.BM25,
                    input_field_names=["plain_text"],
                    output_field_names=["sparse_no_analyzer"],
                ),
                {ct.err_code: 1100, ct.err_msg: "BM25 function input field must set enable_analyzer to true"},
            ),
            (
                "input field is not VARCHAR",
                FieldSchema(name="sparse_int_input", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_int_input",
                    function_type=FunctionType.BM25,
                    input_field_names=["int_text"],
                    output_field_names=["sparse_int_input"],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: "BM25 function input field must be a VARCHAR/TEXT field, got 1 field with type Int64",
                },
            ),
            (
                "BM25 output type is not sparse vector",
                FieldSchema(name="dense_output", dtype=DataType.FLOAT_VECTOR, dim=4),
                Function(
                    name="bm25_dense_output",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["dense_output"],
                ),
                {
                    ct.err_code: 1,
                    ct.err_msg: "add_function_field requires SPARSE_FLOAT_VECTOR output field for 1, got 101",
                },
            ),
            (
                "MINHASH output type is not binary vector",
                FieldSchema(name="minhash_sparse_output", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="minhash_sparse_output",
                    function_type=FunctionType.MINHASH,
                    input_field_names=["text"],
                    output_field_names=["minhash_sparse_output"],
                    params={"num_hashes": 16, "shingle_size": 3},
                ),
                {
                    ct.err_code: 1,
                    ct.err_msg: "add_function_field requires BINARY_VECTOR output field for 4, got 104",
                },
            ),
            (
                "MINHASH output type is float vector",
                FieldSchema(name="minhash_float_output", dtype=DataType.FLOAT_VECTOR, dim=4),
                Function(
                    name="minhash_float_output",
                    function_type=FunctionType.MINHASH,
                    input_field_names=["text"],
                    output_field_names=["minhash_float_output"],
                    params={"num_hashes": 16, "shingle_size": 3},
                ),
                {
                    ct.err_code: 1,
                    ct.err_msg: "add_function_field requires BINARY_VECTOR output field for 4, got 101",
                },
            ),
            (
                "BM25 output field is nullable",
                FieldSchema(name="sparse_nullable", dtype=DataType.SPARSE_FLOAT_VECTOR, nullable=True),
                Function(
                    name="bm25_nullable_output",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["sparse_nullable"],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: "function output field cannot be nullable: function bm25_nullable_output, field sparse_nullable",
                },
            ),
            (
                "function input is empty",
                FieldSchema(name="sparse_empty_input", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_empty_input",
                    function_type=FunctionType.BM25,
                    input_field_names=[],
                    output_field_names=["sparse_empty_input"],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: "BM25 function should have exactly one input field and exactly one output field",
                },
            ),
            (
                "function output is empty",
                FieldSchema(name="sparse_empty_output", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_empty_output",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=[],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: "BM25 function should have exactly one input field and exactly one output field",
                },
            ),
            (
                "function has multiple outputs",
                FieldSchema(name="sparse_multi_a", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_multi_output",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["sparse_multi_a", "sparse_multi_b"],
                ),
                {
                    ct.err_code: 1100,
                    ct.err_msg: "BM25 function should have exactly one input field and exactly one output field",
                },
            ),
            (
                "BM25 params are not empty",
                FieldSchema(name="sparse_with_params", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="bm25_with_params",
                    function_type=FunctionType.BM25,
                    input_field_names=["text"],
                    output_field_names=["sparse_with_params"],
                    params={"invalid_param": "value"},
                ),
                {ct.err_code: 1100, ct.err_msg: "BM25 function accepts no params"},
            ),
        ]

        # Valid bound index params so the field/function validation error stays the trigger.
        invalid_case_index_params = client.prepare_index_params()
        invalid_case_index_params.add_index(field_name="", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")

        for case_name, field_schema, function, error in invalid_cases:
            # Step 2: Each invalid request must fail clearly.
            self.add_function_field(
                client,
                collection_name,
                field_schema,
                function,
                index_params=invalid_case_index_params,
                check_task=CheckTasks.err_res,
                check_items=error,
            )

            # Step 3: Failure must not partially mutate schema.
            after_desc = client.describe_collection(collection_name)
            assert after_desc["schema_version"] == before_schema_version, case_name
            assert [field["name"] for field in after_desc["fields"]] == before_field_names, case_name
            assert [func["name"] for func in after_desc.get("functions", [])] == before_function_names, case_name
            assert after_desc["properties"]["max_field_id"] == before_max_field_id, case_name

        # Step 3.5: Bound index params negative matrix.
        bound_params_field = FieldSchema(name="sparse_bound_neg", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bound_params_function = Function(
            name="bm25_bound_neg",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse_bound_neg"],
        )

        # Case a: empty IndexParams is rejected client-side with ParamError.
        self.add_function_field(
            client,
            collection_name,
            bound_params_field,
            bound_params_function,
            index_params=client.prepare_index_params(),
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1,
                ct.err_msg: "index_params must contain exactly one index for the function output field",
            },
        )

        # Case b: AUTOINDEX only tolerates an additional metric_type; any other
        # build param is rejected, mirroring the create_index AUTOINDEX rule.
        autoindex_params = client.prepare_index_params()
        autoindex_params.add_index(
            field_name="sparse_bound_neg",
            index_type="AUTOINDEX",
            metric_type="BM25",
            drop_ratio_build="0.2",
        )
        self.add_function_field(
            client,
            collection_name,
            bound_params_field,
            bound_params_function,
            index_params=autoindex_params,
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1100,
                ct.err_msg: "only metric type can be passed when use AutoIndex",
            },
        )

        # Bound index params failures must not partially mutate schema either.
        after_desc = client.describe_collection(collection_name)
        assert after_desc["schema_version"] == before_schema_version
        assert [field["name"] for field in after_desc["fields"]] == before_field_names
        assert [func["name"] for func in after_desc.get("functions", [])] == before_function_names
        assert after_desc["properties"]["max_field_id"] == before_max_field_id

        # Step 4: Non-existent collection should fail and not affect the original collection.
        sparse_field = FieldSchema(name="sparse_missing_collection", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_missing_collection",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse_missing_collection"],
        )
        self.add_function_field(
            client,
            f"{collection_name}_missing",
            sparse_field,
            bm25_function,
            index_params=invalid_case_index_params,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 100, ct.err_msg: "can't find collection"},
        )

        desc = client.describe_collection(collection_name)
        assert desc["schema_version"] == before_schema_version
        assert [field["name"] for field in desc["fields"]] == before_field_names
        assert [func["name"] for func in desc.get("functions", [])] == before_function_names

        # Step 5: Function name duplicate is validated on a collection that already has a function.
        duplicate_name_collection = cf.gen_collection_name_by_testcase_name()
        duplicate_schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        duplicate_schema.add_field("id", DataType.INT64, is_primary=True)
        duplicate_schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        duplicate_schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)
        duplicate_schema.add_field("base_sparse", DataType.SPARSE_FLOAT_VECTOR)
        duplicate_schema.add_function(
            Function(
                name="bm25_fn",
                function_type=FunctionType.BM25,
                input_field_names=["text"],
                output_field_names=["base_sparse"],
            )
        )

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        index_params.add_index(field_name="base_sparse", index_type="AUTOINDEX", metric_type="BM25")
        client.create_collection(
            collection_name=duplicate_name_collection,
            schema=duplicate_schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        duplicate_before_desc = client.describe_collection(duplicate_name_collection)
        self.add_function_field(
            client,
            duplicate_name_collection,
            FieldSchema(name="sparse_duplicate_function", dtype=DataType.SPARSE_FLOAT_VECTOR),
            Function(
                name="bm25_fn",
                function_type=FunctionType.BM25,
                input_field_names=["text"],
                output_field_names=["sparse_duplicate_function"],
            ),
            index_params=invalid_case_index_params,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "duplicate function name: bm25_fn"},
        )

        duplicate_after_desc = client.describe_collection(duplicate_name_collection)
        assert duplicate_after_desc["schema_version"] == duplicate_before_desc["schema_version"]
        assert [field["name"] for field in duplicate_after_desc["fields"]] == [
            field["name"] for field in duplicate_before_desc["fields"]
        ]
        assert [func["name"] for func in duplicate_after_desc.get("functions", [])] == [
            func["name"] for func in duplicate_before_desc.get("functions", [])
        ]

        # Step 6: A valid request still succeeds after all rejected requests.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 7: A raw alter_collection_schema WITHOUT index params succeeds —
        # the bound index resolves via AutoIndex on the server (concrete build
        # type from the sparse autoindex config, metric forced to BM25 by the
        # function type). describe_index reports the normalized user params, so
        # index_type surfaces as AUTOINDEX (same as a create_index AUTOINDEX);
        # the concrete SPARSE_INVERTED_INDEX lives only in the internal build params.
        auto_field = FieldSchema(name="sparse_auto", dtype=DataType.SPARSE_FLOAT_VECTOR)
        auto_function = Function(
            name="bm25_auto_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse_auto"],
        )
        client._get_connection().alter_collection_schema(
            collection_name=collection_name,
            field_schema=auto_field,
            func=auto_function,
        )
        desc = client.describe_collection(collection_name)
        assert "sparse_auto" in [field["name"] for field in desc["fields"]]
        assert "bm25_auto_fn" in [func["name"] for func in desc.get("functions", [])]
        auto_index_info = client.describe_index(collection_name, index_name="sparse_auto")
        assert auto_index_info is not None
        assert auto_index_info["index_type"] == "AUTOINDEX"
        assert auto_index_info["metric_type"] == "BM25"

        self.drop_collection(client, duplicate_name_collection)
        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_reject_manual_output_writes(self):
        """
        TC-07: Users cannot manually write BM25 function output field.

        target: verify BM25 function output field is system-generated and cannot be user-written
        method: add BM25 function field, reject insert/upsert/partial_update with sparse, then verify normal writes work
        expected: manual sparse writes fail; normal insert/upsert without sparse are searchable through generated BM25 output
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create a base collection, then add BM25 function output field through add_function_field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        error = {
            ct.err_code: 1,
            ct.err_msg: "Attempt to insert an unexpected function output field `sparse` to collection",
        }

        # Step 2: insert rows with explicit sparse output field should be rejected.
        self.insert(
            client,
            collection_name,
            data=[
                {
                    "id": 1,
                    "text": "alpha manual sparse insert document",
                    "vec": [0.0, 0.0, 0.0, 0.0],
                    "sparse": {1: 100.0},
                }
            ],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Step 3: upsert rows with explicit sparse output field should be rejected.
        self.upsert(
            client,
            collection_name,
            data=[
                {
                    "id": 2,
                    "text": "beta manual sparse upsert document",
                    "vec": [1.0, 0.0, 0.0, 0.0],
                    "sparse": {2: 100.0},
                }
            ],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Step 4: normal insert without sparse should let the system generate BM25 output.
        client.insert(
            collection_name=collection_name,
            data=[
                {"id": 10, "text": "gamma normal insert document", "vec": [0.0, 1.0, 0.0, 0.0]},
            ],
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 normal insert without sparse",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 5: normal upsert without sparse should also generate BM25 output.
        client.upsert(
            collection_name=collection_name,
            data=[
                {"id": 20, "text": "delta normal upsert document", "vec": [0.0, 0.0, 1.0, 0.0]},
            ],
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["delta"],
            anns_field="sparse",
            expected_id=20,
            label="BM25 normal upsert without sparse",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 6: partial_update that explicitly updates sparse should be rejected.
        self.upsert(
            client,
            collection_name,
            data=[{"id": 10, "sparse": {3: 100.0}}],
            partial_update=True,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Step 7: failed manual sparse partial_update must not pollute the existing generated BM25 output.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 after rejected sparse partial update",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L3, "vectorless")
    def test_add_bm25_function_field_backfill_nullable_input(self):
        """
        TC-08: Historical nullable BM25 input backfill.

        target: verify add_function_field backfill handles historical null/empty text input
        method: insert sealed rows with text=None, empty string, and normal text before add; add BM25 field and search
        expected: non-null historical and post-add rows are searchable; null/empty rows do not crash or match normal queries
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create collection with nullable analyzer-enabled BM25 input field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, nullable=True, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        # Step 1: Insert add-before rows with normal, null, and empty-string text interleaved.
        historical_rows = [
            {"id": 0, "text": "alpha nullable control", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": None, "vec": [1.0, 0.0, 0.0, 0.0]},
            {"id": 2, "text": "beta nullable baseline", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 3, "text": "", "vec": [0.0, 0.0, 1.0, 0.0]},
            {"id": 4, "text": None, "vec": [0.0, 0.0, 0.0, 1.0]},
            {"id": 5, "text": "theta nullable tail", "vec": [1.0, 1.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=historical_rows)

        # Step 2: Flush to make nullable input rows historical sealed data before add_function_field.
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 3: Execute add_function_field with the bound sparse index params.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        # Step 4: Wait for the bound sparse index build and reload collection.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=30)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        # Step 5 and Step 6: Wait for BM25 readiness and verify non-null historical rows are searchable.
        for query_text, expected_id, label in [
            ("alpha", 0, "BM25 nullable historical alpha"),
            ("beta", 2, "BM25 nullable historical beta"),
            ("theta", 5, "BM25 nullable historical tail"),
        ]:
            self.wait_for_search_hit(
                client,
                collection_name,
                data=[query_text],
                anns_field="sparse",
                expected_id=expected_id,
                label=label,
                search_params={"metric_type": "BM25"},
                output_fields=["id", "text"],
            )

        # Step 7: Null and empty historical rows remain queryable by PK and do not match normal BM25 query.
        nullable_rows = client.query(
            collection_name,
            filter="id in [1, 3, 4]",
            output_fields=["id", "text"],
        )
        nullable_by_id = {row["id"]: row for row in nullable_rows}
        assert nullable_by_id[1]["text"] is None
        assert nullable_by_id[3]["text"] == ""
        assert nullable_by_id[4]["text"] is None

        search_res = client.search(
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            limit=10,
            output_fields=["id", "text"],
            search_params={"metric_type": "BM25"},
        )
        hit_ids = [hit["id"] for hit in search_res[0]]
        assert 0 in hit_ids
        assert 1 not in hit_ids
        assert 3 not in hit_ids
        assert 4 not in hit_ids

        # Step 8: Insert post-add rows with normal, null, and empty-string text interleaved.
        post_add_rows = [
            {"id": 10, "text": "gamma nullable growing", "vec": [1.0, 0.0, 1.0, 0.0]},
            {"id": 11, "text": None, "vec": [0.0, 1.0, 1.0, 0.0]},
            {"id": 12, "text": "delta nullable sealed", "vec": [1.0, 0.0, 0.0, 1.0]},
            {"id": 13, "text": "", "vec": [0.0, 1.0, 0.0, 1.0]},
            {"id": 14, "text": None, "vec": [1.0, 1.0, 1.0, 0.0]},
            {"id": 15, "text": "omega nullable tail", "vec": [0.0, 1.0, 1.0, 1.0]},
        ]
        client.insert(collection_name=collection_name, data=post_add_rows)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 nullable post-add growing",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=30)

        for query_text, expected_id, label in [
            ("delta", 12, "BM25 nullable post-add sealed"),
            ("omega", 15, "BM25 nullable post-add tail"),
        ]:
            self.wait_for_search_hit(
                client,
                collection_name,
                data=[query_text],
                anns_field="sparse",
                expected_id=expected_id,
                label=label,
                search_params={"metric_type": "BM25"},
                output_fields=["id", "text"],
            )

        search_res = client.search(
            collection_name,
            data=["gamma"],
            anns_field="sparse",
            limit=10,
            output_fields=["id", "text"],
            search_params={"metric_type": "BM25"},
        )
        hit_ids = [hit["id"] for hit in search_res[0]]
        assert 10 in hit_ids
        assert 11 not in hit_ids
        assert 13 not in hit_ids
        assert 14 not in hit_ids

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_multi_round_insert_flush_search(self):
        """
        TC-09: Continue writing after add_function_field with multiple flush rounds.

        target: verify post-add writes keep generating BM25 function output across growing and sealed states
        method: add BM25 field, then insert multiple batches; search each batch before and after flush with id filter
        expected: every post-add batch is searchable while growing and remains searchable after flush/index catch-up
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 0: Create collection and prepare one historical sealed row before add_function_field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        historical_rows = [
            {"id": 0, "text": "alpha historical sealed document", "vec": [0.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=historical_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 1: Complete add/index/load for the added BM25 function output field.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)
        client.load_collection(collection_name)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 multi-round historical",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 2 and Step 3: Insert multiple post-add batches; verify growing and sealed search for each batch.
        post_add_batches = [
            (
                1,
                [
                    {"id": 101, "text": "roundone cardinal growing document", "vec": [1.0, 0.0, 0.0, 0.0]},
                    {"id": 102, "text": "roundone meridian growing document", "vec": [0.0, 1.0, 0.0, 0.0]},
                    {"id": 103, "text": "roundone horizon growing document", "vec": [0.0, 0.0, 1.0, 0.0]},
                ],
                "cardinal",
                101,
            ),
            (
                2,
                [
                    {"id": 201, "text": "roundtwo lantern growing document", "vec": [0.0, 0.0, 0.0, 1.0]},
                    {"id": 202, "text": "roundtwo anchor growing document", "vec": [1.0, 1.0, 0.0, 0.0]},
                    {"id": 203, "text": "roundtwo cobalt growing document", "vec": [1.0, 0.0, 1.0, 0.0]},
                ],
                "lantern",
                201,
            ),
            (
                3,
                [
                    {"id": 301, "text": "roundthree violet growing document", "vec": [0.0, 1.0, 1.0, 0.0]},
                    {"id": 302, "text": "roundthree ember growing document", "vec": [1.0, 0.0, 0.0, 1.0]},
                    {"id": 303, "text": "roundthree silver growing document", "vec": [0.0, 1.0, 0.0, 1.0]},
                ],
                "violet",
                301,
            ),
        ]

        for round_no, rows, query_text, expected_id in post_add_batches:
            batch_ids = [row["id"] for row in rows]
            batch_filter = f"id in {batch_ids}"

            client.insert(collection_name=collection_name, data=rows)

            # Step 3: Search the current batch while it is still growing.
            self.wait_for_search_hit(
                client,
                collection_name,
                data=[query_text],
                anns_field="sparse",
                expected_id=expected_id,
                label=f"BM25 round {round_no} growing",
                search_params={"metric_type": "BM25"},
                output_fields=["id", "text"],
                filter=batch_filter,
            )

            client.flush(collection_name)
            assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=60)

            # Step 3 and Step 4: Search the same batch after flush with id filter.
            self.wait_for_search_hit(
                client,
                collection_name,
                data=[query_text],
                anns_field="sparse",
                expected_id=expected_id,
                label=f"BM25 round {round_no} sealed",
                search_params={"metric_type": "BM25"},
                output_fields=["id", "text"],
                filter=batch_filter,
            )

        # Step 4: Verify every batch remains visible by PK after all flush rounds.
        all_ids = [row["id"] for _, rows, _, _ in post_add_batches for row in rows]
        queried_rows = client.query(
            collection_name,
            filter=f"id in {all_ids}",
            output_fields=["id", "text"],
        )
        assert sorted(row["id"] for row in queried_rows) == sorted(all_ids)

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_drop_function_field_combo(self):
        """
        TC-10: Add Function Field with Drop Function / Drop Field combination.

        target: verify add_function_field and drop_function_field dependency boundaries
        method: add BM25 field, reject direct input/output drop, cascade drop function field, then re-add
        expected: direct field drops fail; cascade removes function/output/index; re-add uses a new field ID and current text
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 0: Create base collection and insert one sealed row before add_function_field.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        client.insert(
            collection_name=collection_name,
            data=[
                {
                    "id": 0,
                    "text": "firstonly original document before drop function",
                    "vec": [0.0, 0.0, 0.0, 0.0],
                }
            ],
        )
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 1: add_function_field adds bm25_fn and sparse with the bound sparse index.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        fields = {field["name"]: field for field in desc["fields"]}
        functions = {func["name"]: func for func in desc.get("functions", [])}
        assert "sparse" in fields
        assert "bm25_fn" in functions
        old_sparse_field_id = fields["sparse"]["field_id"]

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=60)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["firstonly"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 before drop function field",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        # Step 2: Direct Drop Field on function input field must be rejected.
        self.drop_collection_field(
            client,
            collection_name,
            field_name="text",
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1100,
                ct.err_msg: "field is referenced by function bm25_fn as input, drop function first",
            },
        )

        # Step 3: Direct Drop Field on function output field must be rejected.
        self.drop_collection_field(
            client,
            collection_name,
            field_name="sparse",
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1100,
                ct.err_msg: "field is referenced by function bm25_fn as output, drop function first",
            },
        )

        desc = client.describe_collection(collection_name)
        assert "text" in [field["name"] for field in desc["fields"]]
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 4: Drop Function deletes bm25_fn and cascades its output field/index.
        self.drop_function_field(client, collection_name, "bm25_fn")

        desc = client.describe_collection(collection_name)
        field_names = [field["name"] for field in desc["fields"]]
        function_names = [func["name"] for func in desc.get("functions", [])]
        assert "bm25_fn" not in function_names
        assert "sparse" not in field_names
        assert "text" in field_names
        assert "vec" in field_names
        assert "sparse" not in client.list_indexes(collection_name)
        assert client.describe_index(collection_name, index_name="sparse") is None

        # Step 5: Insert a new row after drop to verify the next add uses the re-created function output.
        client.insert(
            collection_name=collection_name,
            data=[
                {
                    "id": 10,
                    "text": "secondonly inserted document after drop function",
                    "vec": [1.0, 0.0, 0.0, 0.0],
                }
            ],
        )
        client.flush(collection_name)

        queried_rows = client.query(
            collection_name,
            filter="id == 10",
            output_fields=["id", "text"],
        )
        assert queried_rows[0]["text"] == "secondonly inserted document after drop function"

        # Step 6: Re-add the same function/output names and verify the field ID is not reused.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        fields = {field["name"]: field for field in desc["fields"]}
        functions = {func["name"]: func for func in desc.get("functions", [])}
        assert "sparse" in fields
        assert "bm25_fn" in functions
        assert fields["sparse"]["field_id"] > old_sparse_field_id

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=60)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        # Step 6: New function output should reflect current text, not stale pre-drop output.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["secondonly"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 after re-add uses inserted text",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            filter="id == 10",
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_alias_path_schema_cache(self):
        """
        TC-12: Alias path.

        target: verify add_function_field schema cache convergence covers both collection name and alias paths
        method: add BM25 field by collection name then use alias; add BM25 field by alias then use collection name
        expected: alias and collection name paths both observe the new schema and can search generated BM25 output
        """
        client = self._client()

        # Step 1: Create collection alias.
        collection_name = cf.gen_collection_name_by_testcase_name()
        alias_name = f"{collection_name}_alias"

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )
        client.create_alias(collection_name, alias_name)

        client.insert(
            collection_name=collection_name,
            data=[
                {"id": 0, "text": "alpha alias collection name add", "vec": [0.0, 0.0, 0.0, 0.0]},
            ],
        )
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)

        alias_desc = client.describe_collection(alias_name)
        assert "sparse" not in [field["name"] for field in alias_desc["fields"]]
        assert "bm25_fn" not in [func["name"] for func in alias_desc.get("functions", [])]

        # Step 2: Execute add_function_field through collection name with the bound sparse index.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        # Step 3: Verify alias describe/load/search observes the new schema and bound index.
        alias_desc = client.describe_collection(alias_name)
        assert "sparse" in [field["name"] for field in alias_desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in alias_desc.get("functions", [])]

        assert self.wait_for_index_ready(client, alias_name, index_name="sparse", timeout=60)
        client.load_collection(alias_name)

        self.wait_for_search_hit(
            client,
            alias_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 alias path after collection-name add",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        client.drop_alias(alias_name)
        self.drop_collection(client, collection_name)

        # Step 4: Reverse path: add_function_field through alias, then use collection name to index/load/search.
        reverse_collection_name = cf.gen_collection_name_by_testcase_name()
        reverse_alias_name = f"{reverse_collection_name}_alias"

        reverse_schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        reverse_schema.add_field("id", DataType.INT64, is_primary=True)
        reverse_schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        reverse_schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=reverse_collection_name,
            schema=reverse_schema,
            index_params=index_params,
            consistency_level="Strong",
        )
        client.create_alias(reverse_collection_name, reverse_alias_name)

        client.insert(
            collection_name=reverse_collection_name,
            data=[
                {"id": 10, "text": "beta alias add collection name search", "vec": [1.0, 0.0, 0.0, 0.0]},
            ],
        )
        client.flush(reverse_collection_name)
        assert self.wait_for_index_ready(client, reverse_collection_name, index_name="vec", timeout=120)

        reverse_alias_desc = client.describe_collection(reverse_alias_name)
        assert "sparse" not in [field["name"] for field in reverse_alias_desc["fields"]]
        assert "bm25_fn" not in [func["name"] for func in reverse_alias_desc.get("functions", [])]

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(reverse_alias_name, sparse_field, bm25_function, index_params=bound_index_params)

        reverse_desc = client.describe_collection(reverse_collection_name)
        assert "sparse" in [field["name"] for field in reverse_desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in reverse_desc.get("functions", [])]

        assert self.wait_for_index_ready(client, reverse_collection_name, index_name="sparse", timeout=60)
        client.load_collection(reverse_collection_name)

        self.wait_for_search_hit(
            client,
            reverse_collection_name,
            data=["beta"],
            anns_field="sparse",
            expected_id=10,
            label="BM25 collection path after alias add",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        client.drop_alias(reverse_alias_name)
        self.drop_collection(client, reverse_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_after_delete_upsert_history(self):
        """
        TC-13: Delete / Upsert before add_function_field.

        target: verify add_function_field backfill uses the latest visible row state
        method: delete one historical row and upsert another before add_function_field, then search the added BM25 field
        expected: deleted row is not searchable; upserted row uses updated text; old text does not pollute BM25 output
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create collection, insert historical rows, and flush them to sealed segments.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        historical_rows = [
            {"id": 1, "text": "deletedonly alpha should be deleted", "vec": [1.0, 0.0, 0.0, 0.0]},
            {"id": 2, "text": "oldonly beta old text", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 3, "text": "keepgamma gamma keep text", "vec": [0.0, 0.0, 1.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=historical_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)

        # Step 2: Delete id=1 and upsert id=2 before add_function_field.
        client.delete(collection_name=collection_name, filter="id == 1")
        client.upsert(
            collection_name=collection_name,
            data=[
                {"id": 2, "text": "updatedonly beta updated text", "vec": [0.0, 1.0, 1.0, 0.0]},
            ],
        )

        # Step 3: Flush to persist delete delta and upserted latest row state.
        client.flush(collection_name)

        visible_rows = client.query(
            collection_name,
            filter="id in [1, 2, 3]",
            output_fields=["id", "text"],
        )
        visible_by_id = {row["id"]: row for row in visible_rows}
        assert 1 not in visible_by_id
        assert visible_by_id[2]["text"] == "updatedonly beta updated text"
        assert visible_by_id[3]["text"] == "keepgamma gamma keep text"

        # Step 4: Execute add_function_field after delete/upsert state is persisted.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        # Step 5: Wait for the bound sparse index build and load the added function output field.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=60)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        # Step 6: Wait for user-visible BM25 search readiness on the latest upserted and kept rows.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["updatedonly"],
            anns_field="sparse",
            expected_id=2,
            label="BM25 after pre-add upsert uses updated text",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            filter="id == 2",
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["keepgamma"],
            anns_field="sparse",
            expected_id=3,
            label="BM25 after pre-add delete/upsert keeps unchanged row",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            filter="id == 3",
        )

        # Step 7: Deleted historical text must not be backfilled into searchable BM25 output.
        deleted_search = client.search(
            collection_name,
            data=["deletedonly"],
            anns_field="sparse",
            limit=5,
            output_fields=["id", "text"],
            search_params={"metric_type": "BM25"},
            filter="id == 1",
        )
        assert len(deleted_search[0]) == 0

        # Step 8 and Step 9: Upserted row should match updated text, not stale old text.
        stale_search = client.search(
            collection_name,
            data=["oldonly"],
            anns_field="sparse",
            limit=5,
            output_fields=["id", "text"],
            search_params={"metric_type": "BM25"},
            filter="id == 2",
        )
        assert len(stale_search[0]) == 0

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_on_loaded_collection_no_reload(self):
        """
        TC-14: Pre-loaded collection add_function_field does not require extra load.

        target: verify add_function_field on a loaded collection keeps the new BM25 field usable without explicit reload
        method: load collection before add_function_field, create sparse index, then search without calling load_collection again
        expected: collection remains loaded and BM25 search works without user-triggered reload
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create collection, insert historical text rows, and flush.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        historical_rows = [
            {"id": 0, "text": "preloaded alpha document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "preloaded beta document", "vec": [1.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=historical_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)

        # Step 2: Load collection before add_function_field and verify load state.
        client.load_collection(collection_name)
        load_state = self.get_load_state(client, collection_name)[0]
        assert str(load_state["state"]) == "Loaded"

        # Step 3: Execute add_function_field while collection is already loaded.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        assert "sparse" in [field["name"] for field in desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]

        # Step 4: Wait for the bound sparse index build of the added output field.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=60)

        # Step 5: Do not call load_collection/release_collection here.
        # Step 6 and Step 7: Search directly through the added BM25 field.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 pre-loaded collection without reload",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=30,
        )

        # Step 8: Verify collection load state remains loaded after schema evolution and search.
        load_state = self.get_load_state(client, collection_name)[0]
        assert str(load_state["state"]) == "Loaded"

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L3, "vectorless")
    def test_add_bm25_function_field_to_collection_without_vector(self):
        """
        target: add a BM25 function field to a collection that has no vector field
        method: load the collection with no index at all, write sealed, deleted and growing rows,
                add the BM25 function field while loaded, write rows after the add, search without
                reload, then drop the function field
        expected: the output field is the first vector field of the collection; the collection stays
                  loaded; a word in every row returns exactly the live rows, old sealed and growing rows
                  included and deleted rows excluded; after the drop the collection has no vector field
                  again, search returns that error and it loads with no index
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create a collection without a vector field and load it with no index at all.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        client.create_collection(collection_name=collection_name, schema=schema, consistency_level="Strong")

        def rows(ids):
            return [{"id": i, "text": f"common row{i} document"} for i in ids]

        client.insert(collection_name, rows(range(0, 100)))
        client.flush(collection_name)
        client.insert(collection_name, rows(range(100, 200)))
        client.flush(collection_name)
        client.delete(collection_name, ids=list(range(0, 10)))
        client.insert(collection_name, rows(range(200, 250)))  # left growing
        client.load_collection(collection_name)

        # Step 2: Add the BM25 function field with its bound index while the collection is loaded.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        vector_fields = [f["name"] for f in desc["fields"] if "VECTOR" in DataType(f["type"]).name]
        assert vector_fields == ["sparse"]
        assert "bm25_fn" in [func["name"] for func in desc.get("functions", [])]
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)

        # Step 3: Rows written after the add get their output at write time.
        client.insert(collection_name, rows(range(250, 300)))
        live_ids = list(range(10, 300))

        # Step 4: Without reload, the word in every row returns exactly the live rows.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["common"],
            anns_field="sparse",
            expected_id=None,
            label="BM25 added to a collection without a vector field",
            search_params={"metric_type": "BM25"},
            limit=len(live_ids) + 10,
            expected_ids=set(live_ids),
            expected_count=len(live_ids),
            timeout=60,
        )
        assert str(self.get_load_state(client, collection_name)[0]["state"]) == "Loaded"
        hits = client.search(
            collection_name, data=["row5"], anns_field="sparse", limit=3, search_params={"metric_type": "BM25"}
        )
        assert [hit["id"] for hit in hits[0]] == [], "a deleted row was returned"

        # Step 5: Drop the function field: the collection has no vector field again.
        client.drop_function_field(collection_name, "bm25_fn")
        desc = client.describe_collection(collection_name)
        assert [f["name"] for f in desc["fields"] if "VECTOR" in DataType(f["type"]).name] == []
        self.search(
            client,
            collection_name,
            data=["common"],
            anns_field="sparse",
            limit=3,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: 1100, ct.err_msg: "has no vector field, search is not supported"},
        )
        client.release_collection(collection_name)
        client.load_collection(collection_name)
        res = client.query(collection_name, filter="", output_fields=["count(*)"])
        assert res[0]["count(*)"] == len(live_ids)

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_function_field_matches_existing_bm25_and_minhash_output(self):
        """
        TC-15: BM25 / MinHash old-vs-added function output equivalence.

        target: verify added function output matches an existing function output with the same input and params
        method: create base BM25/MinHash function output at collection creation, add another output later, compare search results
        expected: base and added output fields return the same topK ids, and distances match when SDK exposes them
        """
        client = self._client()

        # BM25 sub-scenario.
        bm25_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_bm25"

        # Step 1: Create collection with initial BM25 function output sparse_base.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("sparse_base", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_function(
            Function(
                name="bm25_base_fn",
                function_type=FunctionType.BM25,
                input_field_names=["text"],
                output_field_names=["sparse_base"],
            )
        )

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        index_params.add_index(field_name="sparse_base", index_type="AUTOINDEX", metric_type="BM25")

        client.create_collection(
            collection_name=bm25_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        # Step 2: Insert distinguishable text rows and flush.
        bm25_rows = [
            {"id": 0, "text": "alpha equivalence base document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "alpha equivalence nearby document", "vec": [1.0, 0.0, 0.0, 0.0]},
            {"id": 2, "text": "beta equivalence base document", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 3, "text": "gamma unrelated document", "vec": [0.0, 0.0, 1.0, 0.0]},
        ]
        client.insert(collection_name=bm25_collection_name, data=bm25_rows)
        client.flush(bm25_collection_name)
        assert self.wait_for_index_ready(client, bm25_collection_name, index_name="vec", timeout=120)
        assert self.wait_for_index_ready(client, bm25_collection_name, index_name="sparse_base", timeout=120)

        # Step 3: Load base output and record base BM25 search results.
        client.load_collection(bm25_collection_name)
        bm25_queries = ["alpha", "beta"]
        bm25_base_results = {}
        for query_text in bm25_queries:
            search_res = client.search(
                bm25_collection_name,
                data=[query_text],
                anns_field="sparse_base",
                limit=3,
                output_fields=["id", "text"],
                search_params={"metric_type": "BM25"},
            )
            bm25_base_results[query_text] = search_res[0]
            assert len(search_res[0]) > 0

        # Step 5: Add BM25 function output sparse_added with the same input and params.
        sparse_added = FieldSchema(name="sparse_added", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_added_function = Function(
            name="bm25_added_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse_added"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse_added", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(
            bm25_collection_name, sparse_added, bm25_added_function, index_params=bound_index_params
        )

        # Step 6 and Step 7: Wait for the bound index build and backfill/search convergence.
        assert self.wait_for_index_ready(client, bm25_collection_name, index_name="sparse_added", timeout=60)

        # Step 8 and Step 9: Search added output and compare topK id order and distances when present.
        for query_text in bm25_queries:
            base_res = bm25_base_results[query_text]
            base_ids = [hit["id"] for hit in base_res]
            added_res = self.wait_for_search_ids(
                client,
                bm25_collection_name,
                data=[query_text],
                anns_field="sparse_added",
                expected_ids=base_ids,
                label=f"BM25 added output for {query_text}",
                output_fields=["id", "text"],
                search_params={"metric_type": "BM25"},
            )

            for base_hit, added_hit in zip(base_res, added_res):
                if "distance" in base_hit and "distance" in added_hit:
                    assert abs(base_hit["distance"] - added_hit["distance"]) < 1e-6

        # Step 10: Release/load and repeat BM25 comparison.
        self.release_collection(client, bm25_collection_name)
        client.load_collection(bm25_collection_name)

        # A reload puts the added field's index back through the same load path,
        # so poll here for the same reason Step 8 does.
        for query_text in bm25_queries:
            base_res = self.wait_for_search_ids(
                client,
                bm25_collection_name,
                data=[query_text],
                anns_field="sparse_base",
                expected_ids=[hit["id"] for hit in bm25_base_results[query_text]],
                label=f"BM25 base output after reload for {query_text}",
                output_fields=["id", "text"],
                search_params={"metric_type": "BM25"},
            )
            self.wait_for_search_ids(
                client,
                bm25_collection_name,
                data=[query_text],
                anns_field="sparse_added",
                expected_ids=[hit["id"] for hit in base_res],
                label=f"BM25 added output after reload for {query_text}",
                output_fields=["id", "text"],
                search_params={"metric_type": "BM25"},
            )

        self.drop_collection(client, bm25_collection_name)

        # MinHash sub-scenario.
        minhash_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_minhash"
        minhash_num_hashes = 16
        minhash_dim = minhash_num_hashes * 32
        minhash_params = {"num_hashes": minhash_num_hashes, "shingle_size": 3}

        # Step 1: Create collection with initial MinHash function output mh_base.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=1024)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("mh_base", DataType.BINARY_VECTOR, dim=minhash_dim)
        schema.add_function(
            Function(
                name="minhash_base_fn",
                function_type=FunctionType.MINHASH,
                input_field_names=["doc"],
                output_field_names=["mh_base"],
                params=minhash_params,
            )
        )

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        index_params.add_index(
            field_name="mh_base",
            index_type="MINHASH_LSH",
            metric_type="MHJACCARD",
            params={"mh_lsh_band": 8},
        )

        client.create_collection(
            collection_name=minhash_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        # Step 2: Insert distinguishable MinHash text rows and flush.
        minhash_rows = [
            {"id": 10, "doc": "minhash alpha semantic document group zero", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 11, "doc": "minhash alpha semantic document group one", "vec": [1.0, 0.0, 0.0, 0.0]},
            {"id": 12, "doc": "minhash beta semantic document group two", "vec": [0.0, 1.0, 0.0, 0.0]},
            {"id": 13, "doc": "totally unrelated minhash text sample", "vec": [0.0, 0.0, 1.0, 0.0]},
        ]
        client.insert(collection_name=minhash_collection_name, data=minhash_rows)
        client.flush(minhash_collection_name)
        assert self.wait_for_index_ready(client, minhash_collection_name, index_name="vec", timeout=120)
        assert self.wait_for_index_ready(client, minhash_collection_name, index_name="mh_base", timeout=120)

        # Step 3 and Step 4: Load base output and record base MinHash search results.
        client.load_collection(minhash_collection_name)
        minhash_queries = [
            "minhash alpha semantic document group zero",
            "minhash beta semantic document group two",
        ]
        minhash_base_results = {}
        for query_text in minhash_queries:
            search_res = client.search(
                minhash_collection_name,
                data=[query_text],
                anns_field="mh_base",
                limit=3,
                output_fields=["id", "doc"],
                search_params={"metric_type": "MHJACCARD", "params": {}},
            )
            minhash_base_results[query_text] = search_res[0]
            assert len(search_res[0]) > 0

        # Step 5: Add MinHash function output mh_added with the same input and params.
        mh_added = FieldSchema(name="mh_added", dtype=DataType.BINARY_VECTOR, dim=minhash_dim)
        minhash_added_function = Function(
            name="minhash_added_fn",
            function_type=FunctionType.MINHASH,
            input_field_names=["doc"],
            output_field_names=["mh_added"],
            params=minhash_params,
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(
            field_name="mh_added",
            index_type="MINHASH_LSH",
            metric_type="MHJACCARD",
            params={"mh_lsh_band": 8},
        )
        client.add_function_field(
            minhash_collection_name, mh_added, minhash_added_function, index_params=bound_index_params
        )

        # Step 6 and Step 7: Wait for the bound MinHash index build and backfill/search convergence.
        assert self.wait_for_index_ready(client, minhash_collection_name, index_name="mh_added", timeout=60)

        # Step 8 and Step 9: Search added output and compare topK id order and distances when present.
        for query_text in minhash_queries:
            base_res = minhash_base_results[query_text]
            base_ids = [hit["id"] for hit in base_res]
            added_res = self.wait_for_search_ids(
                client,
                minhash_collection_name,
                data=[query_text],
                anns_field="mh_added",
                expected_ids=base_ids,
                label=f"MinHash added output for {query_text}",
                output_fields=["id", "doc"],
                search_params={"metric_type": "MHJACCARD", "params": {}},
            )

            for base_hit, added_hit in zip(base_res, added_res):
                if "distance" in base_hit and "distance" in added_hit:
                    assert abs(base_hit["distance"] - added_hit["distance"]) < 1e-6

        # Step 10: Release/load and repeat MinHash comparison.
        self.release_collection(client, minhash_collection_name)
        client.load_collection(minhash_collection_name)

        # Same reasoning as the BM25 reload above.
        for query_text in minhash_queries:
            base_res = self.wait_for_search_ids(
                client,
                minhash_collection_name,
                data=[query_text],
                anns_field="mh_base",
                expected_ids=[hit["id"] for hit in minhash_base_results[query_text]],
                label=f"MinHash base output after reload for {query_text}",
                output_fields=["id", "doc"],
                search_params={"metric_type": "MHJACCARD", "params": {}},
            )
            self.wait_for_search_ids(
                client,
                minhash_collection_name,
                data=[query_text],
                anns_field="mh_added",
                expected_ids=[hit["id"] for hit in base_res],
                label=f"MinHash added output after reload for {query_text}",
                output_fields=["id", "doc"],
                search_params={"metric_type": "MHJACCARD", "params": {}},
            )

        self.drop_collection(client, minhash_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_multiple_bm25_function_fields_sequentially(self):
        """
        TC-19: Multiple BM25 functions are added sequentially.

        target: verify multiple add_function_field operations can coexist on one collection
        method: add title->sparse_title first, then body->sparse_body, create indexes and search each field
        expected: function/field ids do not conflict, and BM25 search on each output field does not mix data
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        # Step 1: Create collection with two analyzer-enabled source fields.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("title", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("body", DataType.VARCHAR, max_length=2048, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        rows = [
            {
                "id": 0,
                "title": "titletoken alpha headline",
                "body": "bodytoken apple paragraph",
                "vec": [0.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 1,
                "title": "titletoken beta headline",
                "body": "bodytoken banana paragraph",
                "vec": [1.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 2,
                "title": "other gamma headline",
                "body": "bodytoken cherry paragraph",
                "vec": [0.0, 1.0, 0.0, 0.0],
            },
        ]
        client.insert(collection_name=collection_name, data=rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 2: Add title -> sparse_title.
        sparse_title = FieldSchema(name="sparse_title", dtype=DataType.SPARSE_FLOAT_VECTOR)
        title_function = Function(
            name="bm25_title_fn",
            function_type=FunctionType.BM25,
            input_field_names=["title"],
            output_field_names=["sparse_title"],
        )
        title_bound_index_params = client.prepare_index_params()
        title_bound_index_params.add_index(
            field_name="sparse_title", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25"
        )
        client.add_function_field(collection_name, sparse_title, title_function, index_params=title_bound_index_params)

        # Step 3: Add body -> sparse_body.
        sparse_body = FieldSchema(name="sparse_body", dtype=DataType.SPARSE_FLOAT_VECTOR)
        body_function = Function(
            name="bm25_body_fn",
            function_type=FunctionType.BM25,
            input_field_names=["body"],
            output_field_names=["sparse_body"],
        )
        body_bound_index_params = client.prepare_index_params()
        body_bound_index_params.add_index(
            field_name="sparse_body", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25"
        )
        client.add_function_field(collection_name, sparse_body, body_function, index_params=body_bound_index_params)

        desc = client.describe_collection(collection_name)
        field_names = [field["name"] for field in desc["fields"]]
        function_names = [func["name"] for func in desc.get("functions", [])]
        assert "sparse_title" in field_names
        assert "sparse_body" in field_names
        assert "bm25_title_fn" in function_names
        assert "bm25_body_fn" in function_names

        # Step 4: Wait for the bound index builds of both added BM25 output fields.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse_title", timeout=60)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse_body", timeout=60)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        # Step 5: Search each anns_field and verify the outputs do not mix source fields.
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["alpha"],
            anns_field="sparse_title",
            expected_id=0,
            label="BM25 multiple functions title field",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "title", "body"],
            filter="id == 0",
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["banana"],
            anns_field="sparse_body",
            expected_id=1,
            label="BM25 multiple functions body field",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "title", "body"],
            filter="id == 1",
        )

        title_term_on_body = client.search(
            collection_name,
            data=["alpha"],
            anns_field="sparse_body",
            limit=5,
            output_fields=["id", "title", "body"],
            search_params={"metric_type": "BM25"},
            filter="id == 0",
        )
        assert len(title_term_on_body[0]) == 0

        body_term_on_title = client.search(
            collection_name,
            data=["banana"],
            anns_field="sparse_title",
            limit=5,
            output_fields=["id", "title", "body"],
            search_params={"metric_type": "BM25"},
            filter="id == 1",
        )
        assert len(body_term_on_title[0]) == 0

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_respects_analyzer_params(self):
        """
        TC-20: Analyzer parameter basic matrix.

        target: verify BM25 added by add_function_field uses the source field analyzer params
        method: add BM25 fields on identical text fields with different analyzer filters, then compare search behavior
        expected: analyzer params remain unchanged and BM25 output follows each source analyzer
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        standard_analyzer_params = {"tokenizer": "standard"}
        filtered_analyzer_params = {
            "tokenizer": "standard",
            "filter": [
                {
                    "type": "length",
                    "max": 4,
                }
            ],
        }

        def analyzer_params_from_desc(desc, field_name):
            field = next(field for field in desc["fields"] if field["name"] == field_name)
            return json.loads(field["params"]["analyzer_params"])

        # Step 1: Create two text fields with identical data but different analyzer params.
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field(
            "standard_text",
            DataType.VARCHAR,
            max_length=1024,
            enable_analyzer=True,
            analyzer_params=standard_analyzer_params,
        )
        schema.add_field(
            "filtered_text",
            DataType.VARCHAR,
            max_length=1024,
            enable_analyzer=True,
            analyzer_params=filtered_analyzer_params,
        )
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        before_add_desc = client.describe_collection(collection_name)
        assert analyzer_params_from_desc(before_add_desc, "standard_text") == standard_analyzer_params
        assert analyzer_params_from_desc(before_add_desc, "filtered_text") == filtered_analyzer_params

        rows = [
            {
                "id": 0,
                "standard_text": "longtoken tiny",
                "filtered_text": "longtoken tiny",
                "vec": [0.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 1,
                "standard_text": "another mediumword mini",
                "filtered_text": "another mediumword mini",
                "vec": [1.0, 0.0, 0.0, 0.0],
            },
        ]
        client.insert(collection_name=collection_name, data=rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        # Step 2: Add BM25 function fields for both source fields.
        sparse_standard = FieldSchema(name="sparse_standard", dtype=DataType.SPARSE_FLOAT_VECTOR)
        standard_function = Function(
            name="bm25_standard_fn",
            function_type=FunctionType.BM25,
            input_field_names=["standard_text"],
            output_field_names=["sparse_standard"],
        )
        standard_bound_index_params = client.prepare_index_params()
        standard_bound_index_params.add_index(
            field_name="sparse_standard", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25"
        )
        client.add_function_field(
            collection_name, sparse_standard, standard_function, index_params=standard_bound_index_params
        )

        sparse_filtered = FieldSchema(name="sparse_filtered", dtype=DataType.SPARSE_FLOAT_VECTOR)
        filtered_function = Function(
            name="bm25_filtered_fn",
            function_type=FunctionType.BM25,
            input_field_names=["filtered_text"],
            output_field_names=["sparse_filtered"],
        )
        filtered_bound_index_params = client.prepare_index_params()
        filtered_bound_index_params.add_index(
            field_name="sparse_filtered", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25"
        )
        client.add_function_field(
            collection_name, sparse_filtered, filtered_function, index_params=filtered_bound_index_params
        )

        after_add_desc = client.describe_collection(collection_name)
        field_names = [field["name"] for field in after_add_desc["fields"]]
        function_names = [func["name"] for func in after_add_desc.get("functions", [])]
        assert "sparse_standard" in field_names
        assert "sparse_filtered" in field_names
        assert "bm25_standard_fn" in function_names
        assert "bm25_filtered_fn" in function_names
        assert analyzer_params_from_desc(after_add_desc, "standard_text") == standard_analyzer_params
        assert analyzer_params_from_desc(after_add_desc, "filtered_text") == filtered_analyzer_params

        # Step 3: Wait for the bound index builds and verify analyzer-specific BM25 behavior.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse_standard", timeout=60)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse_filtered", timeout=60)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["longtoken"],
            anns_field="sparse_standard",
            expected_id=0,
            label="BM25 standard analyzer keeps long token",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "standard_text", "filtered_text"],
            filter="id == 0",
        )
        filtered_long_token = client.search(
            collection_name,
            data=["longtoken"],
            anns_field="sparse_filtered",
            limit=5,
            output_fields=["id", "standard_text", "filtered_text"],
            search_params={"metric_type": "BM25"},
            filter="id == 0",
        )
        assert len(filtered_long_token[0]) == 0

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["tiny"],
            anns_field="sparse_standard",
            expected_id=0,
            label="BM25 standard analyzer keeps short token",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "standard_text", "filtered_text"],
            filter="id == 0",
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["tiny"],
            anns_field="sparse_filtered",
            expected_id=0,
            label="BM25 filtered analyzer keeps short token",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "standard_text", "filtered_text"],
            filter="id == 0",
        )

        final_desc = client.describe_collection(collection_name)
        assert analyzer_params_from_desc(final_desc, "standard_text") == standard_analyzer_params
        assert analyzer_params_from_desc(final_desc, "filtered_text") == filtered_analyzer_params

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_added_bm25_function_field_in_hybrid_search(self):
        """
        TC-21: Added BM25 function field participates in hybrid search.

        target: verify add_function_field BM25 output can be used as one hybrid search request
        method: combine dense AnnSearchRequest and added BM25 AnnSearchRequest with WeightedRanker and RRFRanker
        expected: old sealed, post-add growing, and post-flush/reload rows are returned by hybrid search
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        def assert_hybrid_hit(query_vector, query_text, expected_id, dense_expected_id, ranker, label):
            dense_only = client.search(
                collection_name,
                data=[query_vector],
                anns_field="vec",
                limit=1,
                output_fields=["id"],
                search_params={"metric_type": "L2"},
            )
            dense_only_ids = [hit["id"] for hit in dense_only[0]]
            assert dense_only_ids == [dense_expected_id], (
                f"{label} dense-only expected {dense_expected_id}, got {dense_only_ids}"
            )
            assert expected_id not in dense_only_ids, f"{label} dense-only unexpectedly hit {expected_id}"

            bm25_only = client.search(
                collection_name,
                data=[query_text],
                anns_field="sparse",
                limit=1,
                output_fields=["id", "text"],
                search_params={"metric_type": "BM25"},
            )
            bm25_only_ids = [hit["id"] for hit in bm25_only[0]]
            assert bm25_only_ids == [expected_id], f"{label} BM25-only expected {expected_id}, got {bm25_only_ids}"

            dense_req = AnnSearchRequest(
                data=[query_vector],
                anns_field="vec",
                param={"metric_type": "L2", "params": {}},
                limit=1,
            )
            bm25_req = AnnSearchRequest(
                data=[query_text],
                anns_field="sparse",
                param={"metric_type": "BM25", "params": {}},
                limit=1,
            )
            res = client.hybrid_search(
                collection_name,
                reqs=[dense_req, bm25_req],
                ranker=ranker,
                limit=2,
                output_fields=["id", "text"],
            )
            hit_ids = [hit["id"] for hit in res[0]]
            assert expected_id in hit_ids, f"{label} expected BM25 id {expected_id}, got {hit_ids}"
            assert dense_expected_id in hit_ids, f"{label} expected dense id {dense_expected_id}, got {hit_ids}"
            return res

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        old_rows = [
            {"id": 0, "text": "hybridold lexical anchor", "vec": [100.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "dense old distractor", "vec": [0.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=old_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_hybrid_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=120)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        assert_hybrid_hit(
            [0.0, 0.0, 0.0, 0.0],
            "hybridold",
            0,
            1,
            WeightedRanker(0.5, 0.5),
            "weighted old sealed hybrid",
        )
        assert_hybrid_hit(
            [0.0, 0.0, 0.0, 0.0],
            "hybridold",
            0,
            1,
            RRFRanker(),
            "rrf old sealed hybrid",
        )

        new_rows = [
            {"id": 100, "text": "hybridnew lexical anchor", "vec": [200.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=new_rows)

        assert_hybrid_hit(
            [0.0, 0.0, 0.0, 0.0],
            "hybridnew",
            100,
            1,
            WeightedRanker(0.5, 0.5),
            "weighted new growing hybrid",
        )

        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=120)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        assert_hybrid_hit(
            [0.0, 0.0, 0.0, 0.0],
            "hybridnew",
            100,
            1,
            WeightedRanker(0.5, 0.5),
            "weighted new sealed hybrid after reload",
        )
        assert_hybrid_hit(
            [0.0, 0.0, 0.0, 0.0],
            "hybridnew",
            100,
            1,
            RRFRanker(),
            "rrf new sealed hybrid after reload",
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_output_fields_query_semantics(self):
        """
        TC-22: output_fields and query semantics for added BM25 function output.

        target: verify ordinary fields remain retrievable and raw BM25 output is not retrievable
        method: add BM25 function field, search normally, query with "*", then request sparse raw output explicitly
        expected: ordinary fields are returned; raw sparse output requests fail with clear error
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        rows = [
            {"id": 0, "text": "tc22 visible lexical document", "vec": [0.0, 0.0, 0.0, 0.0]},
            {"id": 1, "text": "tc22 unrelated document", "vec": [1.0, 0.0, 0.0, 0.0]},
        ]
        client.insert(collection_name=collection_name, data=rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_output_fields_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=120)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["visible"],
            anns_field="sparse",
            expected_id=0,
            label="BM25 output fields baseline search",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
        )

        query_star = client.query(
            collection_name,
            filter="id == 0",
            output_fields=["*"],
        )
        assert len(query_star) == 1
        assert query_star[0]["id"] == 0
        assert query_star[0]["text"] == "tc22 visible lexical document"
        assert "vec" in query_star[0]
        assert "sparse" not in query_star[0]

        raw_sparse_error = {
            ct.err_code: 1100,
            ct.err_msg: "not allowed to retrieve raw data of field sparse: invalid parameter",
        }

        self.query(
            client,
            collection_name,
            filter="id == 0",
            output_fields=["sparse"],
            check_task=CheckTasks.err_res,
            check_items=raw_sparse_error,
        )

        self.query(
            client,
            collection_name,
            filter="id == 0",
            output_fields=["id", "text", "sparse"],
            check_task=CheckTasks.err_res,
            check_items=raw_sparse_error,
        )

        self.search(
            client,
            collection_name,
            data=["visible"],
            anns_field="sparse",
            limit=5,
            output_fields=["id", "text", "sparse"],
            search_params={"metric_type": "BM25"},
            check_task=CheckTasks.err_res,
            check_items=raw_sparse_error,
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_with_multi_analyzer_by_field(self):
        """
        TC-24: Multi-analyzer / by_field BM25 input.

        target: verify add_function_field keeps the input field multi-analyzer by_field behavior
        method: add BM25 output on a VARCHAR field with multi_analyzer_params and search by analyzer_name
        expected: rows are tokenized by the analyzer selected from the language field
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        multi_analyzer_params = {
            "by_field": "language",
            "analyzers": {
                "en": {"type": "english"},
                "default": {
                    "tokenizer": "standard",
                    "filter": [{"type": "length", "max": 4}],
                },
            },
            "alias": {"eng": "en"},
        }

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("language", DataType.VARCHAR, max_length=16)
        schema.add_field(
            "text",
            DataType.VARCHAR,
            max_length=1024,
            enable_analyzer=True,
            multi_analyzer_params=multi_analyzer_params,
        )
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")

        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        rows = [
            {
                "id": 0,
                "language": "en",
                "text": "running tc24englishanchor",
                "vec": [0.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 1,
                "language": "eng",
                "text": "running tc24aliasanchor",
                "vec": [1.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 2,
                "language": "unknown",
                "text": "tiny tc24defaultlonganchor",
                "vec": [2.0, 0.0, 0.0, 0.0],
            },
        ]
        client.insert(collection_name=collection_name, data=rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        before_add_desc = client.describe_collection(collection_name)
        text_field_before = next(field for field in before_add_desc["fields"] if field["name"] == "text")
        assert json.loads(text_field_before["params"]["multi_analyzer_params"]) == multi_analyzer_params

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_multi_analyzer_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        after_add_desc = client.describe_collection(collection_name)
        text_field_after = next(field for field in after_add_desc["fields"] if field["name"] == "text")
        assert json.loads(text_field_after["params"]["multi_analyzer_params"]) == multi_analyzer_params

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=120)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["running"],
            anns_field="sparse",
            expected_id=0,
            label="multi-analyzer english by_field",
            search_params={"metric_type": "BM25", "analyzer_name": "en"},
            output_fields=["id", "language", "text"],
            filter='language == "en"',
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["running"],
            anns_field="sparse",
            expected_id=1,
            label="multi-analyzer alias by_field",
            search_params={"metric_type": "BM25", "analyzer_name": "en"},
            output_fields=["id", "language", "text"],
            filter='language == "eng"',
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["tiny"],
            anns_field="sparse",
            expected_id=2,
            label="multi-analyzer default by_field short token",
            search_params={"metric_type": "BM25", "analyzer_name": "default"},
            output_fields=["id", "language", "text"],
            filter='language == "unknown"',
        )

        filtered_long_res = client.search(
            collection_name=collection_name,
            data=["tc24defaultlonganchor"],
            anns_field="sparse",
            limit=5,
            output_fields=["id", "language", "text"],
            search_params={"metric_type": "BM25", "analyzer_name": "default"},
            filter='language == "unknown"',
        )
        assert [hit["id"] for hit in filtered_long_res[0]] == []

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_function_field_function_type_support_matrix(self):
        """
        TC-26: FunctionType support matrix.

        target: verify add_function_field has a clear support contract for each FunctionType
        method: add supported BM25/MINHASH function fields, then reject unsupported TEXTEMBEDDING/RERANK/UNKNOWN
        expected: supported types mutate schema; unsupported types fail clearly without partial schema mutation
        """
        client = self._client()

        # Step 1: BM25 is accepted by add_function_field and appears in schema.
        bm25_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_bm25"
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=bm25_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        bm25_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_type_matrix_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bm25_bound_index_params = client.prepare_index_params()
        bm25_bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(bm25_collection_name, bm25_field, bm25_function, index_params=bm25_bound_index_params)

        bm25_desc = client.describe_collection(bm25_collection_name)
        assert "sparse" in [field["name"] for field in bm25_desc["fields"]]
        assert ["bm25_type_matrix_fn"] == [func["name"] for func in bm25_desc.get("functions", [])]
        self.drop_collection(client, bm25_collection_name)

        # Step 2: MINHASH is accepted by add_function_field and appears in schema.
        minhash_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_minhash"
        minhash_num_hashes = 16
        minhash_dim = minhash_num_hashes * 32
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=1024)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=minhash_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        minhash_field = FieldSchema(name="mh", dtype=DataType.BINARY_VECTOR, dim=minhash_dim)
        minhash_function = Function(
            name="minhash_type_matrix_fn",
            function_type=FunctionType.MINHASH,
            input_field_names=["doc"],
            output_field_names=["mh"],
            params={"num_hashes": minhash_num_hashes, "shingle_size": 3},
        )
        minhash_bound_index_params = client.prepare_index_params()
        minhash_bound_index_params.add_index(field_name="mh", index_type="MINHASH_LSH", metric_type="MHJACCARD")
        client.add_function_field(
            minhash_collection_name, minhash_field, minhash_function, index_params=minhash_bound_index_params
        )

        minhash_desc = client.describe_collection(minhash_collection_name)
        assert "mh" in [field["name"] for field in minhash_desc["fields"]]
        assert ["minhash_type_matrix_fn"] == [func["name"] for func in minhash_desc.get("functions", [])]
        self.drop_collection(client, minhash_collection_name)

        # Step 3: Unsupported FunctionType values are rejected before any schema mutation.
        unsupported_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_unsupported"
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=unsupported_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        before_desc = client.describe_collection(unsupported_collection_name)
        before_schema_version = before_desc["schema_version"]
        before_field_names = [field["name"] for field in before_desc["fields"]]
        before_function_names = [func["name"] for func in before_desc.get("functions", [])]
        before_max_field_id = before_desc["properties"]["max_field_id"]

        unsupported_cases = [
            (
                "TEXTEMBEDDING",
                FieldSchema(name="te_vec", dtype=DataType.FLOAT_VECTOR, dim=4),
                Function(
                    name="te_type_matrix_fn",
                    function_type=FunctionType.TEXTEMBEDDING,
                    input_field_names=["text"],
                    output_field_names=["te_vec"],
                    params={"provider": "tei", "model_name": "BAAI/bge-small-en-v1.5"},
                ),
                2,
            ),
            (
                "RERANK",
                FieldSchema(name="rerank_out", dtype=DataType.FLOAT_VECTOR, dim=4),
                Function(
                    name="rerank_type_matrix_fn",
                    function_type=FunctionType.RERANK,
                    input_field_names=["text"],
                    output_field_names=["rerank_out"],
                ),
                3,
            ),
            (
                "UNKNOWN",
                FieldSchema(name="unknown_out", dtype=DataType.SPARSE_FLOAT_VECTOR),
                Function(
                    name="unknown_type_matrix_fn",
                    function_type=FunctionType.UNKNOWN,
                    input_field_names=["text"],
                    output_field_names=["unknown_out"],
                ),
                0,
            ),
        ]

        # Valid bound index params so the unsupported-function-type error stays the trigger.
        unsupported_case_index_params = client.prepare_index_params()
        unsupported_case_index_params.add_index(field_name="", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")

        for case_name, field_schema, function, function_type_value in unsupported_cases:
            self.add_function_field(
                client,
                unsupported_collection_name,
                field_schema,
                function,
                index_params=unsupported_case_index_params,
                check_task=CheckTasks.err_res,
                check_items={
                    ct.err_code: 1,
                    ct.err_msg: (
                        "add_function_field only supports FunctionType.BM25 with SPARSE_FLOAT_VECTOR "
                        "or FunctionType.MINHASH with BINARY_VECTOR for now, got "
                        f"{function_type_value}"
                    ),
                },
            )

            after_desc = client.describe_collection(unsupported_collection_name)
            assert after_desc["schema_version"] == before_schema_version, case_name
            assert [field["name"] for field in after_desc["fields"]] == before_field_names, case_name
            assert [func["name"] for func in after_desc.get("functions", [])] == before_function_names, case_name
            assert after_desc["properties"]["max_field_id"] == before_max_field_id, case_name

        self.drop_collection(client, unsupported_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_minhash_function_field_params_and_backfill(self):
        """
        TC-28: MinHash parameter boundary and backfill convergence.

        target: verify dynamic MinHash add_function_field with non-default params and clear parameter failures
        method: add MinHash output with num_hashes=32/shingle_size=5, search old/new rows, then verify invalid params fail
        expected: legal params are searchable across flush/reload; invalid params fail without partial schema mutation
        """
        client = self._client()

        # wait_for_search_hit retries search errors as well as misses, which this
        # local loop did not: a bound index can report ready before the query
        # node has loaded it.
        def assert_minhash_hit(collection_name, query_text, expected_id, label, timeout=60):
            return self.wait_for_search_hit(
                client,
                collection_name,
                data=[query_text],
                anns_field="mh",
                expected_id=expected_id,
                label=label,
                limit=5,
                output_fields=["id", "doc"],
                search_params={"metric_type": "MHJACCARD", "params": {}},
                timeout=timeout,
            )

        # Positive path: num_hashes=32, shingle_size=5, mh_lsh_band=8.
        collection_name = cf.gen_collection_name_by_testcase_name()
        num_hashes = 32
        dim = num_hashes * 32

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=2048)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        old_rows = [
            {
                "id": 0,
                "doc": "tc28 alpha cluster document historical zero shared phrase",
                "vec": [0.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 1,
                "doc": "tc28 alpha cluster document historical one shared phrase",
                "vec": [0.1, 0.0, 0.0, 0.0],
            },
            {
                "id": 2,
                "doc": "tc28 beta cluster document historical zero separate phrase",
                "vec": [1.0, 0.0, 0.0, 0.0],
            },
            {
                "id": 3,
                "doc": "tc28 gamma unrelated historical baseline text",
                "vec": [2.0, 0.0, 0.0, 0.0],
            },
        ]
        client.insert(collection_name=collection_name, data=old_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)

        mh_field = FieldSchema(name="mh", dtype=DataType.BINARY_VECTOR, dim=dim)
        mh_function = Function(
            name="minhash_params_backfill_fn",
            function_type=FunctionType.MINHASH,
            input_field_names=["doc"],
            output_field_names=["mh"],
            params={"num_hashes": num_hashes, "shingle_size": 5},
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(
            field_name="mh",
            index_type="MINHASH_LSH",
            metric_type="MHJACCARD",
            params={"mh_lsh_band": 8},
        )
        client.add_function_field(collection_name, mh_field, mh_function, index_params=bound_index_params)

        desc = client.describe_collection(collection_name)
        assert "mh" in [field["name"] for field in desc["fields"]]
        assert "minhash_params_backfill_fn" in [func["name"] for func in desc.get("functions", [])]

        assert self.wait_for_index_ready(client, collection_name, index_name="mh", timeout=120)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        assert_minhash_hit(
            collection_name,
            "tc28 alpha cluster document historical zero shared phrase",
            expected_id=0,
            label="MinHash old sealed backfill",
        )

        new_rows = [
            {
                "id": 100,
                "doc": "tc28 alpha cluster document growing new shared phrase",
                "vec": [0.2, 0.0, 0.0, 0.0],
            },
            {
                "id": 101,
                "doc": "tc28 beta cluster document growing new separate phrase",
                "vec": [1.1, 0.0, 0.0, 0.0],
            },
        ]
        client.insert(collection_name=collection_name, data=new_rows)

        assert_minhash_hit(
            collection_name,
            "tc28 alpha cluster document growing new shared phrase",
            expected_id=100,
            label="MinHash post-add growing",
        )

        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="mh", timeout=120)

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        assert_minhash_hit(
            collection_name,
            "tc28 beta cluster document growing new separate phrase",
            expected_id=101,
            label="MinHash post-add sealed after reload",
        )

        self.drop_collection(client, collection_name)

        # Negative path: output dim must equal num_hashes * 32.
        mismatch_collection_name = f"{cf.gen_collection_name_by_testcase_name()}_dim_mismatch"
        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=1024)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=mismatch_collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        before_desc = client.describe_collection(mismatch_collection_name)
        mismatch_field = FieldSchema(name="mh", dtype=DataType.BINARY_VECTOR, dim=256)
        mismatch_function = Function(
            name="minhash_dim_mismatch_fn",
            function_type=FunctionType.MINHASH,
            input_field_names=["doc"],
            output_field_names=["mh"],
            params={"num_hashes": 16, "shingle_size": 3},
        )
        mismatch_bound_index_params = client.prepare_index_params()
        mismatch_bound_index_params.add_index(field_name="mh", index_type="MINHASH_LSH", metric_type="MHJACCARD")
        self.add_function_field(
            client,
            mismatch_collection_name,
            mismatch_field,
            mismatch_function,
            index_params=mismatch_bound_index_params,
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1100,
                ct.err_msg: (
                    "minhash function output field 'mh' dim 256 does not match expected dim "
                    "(numHashes 16 * one minhash signature size of 32bit): invalid parameter"
                ),
            },
        )
        after_desc = client.describe_collection(mismatch_collection_name)
        assert [field["name"] for field in after_desc["fields"]] == [field["name"] for field in before_desc["fields"]]
        assert after_desc.get("functions", []) == before_desc.get("functions", [])

        # Negative path: shingle_size must be positive.
        bad_shingle_field = FieldSchema(name="mh_bad_shingle", dtype=DataType.BINARY_VECTOR, dim=512)
        bad_shingle_function = Function(
            name="minhash_bad_shingle_fn",
            function_type=FunctionType.MINHASH,
            input_field_names=["doc"],
            output_field_names=["mh_bad_shingle"],
            params={"num_hashes": 16, "shingle_size": 0},
        )
        bad_shingle_bound_index_params = client.prepare_index_params()
        bad_shingle_bound_index_params.add_index(
            field_name="mh_bad_shingle", index_type="MINHASH_LSH", metric_type="MHJACCARD"
        )
        self.add_function_field(
            client,
            mismatch_collection_name,
            bad_shingle_field,
            bad_shingle_function,
            index_params=bad_shingle_bound_index_params,
            check_task=CheckTasks.err_res,
            check_items={
                ct.err_code: 1100,
                ct.err_msg: "param shingle_size:0 must be positive: invalid parameter",
            },
        )
        final_desc = client.describe_collection(mismatch_collection_name)
        assert [field["name"] for field in final_desc["fields"]] == [field["name"] for field in before_desc["fields"]]
        assert final_desc.get("functions", []) == before_desc.get("functions", [])

        self.drop_collection(client, mismatch_collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_add_bm25_function_field_post_create_base_index_small_total_rows(self):
        """
        TC-35 / #51366: Post-create base index with total rows below the physical-index threshold.

        target: verify added BM25 field becomes searchable when the base vec index is created after collection
        method: create vec index separately, insert 12 old rows, add BM25 field, insert 500 rows, wait for the
            sparse index to report all 512 rows ready, then search without reloading
        expected: after the sparse index is ready, BM25 search returns all five requested hits without release/reload
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        query_text = "bm25_repro_token"
        historical_row_count = 12
        post_add_row_count = 500
        search_limit = 5
        total_row_count = historical_row_count + post_add_row_count
        assert total_row_count == 512
        assert total_row_count < 1024

        def vector_for_id(row_id):
            return [float(row_id), float(row_id % 7), float(row_id % 5), float(row_id % 3)]

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)

        # The post-create base index path is the key difference from the control case.
        self.create_collection(
            client,
            collection_name,
            schema=schema,
            consistency_level="Strong",
        )
        dense_index = client.prepare_index_params()
        dense_index.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_index(collection_name=collection_name, index_params=dense_index)

        client.insert(
            collection_name=collection_name,
            data=[
                {
                    "id": i,
                    "vec": vector_for_id(i),
                    "text": f"existing bm25 document group {i % 4}",
                }
                for i in range(historical_row_count)
            ],
        )
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=180)
        dense_index_info = client.describe_index(collection_name, index_name="vec")
        assert dense_index_info["state"] == "Finished"
        assert dense_index_info["pending_index_rows"] == 0
        client.load_collection(collection_name)

        sparse_index = client.prepare_index_params()
        sparse_index.add_index(
            field_name="sparse_bm25",
            index_type="SPARSE_INVERTED_INDEX",
            metric_type="BM25",
        )
        client.add_function_field(
            collection_name,
            FieldSchema("sparse_bm25", DataType.SPARSE_FLOAT_VECTOR),
            Function(
                name="bm25_repro_fn",
                function_type=FunctionType.BM25,
                input_field_names=["text"],
                output_field_names=["sparse_bm25"],
            ),
            index_params=sparse_index,
        )

        client.insert(
            collection_name=collection_name,
            data=[
                {
                    "id": 30000 + i,
                    "vec": vector_for_id(30000 + i),
                    "text": f"{query_text} document group {i % 4}",
                }
                for i in range(post_add_row_count)
            ],
        )
        client.flush(collection_name)

        stats = client.get_collection_stats(collection_name)
        assert stats["row_count"] == total_row_count

        # Reproduce the post-index-ready state from #51366 before checking search visibility.
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse_bm25", timeout=180)
        sparse_index_info = client.describe_index(collection_name, index_name="sparse_bm25")
        assert sparse_index_info["state"] == "Finished"
        assert sparse_index_info["total_rows"] == total_row_count
        assert sparse_index_info["indexed_rows"] == total_row_count
        assert sparse_index_info["pending_index_rows"] == 0

        search_result = self.wait_for_search_hit(
            client,
            collection_name,
            data=[query_text],
            anns_field="sparse_bm25",
            expected_id=None,
            label="#51366 BM25 with post-create base index and 512 total rows",
            search_params={"metric_type": "BM25"},
            output_fields=["id"],
            limit=search_limit,
            timeout=60,
            expected_ids=range(30000, 30000 + post_add_row_count),
            expected_count=search_limit,
        )
        hit_ids = [hit["id"] for hit in search_result[0]]
        assert len(hit_ids) == search_limit
        assert all(30000 <= row_id < 30000 + post_add_row_count for row_id in hit_ids)

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_large_segment_true_index_build(self):
        """
        TC-36: Large sealed segment triggers real sparse index build.

        target: verify added BM25 output field can build sparse index on a segment above index build threshold
        method: insert 3000 sealed rows, add BM25 function field, create sparse index, then search old sealed data
        expected: sparse index finishes for all 3000 rows and old sealed rows are searchable after load/reload
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        row_count = 3000
        batch_size = 1000

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        for start in range(0, row_count, batch_size):
            rows = []
            for i in range(start, min(start + batch_size, row_count)):
                rows.append(
                    {
                        "id": i,
                        "text": f"tc36 large sealed true index token_{i} document",
                        "vec": [
                            float(i % 17) / 17.0,
                            float(i % 23) / 23.0,
                            float(i % 29) / 29.0,
                            float(i % 31) / 31.0,
                        ],
                    }
                )
            client.insert(collection_name=collection_name, data=rows)

        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=180)
        client.load_collection(collection_name)

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=240)
        sparse_index_info = client.describe_index(collection_name, index_name="sparse")
        assert sparse_index_info["total_rows"] >= row_count
        assert sparse_index_info["indexed_rows"] >= row_count
        assert sparse_index_info["pending_index_rows"] == 0

        client.load_collection(collection_name)
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["token_2048"],
            anns_field="sparse",
            expected_id=2048,
            label="BM25 large sealed true index",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )

        self.release_collection(client, collection_name)
        client.load_collection(collection_name)
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["token_2999"],
            anns_field="sparse",
            expected_id=2999,
            label="BM25 large sealed true index after release/load",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )

        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_add_bm25_function_field_snapshot_restore(self):
        """
        TC-29: Snapshot restore.

        target: verify snapshot restore preserves added BM25 function field schema and search semantics
        method: add BM25 function field, create snapshot, restore to a new collection, then verify schema/index/search
        expected: restored collection has added field/function and BM25 search works for old and post-add sealed rows
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        restored_collection_name = f"{collection_name}_restored"
        snapshot_name = cf.gen_unique_str("tc29_snapshot")
        old_row_count = 1500
        batch_size = 500

        def make_vec(seed):
            return [
                float(seed % 17) / 17.0,
                float(seed % 23) / 23.0,
                float(seed % 29) / 29.0,
                float(seed % 31) / 31.0,
            ]

        def wait_for_restore_complete(job_id, timeout=180):
            start_time = time.time()
            while time.time() - start_time < timeout:
                state, _ = self.get_restore_snapshot_state(client, job_id)
                if state.state == "RestoreSnapshotCompleted":
                    return state
                if state.state == "RestoreSnapshotFailed":
                    raise AssertionError(f"restore snapshot failed: {state.reason}")
                time.sleep(1)
            raise AssertionError(f"restore snapshot job {job_id} did not complete within {timeout}s")

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=1024, enable_analyzer=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        for start in range(0, old_row_count, batch_size):
            rows = []
            for i in range(start, min(start + batch_size, old_row_count)):
                rows.append(
                    {
                        "id": i,
                        "text": f"tc29snapold{i} historical snapshot restore document",
                        "vec": make_vec(i),
                    }
                )
            client.insert(collection_name=collection_name, data=rows)

        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=180)
        client.load_collection(collection_name)

        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=240)

        post_add_rows = [
            {"id": 2000, "text": "tc29snappost2000 post add sealed snapshot document", "vec": make_vec(2000)},
            {"id": 2001, "text": "tc29snappost2001 post add sealed snapshot document", "vec": make_vec(2001)},
        ]
        client.insert(collection_name=collection_name, data=post_add_rows)
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)

        self.wait_for_search_hit(
            client,
            collection_name,
            data=["tc29snapold1200"],
            anns_field="sparse",
            expected_id=1200,
            label="BM25 snapshot source old sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )
        self.wait_for_search_hit(
            client,
            collection_name,
            data=["tc29snappost2000"],
            anns_field="sparse",
            expected_id=2000,
            label="BM25 snapshot source post-add sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )

        self.create_snapshot(
            client,
            snapshot_name,
            collection_name,
            description="TC-29 add function field snapshot restore",
        )

        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        assert job_id > 0
        wait_for_restore_complete(job_id)

        restored_desc = client.describe_collection(restored_collection_name)
        assert "sparse" in [field["name"] for field in restored_desc["fields"]]
        assert "bm25_fn" in [func["name"] for func in restored_desc.get("functions", [])]

        restored_indexes = set(client.list_indexes(restored_collection_name))
        if "vec" not in restored_indexes:
            dense_index = client.prepare_index_params()
            dense_index.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
            client.create_index(restored_collection_name, dense_index, timeout=180)
        assert self.wait_for_index_ready(client, restored_collection_name, index_name="vec", timeout=180)

        if "sparse" not in restored_indexes:
            restored_sparse_index = client.prepare_index_params()
            restored_sparse_index.add_index(field_name="sparse", index_type="AUTOINDEX", metric_type="BM25")
            client.create_index(restored_collection_name, restored_sparse_index, timeout=180)
        assert self.wait_for_index_ready(client, restored_collection_name, index_name="sparse", timeout=240)

        client.load_collection(restored_collection_name)
        self.wait_for_search_hit(
            client,
            restored_collection_name,
            data=["tc29snapold1200"],
            anns_field="sparse",
            expected_id=1200,
            label="BM25 snapshot restored old sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )
        self.wait_for_search_hit(
            client,
            restored_collection_name,
            data=["tc29snappost2000"],
            anns_field="sparse",
            expected_id=2000,
            label="BM25 snapshot restored post-add sealed",
            search_params={"metric_type": "BM25"},
            output_fields=["id", "text"],
            timeout=60,
        )

        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)
        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L3, "vectorless")
    def test_add_bm25_function_field_on_backfilled_varchar_input(self):
        """
        target: verify BM25 add_function_field whose input VARCHAR was itself added after
                sealed data neither crashes datanode nor corrupts data (issue #52159)
        method: seal rows without the varchar; add_collection_field(varchar+analyzer);
                gate the bump on schema-version consistency stats; verify null backfill
                through output_fields; insert valued rows; add a BM25 function using the
                added varchar as input; gate again; verify search hits and per-row values
        expected: both bumps reach consistent==total; old rows read back null; BM25 hits
                  only valued rows; every row value byte-exact; total count intact
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        n_old, n_new = 50, 20

        schema = client.create_schema(enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("code", DataType.INT64)
        index_params = client.prepare_index_params()
        index_params.add_index(field_name="vec", index_type="AUTOINDEX", metric_type="L2")
        client.create_collection(
            collection_name=collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        # Feature-carrying sibling columns: every row's code/vec derive from its pk so the
        # final read-back can prove the bumps corrupted nothing besides adding fields.
        expected_code = {i: 1000 + i for i in range(n_old)}
        expected_vec = {i: [float(i), 0.0, 0.0, 0.0] for i in range(n_old)}
        client.insert(
            collection_name,
            [{"id": i, "vec": expected_vec[i], "code": expected_code[i]} for i in range(n_old)],
        )
        client.flush(collection_name)
        assert self.wait_for_index_ready(client, collection_name, index_name="vec", timeout=120)
        client.load_collection(collection_name)
        schema_version_initial = client.describe_collection(collection_name)["schema_version"]

        # Step 1: the future BM25 input field does not exist yet — add it now.
        client.add_collection_field(
            collection_name,
            field_name="doc_text",
            data_type=DataType.VARCHAR,
            max_length=512,
            nullable=True,
            enable_analyzer=True,
            analyzer_params={"tokenizer": "standard"},
        )
        schema_version_after_add_field = client.describe_collection(collection_name)["schema_version"]
        assert schema_version_after_add_field > schema_version_initial
        assert self.wait_for_schema_version_consistency(client, collection_name), (
            "add-field schema bump did not reach segment consistency"
        )

        # Step 2: value-level oracle — every sealed row reads back null for the added field.
        old_rows = client.query(collection_name, filter=f"id < {n_old}", output_fields=["id", "doc_text"], limit=n_old)
        assert len(old_rows) == n_old
        assert all(row["doc_text"] is None for row in old_rows)

        expected_text = {100 + i: f"docmarker row{100 + i} milvus backfilled input" for i in range(n_new)}
        expected_code.update({pk: 2000 + pk for pk in expected_text})
        expected_vec.update({pk: [0.0, float(pk), 0.0, 0.0] for pk in expected_text})
        client.insert(
            collection_name,
            [
                {"id": pk, "vec": expected_vec[pk], "code": expected_code[pk], "doc_text": text}
                for pk, text in expected_text.items()
            ],
        )
        client.flush(collection_name)

        # Step 3: BM25 whose input is the ADDED field — the function backfill must
        # materialize over segments where the input itself was backfilled null.
        sparse_field = FieldSchema(name="sparse", dtype=DataType.SPARSE_FLOAT_VECTOR)
        bm25_function = Function(
            name="bm25_fn",
            function_type=FunctionType.BM25,
            input_field_names=["doc_text"],
            output_field_names=["sparse"],
        )
        bound_index_params = client.prepare_index_params()
        bound_index_params.add_index(field_name="sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        client.add_function_field(collection_name, sparse_field, bm25_function, index_params=bound_index_params)

        schema_version_after_add_function = client.describe_collection(collection_name)["schema_version"]
        assert schema_version_after_add_function > schema_version_after_add_field
        assert self.wait_for_schema_version_consistency(client, collection_name), (
            "function-field schema bump did not reach segment consistency"
        )
        assert self.wait_for_index_ready(client, collection_name, index_name="sparse", timeout=180)
        self.release_collection(client, collection_name)
        client.load_collection(collection_name)

        search_res = self.wait_for_search_hit(
            client,
            collection_name,
            data=["docmarker row105"],
            anns_field="sparse",
            expected_id=105,
            label="BM25 on backfilled varchar input",
            search_params={"metric_type": "BM25"},
            output_fields=["id"],
            limit=10,
        )
        hit_ids = [hit["id"] for hit in search_res[0]]
        assert all(pk >= 100 for pk in hit_ids), f"null-input rows must not match: {hit_ids}"

        # Step 4: value-level integrity — the added column reads back null for old rows and
        # byte-exact for new rows, and the sibling columns still match what was inserted.
        all_rows = client.query(
            collection_name,
            filter="id >= 0",
            output_fields=["id", "doc_text", "code", "vec"],
            limit=n_old + n_new,
        )
        assert len(all_rows) == n_old + n_new
        for row in all_rows:
            pk = row["id"]
            assert row["doc_text"] == expected_text.get(pk), f"id={pk} doc_text mismatch"
            assert row["code"] == expected_code[pk], f"id={pk} sibling code corrupted"
            assert len(row["vec"]) == 4 and all(abs(a - b) < 1e-6 for a, b in zip(row["vec"], expected_vec[pk])), (
                f"id={pk} sibling vec corrupted"
            )

        self.drop_collection(client, collection_name)
