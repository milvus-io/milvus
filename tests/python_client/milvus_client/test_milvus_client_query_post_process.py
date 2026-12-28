"""Query PostProcess over gRPC while the PyMilvus Query builder only accepts QueryScan.

Resource-backed cases require MinIO and Proxy file-resource sync. The PyUDF
case also requires an enabled Proxy worker.
"""

import io
import json
import time
from contextlib import contextmanager

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from common.minio_comm import file_resource_path
from common.pyudf_helpers import build_wheel
from pymilvus import DataType, FunctionChain, FunctionChainStage, MilvusException
from pymilvus.client.prepare import Prepare
from pymilvus.client.utils import check_status
from pymilvus.function_chain import FunctionChainExpr, col, fn


def post_chain():
    return FunctionChain(FunctionChainStage.POST_PROCESS, name="pricing")


def rounded(source="price", output="rounded"):
    return post_chain().map(output, fn.round_decimal(col(source), decimal=0))


def wire(chain, *exports):
    proto = chain.to_proto()
    proto.output_columns.extend(exports)
    return proto


def query_response(page, chains, output_fields, expr="id > 0", **params):
    client, name = page
    request = Prepare.query_request(name, expr, output_fields, [], **params)
    request.function_chains.extend(chains)
    response = client._get_connection()._stub.Query(request, timeout=30)
    check_status(response.status)
    return response


def query(page, chains, output_fields, expr="id > 0", **params):
    response = query_response(page, chains, output_fields, expr, **params)
    return {field.field_name: field for field in response.fields_data}


@contextmanager
def file_resource(client, host, bucket, name, suffix, data):
    from minio import Minio

    storage = Minio(f"{host}:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
    if not storage.bucket_exists(bucket):
        storage.make_bucket(bucket)
    path = file_resource_path(f"query_post_process/{name}{suffix}")
    storage.put_object(bucket, path, io.BytesIO(data), len(data))
    try:
        client.add_file_resource(name=name, path=path)
        try:
            yield
        finally:
            client.remove_file_resource(name=name)
    finally:
        storage.remove_object(bucket, path)


def query_synced_resource(page, resource, chain, fields, **params):
    resources = (resource,) if isinstance(resource, str) else resource
    deadline = time.monotonic() + 30
    while True:
        try:
            return query(page, [chain], fields, **params)
        except MilvusException as exc:
            missing = "not found" in exc.message and any(name in exc.message for name in resources)
            if time.monotonic() >= deadline or not (missing or "file resource snapshot is not ready" in exc.message):
                raise
            time.sleep(0.5)


@pytest.mark.tags(CaseLabel.L1)
class TestMilvusClientQueryPostProcess(TestMilvusClientV2Base):
    @pytest.fixture
    def page(self):
        client = self._client()
        name = cf.gen_unique_str("query_post_process")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=True)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("price", DataType.FLOAT)
        schema.add_field("label", DataType.VARCHAR, max_length=16)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=indexes, consistency_level="Strong")
        values = [(1, 90.25, "first"), (2, 10.25, "second"), (3, 20.25, "third"), (4, 80.25, "fourth")]
        self.insert(
            client,
            name,
            [
                {
                    "id": pk,
                    "price": price,
                    "label": label,
                    "views": pk * 10,
                    "vector": [float(pk), 0.0],
                    **({"discount": pk} if pk <= 2 else {}),
                }
                for pk, price, label in values
            ],
        )
        return client, name

    def test_map_and_sort_final_page(self, page):
        chain = rounded().sort("rounded", desc=True)
        fields = query(page, [wire(chain, "rounded")], ["id", "price", "label"], offset=1, limit=2)
        assert set(fields) == {"id", "price", "label", "rounded"}
        assert list(fields["id"].scalars.long_data.data) == [3, 2]
        assert list(fields["price"].scalars.float_data.data) == [20.25, 10.25]
        assert list(fields["label"].scalars.string_data.data) == ["third", "second"]
        assert list(fields["rounded"].scalars.float_data.data) == [20.0, 10.0]

    @pytest.mark.parametrize(
        "with_struct,output_fields",
        [(False, ["id"]), (True, ["id"]), (True, ["id", "items"])],
        ids=["plain", "struct-not-requested", "struct-requested"],
    )
    def test_computed_column_in_output_fields(self, with_struct, output_fields):
        client = self._client()
        name = cf.gen_unique_str("query_post_output_fields")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        rows = [{"id": pk, "vector": [float(pk), 0.0]} for pk in range(1, 5)]
        if with_struct:
            items = client.create_struct_field_schema()
            items.add_field("price", DataType.INT64)
            schema.add_field("items", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=items, max_capacity=4)
            for row in rows:
                row["items"] = [{"price": row["id"] * 10}]
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=indexes, consistency_level="Strong")
        self.insert(client, name, rows)

        chain = post_chain().map("total", fn.decay(col("id"), function="exp", origin=1, scale=1))
        response = query_response((client, name), [wire(chain, "total")], output_fields)
        fields = {field.field_name: field for field in response.fields_data}
        assert set(fields) == set(output_fields) | {"total"}
        assert list(fields["id"].scalars.long_data.data) == [1, 2, 3, 4]
        assert list(fields["total"].scalars.float_data.data) == pytest.approx([1, 0.5, 0.25, 0.125])
        assert sorted(response.output_fields) == sorted([*output_fields, "total"])

    def test_sort_only_keeps_vectors_aligned(self, page):
        fields = query(page, [wire(post_chain().sort("price"))], ["id", "price", "vector"])
        assert set(fields) == {"id", "price", "vector"}
        assert list(fields["id"].scalars.long_data.data) == [1, 4, 3, 2]
        assert list(fields["vector"].vectors.float_vector.data) == [1, 0, 4, 0, 3, 0, 2, 0]

    def test_sort_nullable_tie_break_nulls_last(self):
        client = self._client()
        name = cf.gen_unique_str("query_post_sort")
        schema = client.create_schema(auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("price", DataType.FLOAT)
        schema.add_field("discount", DataType.INT64, nullable=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=indexes, consistency_level="Strong")
        # Interleave price groups with mixed, all-null and all-valid discounts.
        discounts = {
            100.0: [None, 2, None, None, 0, 2, 5, 1],
            200.0: [None],
            300.0: [3, 0, 1, 3],
            400.0: [7, None, 2, 2, None],
        }
        rows = []
        for i in range(256):
            for price, values in discounts.items():
                pk = len(rows) + 1
                rows.append({"id": pk, "price": price, "discount": values[i % len(values)], "vector": [float(pk), 0.0]})
        self.insert(client, name, rows)

        # Stable sorting keeps the original ID order for equal discounts, including nulls.
        by_discount = sorted(rows, key=lambda row: (row["discount"] is None, row["discount"]))
        for chain, expected in (
            (post_chain().sort("discount", desc=False), by_discount),
            (
                post_chain().sort("price", desc=False, tie_break_col="discount"),
                sorted(by_discount, key=lambda row: row["price"]),
            ),
            (
                post_chain().sort("price", desc=True, tie_break_col="discount"),
                sorted(by_discount, key=lambda row: row["price"], reverse=True),
            ),
        ):
            fields = query((client, name), [wire(chain)], ["id", "price", "discount"], limit=len(rows))
            assert list(fields["id"].scalars.long_data.data) == [row["id"] for row in expected]
            assert list(fields["price"].scalars.float_data.data) == [row["price"] for row in expected]
            assert list(fields["discount"].valid_data) == [row["discount"] is not None for row in expected]

    @pytest.mark.parametrize("projection,source", [("views", "views"), ("$meta", '$meta["views"]')])
    def test_dynamic_input_and_intermediate_column(self, page, projection, source):
        chain = post_chain().map("total", fn.num_combine(col("price"), col(source)))
        chain.map("rounded", fn.round_decimal(col("total"), decimal=0))
        proto = wire(chain, "rounded")
        hints = proto.ops[0].params["$input_data_types"].array_value.values
        for dtype in (DataType.NONE, DataType.INT64):
            hints.add(int64_value=int(dtype))
        response = query_response(page, [proto], ["id", "price", projection])
        assert sorted(response.output_fields) == sorted(["id", "price", projection, "rounded"])
        fields = {field.field_name: field for field in response.fields_data}
        assert "total" not in fields
        assert list(fields["id"].scalars.long_data.data) == [1, 2, 3, 4]
        assert list(fields["rounded"].scalars.float_data.data) == [100, 30, 50, 120]

    @pytest.mark.parametrize(
        "projection,source",
        [
            (["*"], "discount"),
            (["*", "discount"], "discount"),
            (["id", "price", "$meta"], "discount"),
            (["id", "price", "discount"], "discount"),
            (["*"], '$meta["discount"]'),
        ],
    )
    def test_sparse_dynamic_input_across_pages(self, page, projection, source):
        chain = post_chain().map("total", fn.num_combine(col("price"), col(source)))
        proto = wire(chain, "total")
        hints = proto.ops[0].params["$input_data_types"].array_value.values
        for dtype in (DataType.NONE, DataType.INT64):
            hints.add(int64_value=int(dtype))

        full = query(page, [proto], projection, limit=4)
        assert list(full["id"].scalars.long_data.data) == [1, 2, 3, 4]
        assert list(full["total"].valid_data) == [True, True, False, False]

        first = query(page, [proto], projection, offset=0, limit=2)
        assert list(first["id"].scalars.long_data.data) == [1, 2]
        assert list(first["total"].scalars.float_data.data) == [91.25, 12.25]

        second = query(page, [proto], projection, offset=2, limit=2)
        assert list(second["id"].scalars.long_data.data) == [3, 4]
        assert list(second["total"].valid_data) == [False, False]

    def test_queryscan_output_fields(self, page):
        scan = FunctionChain(FunctionChainStage.QUERY_SCAN, name="scan", output_columns=["matches"])
        scan.grep("label", arguments="-F -e ir", output="matches")
        scan_only = query_response(page, [scan.to_proto()], ["id", "label"])
        assert sorted(scan_only.output_fields) == ["id", "label", "matches"]
        assert sorted(field.field_name for field in scan_only.fields_data) == ["id", "label", "matches"]

    def test_queryscan_then_post_process(self, page):
        scan = FunctionChain(FunctionChainStage.QUERY_SCAN, name="scan", output_columns=["matches"])
        scan.grep("label", arguments="-F -e ir", output="matches")
        post = rounded().sort("rounded", desc=False)
        response = query_response(page, [scan.to_proto(), wire(post, "rounded")], ["id", "label", "price"])
        assert sorted(response.output_fields) == ["id", "label", "matches", "price", "rounded"]
        fields = {field.field_name: field for field in response.fields_data}
        assert list(fields["id"].scalars.long_data.data) == [3, 1]
        assert list(fields["rounded"].scalars.float_data.data) == [20, 90]
        details = [json.loads(raw) for raw in fields["matches"].scalars.json_data.data]
        assert [[match["text"] for match in row["items"]] for row in details] == [["third"], ["first"]]

    @pytest.mark.parametrize(
        "expr",
        [
            pytest.param("id > 0", id="grep-hits"),
            pytest.param("id == 2", id="no-grep-hits"),
            pytest.param("id < 0", id="empty-filter-result"),
        ],
    )
    def test_duplicate_output_columns_across_stages(self, page, expr):
        scan = FunctionChain(FunctionChainStage.QUERY_SCAN, name="scan", output_columns=["matches"])
        scan.grep("label", arguments="-F -e ir", output="matches")
        post = wire(rounded(output="matches"), "matches")

        with pytest.raises(MilvusException) as exc:
            query(page, [scan.to_proto(), post], ["id", "label", "price"], expr=expr)
        assert exc.value.code == 1100
        assert 'duplicate output column "matches"' in exc.value.message

    def test_decay(self, page):
        chain = post_chain().map("weight", fn.decay(col("id"), function="exp", origin=1, scale=1))
        fields = query(page, [wire(chain, "weight")], ["id"])
        assert list(fields["weight"].scalars.float_data.data) == pytest.approx([1, 0.5, 0.25, 0.125])

    def test_xgboost(self, page, minio_host, minio_bucket, tmp_path):
        import numpy as np
        import xgboost as xgb

        name = cf.gen_unique_str("post_model")
        features = np.array([[1, 90.25], [2, 10.25], [3, 20.25], [4, 80.25]], dtype=np.float32)
        matrix = xgb.DMatrix(features, label=[4, 1, 2, 3])
        model = xgb.train({"objective": "reg:squarederror", "nthread": 1, "max_depth": 2}, matrix, 8)
        path = tmp_path / "model.ubj"
        model.save_model(path)
        with file_resource(page[0], minio_host, minio_bucket, name, ".ubj", path.read_bytes()):
            predict = fn.xgboost(col("id"), col("price"), model_resource=name)
            chain = wire(post_chain().map("prediction", predict), "prediction")
            fields = query_synced_resource(page, name, chain, ["id", "price"])
            assert list(fields["id"].scalars.long_data.data) == [1, 2, 3, 4]
            assert list(fields["prediction"].scalars.float_data.data) == pytest.approx(model.predict(matrix))
            wrong = fn.xgboost(col("price"), model_resource=name)
            with pytest.raises(MilvusException, match="expected 2 feature columns, got 1") as exc:
                query(page, [wire(post_chain().map("prediction", wrong), "prediction")], ["price"])
            assert exc.value.code == 1100

    def test_pyudf(self, page, minio_host, minio_bucket):
        name = cf.gen_unique_str("post_udf").lower()
        module = """class UDF:
    def transform_query(self, params, columns):
        column = columns[0]
        return [column.slice(1) if params.get("short") else column]

def create_udf(context):
    assert context.stage == "post_process"
    return UDF()
"""
        with file_resource(page[0], minio_host, minio_bucket, name, ".whl", build_wheel(name, module)):

            def chain(short):
                expr = FunctionChainExpr(
                    "py_udf", args=(col("price"),), params={"resource_name": name, "udf_params": {"short": short}}
                )
                return wire(post_chain().map("copy", expr), "copy")

            fields = query_synced_resource(page, name, chain(False), ["id", "price"])
            assert list(fields["copy"].scalars.float_data.data) == [90.25, 10.25, 20.25, 80.25]
            with pytest.raises(MilvusException, match="3 rows, expected 4") as exc:
                query(page, [chain(True)], ["price"])
            assert exc.value.code == 2400

    @pytest.fixture
    def scoring_resources(self, page, minio_host, minio_bucket):
        import numpy as np
        import xgboost as xgb

        udf = cf.gen_unique_str("weighted_price").lower()
        module = """import pyarrow.compute as pc

class WeightedPrice:
    def transform_query(self, params, columns):
        weighted = pc.multiply(columns[0], columns[1])
        return [weighted.slice(1) if params.get("short") else weighted]

def create_udf(context):
    return WeightedPrice()
"""
        model_name = cf.gen_unique_str("price_model")
        # Train on two independent features so swapping or misaligning them changes predictions.
        training = np.array([[value, pk] for value in (0, 5, 10, 25, 100) for pk in range(1, 5)], dtype=np.float32)
        matrix = xgb.DMatrix(training, label=training[:, 0] + 3 * training[:, 1])
        model = xgb.train({"objective": "reg:squarederror", "max_depth": 3, "nthread": 1}, matrix, 12)
        with file_resource(page[0], minio_host, minio_bucket, udf, ".whl", build_wheel(udf, module)):
            with file_resource(
                page[0], minio_host, minio_bucket, model_name, ".ubj", bytes(model.save_raw(raw_format="ubj"))
            ):
                yield udf, model_name, model

    @staticmethod
    def scoring_chain(udf, model, *, short=False, omit_feature=False):
        chain = post_chain().map("weight", fn.decay(col("id"), function="exp", origin=1, scale=1))
        # Reorder before invoking either resource so downstream values must follow the selected rows.
        chain.sort("price", desc=True)
        chain.map(
            "weighted",
            FunctionChainExpr(
                "py_udf",
                args=(col("price"), col("weight")),
                params={"resource_name": udf, "udf_params": {"short": short}},
            ),
        )
        features = [col("weighted")] if omit_feature else [col("weighted"), col("id")]
        chain.map("prediction", fn.xgboost(*features, model_resource=model))
        chain.map("total", fn.num_combine(col("prediction"), col("weighted")))
        return chain.map("score", fn.round_decimal(col("total"), decimal=2)).sort("score", desc=True)

    @pytest.mark.parametrize("offset,limit", [(0, 4), (1, 2)], ids=["full-page", "middle-page"])
    def test_resource_scoring_pipeline(self, page, scoring_resources, offset, limit):
        import numpy as np
        import xgboost as xgb

        udf, model_name, model = scoring_resources
        proto = wire(self.scoring_chain(udf, model_name), "prediction", "score")
        fields = query_synced_resource(
            page, (udf, model_name), proto, ["id", "price", "vector"], offset=offset, limit=limit
        )
        prices = [90.25, 10.25, 20.25, 80.25]
        ids = list(range(1, 5))[offset : offset + limit]
        weighted = [prices[pk - 1] * 0.5 ** (pk - 1) for pk in ids]
        features = np.array(list(zip(weighted, ids)), dtype=np.float32)
        predictions = model.predict(xgb.DMatrix(features))
        scores = [round(float(pred) + value, 2) for pred, value in zip(predictions, weighted)]
        order = sorted(range(len(ids)), key=scores.__getitem__, reverse=True)
        expected_ids = [ids[i] for i in order]
        assert set(fields) == {"id", "price", "vector", "prediction", "score"}
        assert list(fields["id"].scalars.long_data.data) == expected_ids
        assert list(fields["price"].scalars.float_data.data) == [prices[pk - 1] for pk in expected_ids]
        assert list(fields["vector"].vectors.float_vector.data) == [v for pk in expected_ids for v in (pk, 0)]
        assert list(fields["prediction"].scalars.float_data.data) == pytest.approx(predictions[order])
        assert list(fields["score"].scalars.float_data.data) == pytest.approx([scores[i] for i in order])

    def test_udf_calibrates_model_prediction(self, page, scoring_resources):
        import numpy as np
        import xgboost as xgb

        udf, model_name, model = scoring_resources
        chain = post_chain().map("prediction", fn.xgboost(col("price"), col("id"), model_resource=model_name))
        chain.map("weight", fn.decay(col("id"), function="exp", origin=4, scale=1))
        chain.map(
            "adjusted",
            FunctionChainExpr("py_udf", args=(col("prediction"), col("weight")), params={"resource_name": udf}),
        )
        chain.sort("adjusted", desc=False)
        fields = query_synced_resource(page, (udf, model_name), wire(chain, "adjusted"), ["id", "price"])
        features = np.array([[90.25, 1], [10.25, 2], [20.25, 3], [80.25, 4]], dtype=np.float32)
        adjusted = model.predict(xgb.DMatrix(features)) * np.array([0.125, 0.25, 0.5, 1])
        order = np.argsort(adjusted)
        assert set(fields) == {"id", "price", "adjusted"}
        assert list(fields["id"].scalars.long_data.data) == (order + 1).tolist()
        assert list(fields["adjusted"].scalars.float_data.data) == pytest.approx(adjusted[order])

    @pytest.mark.parametrize(
        "options,code,reason",
        [
            ({"short": True}, 2400, "3 rows, expected 4"),
            ({"omit_feature": True}, 1100, "expected 2 feature columns, got 1"),
        ],
        ids=["udf-drops-row", "model-missing-feature"],
    )
    def test_resource_scoring_failure_and_recovery(self, page, scoring_resources, options, code, reason):
        udf, model_name, _ = scoring_resources
        bad = wire(self.scoring_chain(udf, model_name, **options), "score")
        with pytest.raises(MilvusException, match=reason) as exc:
            query_synced_resource(page, (udf, model_name), bad, ["id", "price"])
        assert exc.value.code == code
        good = wire(self.scoring_chain(udf, model_name), "score")
        recovered = query_synced_resource(page, (udf, model_name), good, ["id", "price"])
        assert sorted(recovered["id"].scalars.long_data.data) == [1, 2, 3, 4]
        scores = list(recovered["score"].scalars.float_data.data)
        assert len(scores) == 4 and scores == sorted(scores, reverse=True)

    def test_empty_page(self, page):
        response = query_response(page, [wire(rounded(), "rounded")], ["id", "price"], expr="id < 0")
        assert sorted(response.output_fields) == ["id", "price"]
        fields = {field.field_name: field for field in response.fields_data}
        assert list(fields["id"].scalars.long_data.data) == []
        assert "rounded" not in fields

    @pytest.mark.parametrize(
        "chains,projection,reason",
        [
            pytest.param([wire(rounded(), "rounded")], ["id"], "absent from query results", id="missing-input"),
            pytest.param(
                [wire(rounded("typo"), "rounded")],
                ["id", "$meta"],
                "requires an explicit data_type",
                id="missing-dynamic-key-without-hint",
            ),
            pytest.param(
                [wire(rounded(output="views"), "views")], ["price", "$meta"], "conflicts", id="dynamic-output-collision"
            ),
            pytest.param(
                [wire(rounded(output="label"), "label")], ["price"], "conflicts", id="schema-output-collision"
            ),
            pytest.param([wire(rounded(), "undefined")], ["price"], "is not produced", id="undefined-export"),
            pytest.param([wire(rounded(), "rounded", "rounded")], ["price"], "duplicate", id="duplicate-export"),
            pytest.param(
                [wire(post_chain().limit(1))], ["id"], "supports only map and sort", id="unsupported-operator"
            ),
            pytest.param([wire(rounded()), wire(rounded())], ["price"], "appears more than once", id="duplicate-stage"),
            pytest.param([wire(rounded())], ["count(*)"], "do not support count", id="count-with-chain"),
        ],
    )
    def test_rejected_request(self, page, chains, projection, reason):
        with pytest.raises(MilvusException) as exc:
            query(page, chains, projection)
        assert exc.value.code == 1100
        assert reason in exc.value.message
