# ruff: noqa: E712,E731,F401,F403,F405,F541,F841,I001,UP031,UP032,W291,W292,W293
# fmt: off
import json
import random
import time

import numpy as np
import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from common.common_type import CaseLabel, CheckTasks
from pymilvus import AnnSearchRequest, CollectionSchema, DataType, FieldSchema, RRFRanker, WeightedRanker
from pymilvus.grpc_gen.common_pb2 import SegmentState
from utils.util_log import test_log as log
from utils.util_pymilvus import *  # noqa: F403

epsilon = 0.001


@pytest.mark.xdist_group("TestGroupSearch")
@pytest.mark.tags(CaseLabel.GPU)
class TestGroupSearch(TestMilvusClientV2Base):
    """Shared collection for group-by search tests.
    Schema: int64_pk(PK, auto_id), float_vector(36), bfloat16_vector(35), sparse_vector,
            binary_vector(32), all scalar types (nullable), varchar_inverted (INVERTED index),
            indexed_json (INVERTED index), dynamic fields enabled
    Data: 10000 rows (100 batches × 100 rows), 20% null ratio on scalar fields,
          scalar values constant within each batch for group-by testing
    Index: IVF_FLAT/COSINE, DISKANN/L2, SPARSE_INVERTED_INDEX/IP, BIN_IVF_FLAT/JACCARD
    """

    def setup_class(self):
        super().setup_class(self)
        self.collection_name = "TestGroupSearch" + cf.gen_unique_str("group_by")
        self.partition_names = ["partition_1", "partition_2"]
        self.primary_field = "int64_pk"
        self.float_vector_field_name = ct.default_float_vec_field_name
        self.bfloat16_vector_field_name = "bfloat16_vector"
        self.sparse_vector_field_name = "sparse_vector"
        self.binary_vector_field_name = "binary_vector"
        self.vector_fields = [
            self.float_vector_field_name,
            self.bfloat16_vector_field_name,
            self.sparse_vector_field_name,
            self.binary_vector_field_name,
        ]
        self.float_vector_dim = 36
        self.bf16_vector_dim = 35
        self.binary_vector_dim = 32
        self.dims = [self.float_vector_dim, self.bf16_vector_dim, 128, self.binary_vector_dim]
        self.float_vector_metric = "COSINE"
        self.bf16_vector_metric = "L2"
        self.sparse_vector_metric = "IP"
        self.binary_vector_metric = "JACCARD"
        self.float_vector_index = "IVF_FLAT"
        self.bf16_vector_index = "DISKANN"
        self.sparse_vector_index = "SPARSE_INVERTED_INDEX"
        self.binary_vector_index = "BIN_IVF_FLAT"
        self.index_types = [
            self.float_vector_index,
            self.bf16_vector_index,
            self.sparse_vector_index,
            self.binary_vector_index,
        ]
        self.metric_types = [
            self.float_vector_metric,
            self.bf16_vector_metric,
            self.sparse_vector_metric,
            self.binary_vector_metric,
        ]
        self.inverted_string_field = "varchar_inverted"
        self.indexed_json_field = "indexed_json"
        self.enable_dynamic_field = True
        self.dyna_field_name1 = "dyna_field_name1"
        self.dyna_field_name2 = "dyna_field_name2"

    @pytest.fixture(scope="class", autouse=True)
    def prepare_collection(self, request):
        """
        Initialize collection before test class runs
        """
        # Get client connection
        client = self._client()

        # Create collection
        fields = []
        fields.append(FieldSchema(name=self.primary_field, dtype=DataType.INT64, is_primary=True, auto_id=True))
        fields.append(
            FieldSchema(
                name=self.float_vector_field_name,
                dtype=DataType.FLOAT_VECTOR,
                dim=self.float_vector_dim,
                nullable=True,
            )
        )

        for data_type in ct.all_scalar_data_types:
            fields.append(cf.gen_scalar_field(data_type, name=data_type.name, nullable=True))

        collection_schema = CollectionSchema(fields, enable_dynamic_field=self.enable_dynamic_field)
        collection_schema.add_field(self.bfloat16_vector_field_name, DataType.BFLOAT16_VECTOR, dim=self.bf16_vector_dim)
        collection_schema.add_field(self.sparse_vector_field_name, DataType.SPARSE_FLOAT_VECTOR, nullable=True)
        collection_schema.add_field(self.binary_vector_field_name, DataType.BINARY_VECTOR, dim=self.binary_vector_dim)

        collection_schema.add_field(self.inverted_string_field, DataType.VARCHAR, max_length=256, nullable=True)
        collection_schema.add_field(self.indexed_json_field, DataType.JSON, nullable=True)
        self.create_collection(client, self.collection_name, schema=collection_schema, force_teardown=False)
        for partition_name in self.partition_names:
            self.create_partition(client, self.collection_name, partition_name=partition_name)

        # Define number of insert iterations
        insert_times = 100
        nb = 100
        # Insert data multiple times with non-duplicated primary keys
        for _ in range(insert_times):
            # Group rows by partition based on primary key mod 3
            default_rows = []
            partition1_rows = []
            partition2_rows = []

            geo_value = f"POINT({random.uniform(-180, 180)} {random.uniform(-90, 90)})"
            timestamptz_value = cf.gen_timestamptz_str()
            int8_value = random.randint(-128, 127)
            int16_value = random.randint(-32768, 32767)
            int32_value = random.randint(-2147483648, 2147483647)
            # Batch generate vectors for this iteration (avoid per-row gen_vectors calls)
            float_vectors = cf.gen_vectors(nb, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
            bf16_vectors = cf.gen_vectors(nb, dim=self.bf16_vector_dim, vector_data_type=DataType.BFLOAT16_VECTOR)
            sparse_vectors = cf.gen_sparse_vectors(nb, empty_percentage=2)
            binary_vectors = cf.gen_vectors(nb, dim=self.binary_vector_dim, vector_data_type=DataType.BINARY_VECTOR)
            for i in range(nb):
                row = {
                    self.float_vector_field_name: None if i % 10 == 9 else float_vectors[i],
                    self.bfloat16_vector_field_name: bf16_vectors[i],
                    self.sparse_vector_field_name: None if i % 10 == 9 else sparse_vectors[i],
                    self.binary_vector_field_name: binary_vectors[i],
                    DataType.BOOL.name: bool(i % 2) if random.random() < 0.8 else None,
                    DataType.INT8.name: int8_value if random.random() < 0.8 else None,
                    DataType.INT16.name: int16_value if random.random() < 0.8 else None,
                    DataType.INT32.name: int32_value if random.random() < 0.8 else None,
                    DataType.INT64.name: i if random.random() < 0.8 else None,
                    DataType.FLOAT.name: i * 1.0 if random.random() < 0.8 else None,
                    DataType.DOUBLE.name: i * 1.0 if random.random() < 0.8 else None,
                    DataType.TIMESTAMPTZ.name: timestamptz_value if random.random() < 0.8 else None,
                    DataType.VARCHAR.name: f"varchar_{i}" if random.random() < 0.8 else None,
                    DataType.ARRAY.name: [i, i + 1] if random.random() < 0.8 else None,
                    DataType.JSON.name: {"number": i, "string": f"string_{i}"} if random.random() < 0.8 else None,
                    DataType.GEOMETRY.name: geo_value if random.random() < 0.8 else None,
                    self.inverted_string_field: f"inverted_string_{i}" if random.random() < 0.8 else None,
                    self.indexed_json_field: {"number": i, "string": f"string_{i}"} if random.random() < 0.8 else None,
                    self.dyna_field_name1: f"dyna_value_{i}" if random.random() < 0.8 else None,
                    self.dyna_field_name2: {"number": i, "string": f"string_{i}"} if random.random() < 0.8 else None,
                }

                # Distribute to partitions based on pk mod 3
                if i % 3 == 0:
                    default_rows.append(row)
                elif i % 3 == 1:
                    partition1_rows.append(row)
                else:
                    partition2_rows.append(row)

            # Insert into respective partitions
            if default_rows:
                self.insert(client, self.collection_name, data=default_rows)
            if partition1_rows:
                self.insert(client, self.collection_name, data=partition1_rows, partition_name=self.partition_names[0])
            if partition2_rows:
                self.insert(client, self.collection_name, data=partition2_rows, partition_name=self.partition_names[1])

        self.flush(client, self.collection_name)

        # Create index
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name=self.float_vector_field_name,
            metric_type=self.float_vector_metric,
            index_type=self.float_vector_index,
            params={"nlist": 128},
        )
        index_params.add_index(
            field_name=self.bfloat16_vector_field_name,
            metric_type=self.bf16_vector_metric,
            index_type=self.bf16_vector_index,
            params={},
        )
        index_params.add_index(
            field_name=self.sparse_vector_field_name,
            metric_type=self.sparse_vector_metric,
            index_type=self.sparse_vector_index,
            params={},
        )
        index_params.add_index(
            field_name=self.binary_vector_field_name,
            metric_type=self.binary_vector_metric,
            index_type=self.binary_vector_index,
            params={"nlist": 128},
        )
        index_params.add_index(field_name=self.inverted_string_field, index_type="INVERTED")
        for key, cast in [("number", "DOUBLE"), ("string", "VARCHAR")]:
            index_params.add_index(field_name=self.indexed_json_field, index_type="INVERTED",
                                   params={"json_path": f'{self.indexed_json_field}["{key}"]',
                                           "json_cast_type": cast})
        self.create_index(client, self.collection_name, index_params=index_params)
        self.wait_for_index_ready(client, self.collection_name, index_name=self.float_vector_field_name)
        self.wait_for_index_ready(client, self.collection_name, index_name=self.bfloat16_vector_field_name)

        # Load collection
        self.load_collection(client, self.collection_name)

        def teardown():
            self.drop_collection(self._client(), self.collection_name)

        request.addfinalizer(teardown)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        "group_by_field, output_field",
        [
            (DataType.VARCHAR.name, DataType.VARCHAR.name),
            ("varchar_inverted", "varchar_inverted"),
            (DataType.JSON.name, DataType.JSON.name),
            ("indexed_json", "indexed_json"),
            (f"{DataType.JSON.name}['number']", DataType.JSON.name),
            ("dyna_field_name1", "dyna_field_name1"),
            ("dyna_field_name2['string']", "dyna_field_name2"),
        ],
    )
    def test_search_group_size(self, group_by_field, output_field):
        """
        target:
            1. search on 4 different float vector fields with group by varchar field with group size
        verify results entity = limit * group_size  and group size is full if strict_group_size is True
        verify results group counts = limit if strict_group_size is False
        """
        nq = 2
        limit = 50
        group_size = 5
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        for field, dim, idx_type, metric in zip(self.vector_fields, self.dims, self.index_types, self.metric_types):
            if field == self.binary_vector_field_name:
                continue
            search_vectors = cf.gen_vectors(
                nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
            )
            search_params = {"params": cf.get_search_params_params(idx_type), "metric_type": metric}
            # when strict_group_size=true, it shall return results with entities = limit * group_size
            res1 = self.search(
                client,
                self.collection_name,
                data=search_vectors,
                anns_field=field,
                search_params=search_params,
                limit=limit,
                group_by_field=group_by_field,
                filter=f"{output_field} is not null",
                group_size=group_size,
                strict_group_size=True,
                output_fields=[output_field],
            )[0]
            for i in range(nq):
                assert len(res1[i]) == limit * group_size
                for idx in range(limit):
                    group_values = []
                    for k in range(group_size):
                        group_values.append(res1[i][idx * group_size + k].fields.get(output_field))
                    if isinstance(group_values[0], dict):
                        group_values = [json.dumps(value) for value in group_values]
                    assert len(set(group_values)) == 1

            # when strict_group_size=false, it shall return results with group counts = limit
            res1 = self.search(
                client,
                self.collection_name,
                data=search_vectors,
                anns_field=field,
                search_params=search_params,
                limit=limit,
                group_by_field=group_by_field,
                filter=f"{output_field} is not null",
                group_size=group_size,
                strict_group_size=False,
                output_fields=[output_field],
            )[0]
            for i in range(nq):
                group_values = []
                for idx in range(len(res1[i])):
                    group_values.append(res1[i][idx].fields.get(output_field))
                if group_values and isinstance(group_values[0], dict):
                    group_values = [json.dumps(value) for value in group_values]
                assert len(set(group_values)) == limit

    @pytest.mark.tags(CaseLabel.L0)
    def test_hybrid_search_group_size(self):
        """
        hybrid search group by on 4 different float vector fields with group by varchar field with group size
        verify results returns with de-dup group values and group distances are in order as rank_group_scorer
        """
        nq = 2
        limit = 50
        group_size = 5
        req_list = []
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        for field, dim, idx_type, metric in zip(self.vector_fields, self.dims, self.index_types, self.metric_types):
            if field == self.binary_vector_field_name:
                continue  # not support group by search on binary vector
            search_params = {
                "data": cf.gen_vectors(
                    nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
                ),
                "anns_field": field,
                "param": {"params": cf.get_search_params_params(idx_type), "metric_type": metric},
                "limit": limit,
                "expr": f"{self.primary_field} > 0",
            }
            req = AnnSearchRequest(**search_params)
            req_list.append(req)
        # 4. hybrid search group by
        # rank_scorers = ["max", "avg", "sum"]
        rank_scorers = ["max"]
        for scorer in rank_scorers:
            res = self.hybrid_search(
                client,
                self.collection_name,
                reqs=req_list,
                ranker=WeightedRanker(0.1, 0.3, 0.6),
                limit=limit,
                group_by_field=DataType.VARCHAR.name,
                group_size=group_size,
                rank_group_scorer=scorer,
                output_fields=[DataType.VARCHAR.name],
                pipeline_trace=True,
            )[0]
            for i in range(nq):
                group_values = []
                for idx in range(len(res[i])):
                    group_values.append(res[i][idx].get(DataType.VARCHAR.name))
                assert len(set(group_values)) == limit

                # group_distances = []
                tmp_distances = [100 for _ in range(group_size)]  # init with a large value
                group_distances = [res[i][0].distance]  # init with the first value
                for idx in range(len(res[i]) - 1):
                    curr_group_value = res[i][idx].get(DataType.VARCHAR.name)
                    next_group_value = res[i][idx + 1].get(DataType.VARCHAR.name)
                    if curr_group_value == next_group_value:
                        group_distances.append(res[i][idx + 1].distance)
                    else:
                        if scorer == "sum":
                            assert np.sum(group_distances) <= np.sum(tmp_distances)
                        elif scorer == "avg":
                            assert np.mean(group_distances) <= np.mean(tmp_distances)
                        else:  # default max
                            assert np.max(group_distances) <= np.max(tmp_distances)

                        tmp_distances = group_distances
                        group_distances = [res[i][idx + 1].distance]

    @pytest.mark.tags(CaseLabel.L2)
    def test_hybrid_search_group_by(self):
        """
        verify hybrid search group by works with different Rankers
        """
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        # 3. prepare search params
        req_list = []
        for field, dim, idx_type, metric in zip(self.vector_fields, self.dims, self.index_types, self.metric_types):
            if field == self.binary_vector_field_name:
                continue  # not support group by search on binary vector
            search_param = {
                "data": cf.gen_vectors(
                    ct.default_nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
                ),
                "anns_field": field,
                "param": {"metric_type": metric},
                "limit": ct.default_limit,
                "expr": f"{self.primary_field} > 0",
            }
            req = AnnSearchRequest(**search_param)
            req_list.append(req)
        # 4. hybrid search group by
        res = self.hybrid_search(
            client,
            self.collection_name,
            reqs=req_list,
            ranker=WeightedRanker(0.1, 0.9, 0.3),
            limit=ct.default_limit,
            group_by_field=DataType.VARCHAR.name,
            output_fields=[DataType.VARCHAR.name],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": ct.default_nq, "limit": ct.default_limit},
        )[0]
        for i in range(ct.default_nq):
            group_values = []
            for idx in range(ct.default_limit):
                group_values.append(res[i][idx].get(DataType.VARCHAR.name))
            assert len(group_values) == len(set(group_values))

        # 5. hybrid search with RRFRanker on one vector field with group by
        req_list = []
        for field, dim, idx_type, metric in zip(
            self.vector_fields[1:], self.dims[1:], self.index_types[1:], self.metric_types[1:]
        ):
            if field == self.binary_vector_field_name:
                continue  # not support group by search on binary vector
            search_param = {
                "data": cf.gen_vectors(
                    ct.default_nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
                ),
                "anns_field": field,
                "param": {"metric_type": metric},
                "limit": ct.default_limit,
                "expr": f"{self.primary_field} > 0",
            }
            req = AnnSearchRequest(**search_param)
            req_list.append(req)
            self.hybrid_search(
                client,
                self.collection_name,
                reqs=req_list,
                ranker=RRFRanker(),
                limit=ct.default_limit,
                group_by_field=self.inverted_string_field,
                output_fields=[self.inverted_string_field],
                check_task=CheckTasks.check_search_results,
                check_items={"nq": ct.default_nq, "limit": ct.default_limit},
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_hybrid_search_group_by_same_group_across_sub_requests(self):
        """
        target: reproduce hybrid search group-by with the same group value returned by different sub requests
        method: create two vector fields; make each sub request prefer a different row with the same problem_id
        expected: group_size=1 returns at most one hit per problem_id after weighted rerank
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        dim = 4
        group_by_field = "problem_id"
        vector_field_1 = "arcs_vector"
        vector_field_2 = "description_vector"

        schema = self.create_schema(client, enable_dynamic_field=False)[0]
        schema.add_field(self.primary_field, DataType.INT64, is_primary=True, auto_id=False)
        schema.add_field(group_by_field, DataType.VARCHAR, max_length=64)
        schema.add_field(vector_field_1, DataType.FLOAT_VECTOR, dim=dim)
        schema.add_field(vector_field_2, DataType.FLOAT_VECTOR, dim=dim)

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name=vector_field_1, index_type="FLAT", metric_type="COSINE", params={})
        index_params.add_index(field_name=vector_field_2, index_type="FLAT", metric_type="COSINE", params={})
        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rows = [
            {
                self.primary_field: 1,
                group_by_field: "p1",
                vector_field_1: [1.0, 0.0, 0.0, 0.0],
                vector_field_2: [0.0, 1.0, 0.0, 0.0],
            },
            {
                self.primary_field: 2,
                group_by_field: "p1",
                vector_field_1: [0.0, 1.0, 0.0, 0.0],
                vector_field_2: [1.0, 0.0, 0.0, 0.0],
            },
            {
                self.primary_field: 3,
                group_by_field: "p2",
                vector_field_1: [0.0, 0.0, 1.0, 0.0],
                vector_field_2: [0.0, 0.0, 1.0, 0.0],
            },
            {
                self.primary_field: 4,
                group_by_field: "p3",
                vector_field_1: [0.0, 0.0, 0.0, 1.0],
                vector_field_2: [0.0, 0.0, 0.0, 1.0],
            },
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.load_collection(client, collection_name)

        query_vector = [[1.0, 0.0, 0.0, 0.0]]
        req_1 = AnnSearchRequest(
            data=query_vector,
            anns_field=vector_field_1,
            param={"metric_type": "COSINE"},
            limit=4,
        )
        req_2 = AnnSearchRequest(
            data=query_vector,
            anns_field=vector_field_2,
            param={"metric_type": "COSINE"},
            limit=4,
        )
        res = self.hybrid_search(
            client,
            collection_name,
            reqs=[req_1, req_2],
            ranker=WeightedRanker(0.5, 0.5),
            limit=4,
            group_by_field=group_by_field,
            group_size=1,
            strict_group_size=True,
            output_fields=[group_by_field],
            consistency_level="Strong",
        )[0]

        group_values = [hit.get(group_by_field) for hit in res[0]]
        log.info(f"hybrid group-by results: ids={[hit.get(self.primary_field) for hit in res[0]]}, groups={group_values}")
        assert len(group_values) == len(set(group_values)), f"duplicated group values in hybrid search: {group_values}"

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("ranker_name", ["weighted", "rrf"])
    @pytest.mark.parametrize("strict_group_size", [False, True])
    def test_hybrid_search_group_by_keeps_route_scores(self, ranker_name, strict_group_size):
        """
        target: issue #52531, each sub-search of a grouped hybrid search kept only
                group_size entities per group, so routes that kept different entities
                of one group lost each other's scores
        method: IP + FLAT with vectors (s, 0) and query (1, 0), so each route scores a
                row exactly s; A1 and A2 share group A and beat B1 on both routes,
                but the dense route prefers A1 and the sparse route prefers A2
        expected: with group_size=1 and limit=1 the result is group A, and every hit
                  has the same score as in the same search without group_by, with
                  and without strict_group_size
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        group_by_field = "group_key"
        dense_field = "dense_vector"
        sparse_field = "sparse_vector"

        schema = self.create_schema(client, enable_dynamic_field=False)[0]
        schema.add_field(self.primary_field, DataType.INT64, is_primary=True, auto_id=False)
        schema.add_field(group_by_field, DataType.VARCHAR, max_length=16)
        schema.add_field(dense_field, DataType.FLOAT_VECTOR, dim=2)
        schema.add_field(sparse_field, DataType.FLOAT_VECTOR, dim=2)
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name=dense_field, index_type="FLAT", metric_type="IP", params={})
        index_params.add_index(field_name=sparse_field, index_type="FLAT", metric_type="IP", params={})
        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # pk, group, dense score, sparse score
        table = [(1, "A", 0.95, 0.90), (2, "A", 0.90, 0.95), (3, "B", 0.80, 0.80)]
        rows = [
            {
                self.primary_field: pk,
                group_by_field: group,
                dense_field: [dense, 0.0],
                sparse_field: [sparse, 0.0],
            }
            for pk, group, dense, sparse in table
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.load_collection(client, collection_name)

        def search(limit, **group_by):
            # Every route asks for all three rows / both groups, so only the
            # per-group cap of the sub-search differs from the ungrouped search.
            reqs = [
                AnnSearchRequest(data=[[1.0, 0.0]], anns_field=field, param={"metric_type": "IP"}, limit=3)
                for field in (dense_field, sparse_field)
            ]
            ranker = WeightedRanker(0.5, 0.5, norm_score=False) if ranker_name == "weighted" else RRFRanker(60)
            res = self.hybrid_search(
                client,
                collection_name,
                reqs=reqs,
                ranker=ranker,
                limit=limit,
                output_fields=[group_by_field],
                consistency_level="Strong",
                **group_by,
            )[0]
            return [(hit.id, hit.get(group_by_field), hit.distance) for hit in res[0]]

        ungrouped = search(3)
        expected_scores = {pk: score for pk, _, score in ungrouped}
        log.info(f"hybrid search without group_by: {ungrouped}")

        for group_size in (1, 2):
            hits = search(
                1, group_by_field=group_by_field, group_size=group_size, strict_group_size=strict_group_size
            )
            log.info(f"hybrid search group_size={group_size}, limit=1: {hits}")
            assert hits, f"empty result for group_size={group_size}"
            assert {group for _, group, _ in hits} == {"A"}, f"group_size={group_size} returned {hits}"
            for pk, _, score in hits:
                assert score == pytest.approx(expected_scores[pk], rel=1e-5), (
                    f"pk {pk} scored {score} with group_by, {expected_scores[pk]} without"
                )

    @pytest.mark.tags(CaseLabel.L2)
    def test_hybrid_search_group_by_empty_results(self):
        """
        verify hybrid search group by works if group by empty results
        """
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        # 3. prepare search params
        req_list = []
        for field, dim, idx_type, metric in zip(self.vector_fields, self.dims, self.index_types, self.metric_types):
            if field == self.binary_vector_field_name:
                continue  # not support group by search on binary vector
            search_param = {
                "data": cf.gen_vectors(
                    ct.default_nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
                ),
                "anns_field": field,
                "param": {"metric_type": metric},
                "limit": ct.default_limit,
                "expr": f"{self.primary_field} < 0",
            }  # make sure return empty results
            req = AnnSearchRequest(**search_param)
            req_list.append(req)
        # 4. hybrid search group by empty results
        self.hybrid_search(
            client,
            self.collection_name,
            reqs=req_list,
            ranker=WeightedRanker(0.1, 0.9, 0.3),
            limit=ct.default_limit,
            group_by_field=DataType.VARCHAR.name,
            output_fields=[DataType.VARCHAR.name],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": ct.default_nq, "limit": 0},
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_group_by_supported_binary_vector(self):
        """
        verify search group by works with supported binary vector
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.binary_vector_dim, vector_data_type=DataType.BINARY_VECTOR)
        search_params = {"metric_type": self.binary_vector_metric}
        limit = 1
        error = {ct.err_code: 999, ct.err_msg: "not support search_group_by operation based on binary vector"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.binary_vector_field_name,
            search_params=search_params,
            limit=limit,
            group_by_field=DataType.VARCHAR.name,
            output_fields=[DataType.VARCHAR.name],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        "support_field",
        [DataType.INT8.name, DataType.INT64.name, DataType.BOOL.name, DataType.VARCHAR.name, DataType.TIMESTAMPTZ.name],
    )
    def test_search_group_by_supported_scalars(self, support_field):
        """
        verify search group by works with supported scalar fields
        """
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        nq = 2
        limit = 15
        for field, dim, idx_type, metric in zip(self.vector_fields, self.dims, self.index_types, self.metric_types):
            if field == self.binary_vector_field_name:
                continue  # not support group by search on binary vector
            search_vectors = cf.gen_vectors(
                nq, dim=dim, vector_data_type=cf.get_field_dtype_by_field_name(collection_info, field)
            )
            search_params = {"params": cf.get_search_params_params(idx_type), "metric_type": metric}
            res1 = self.search(
                client,
                self.collection_name,
                data=search_vectors,
                anns_field=field,
                search_params=search_params,
                limit=limit,
                filter=f"{support_field} is not null",
                group_by_field=support_field,
                output_fields=[support_field],
            )[0]
            for i in range(nq):
                grpby_values = []
                mismatch = 0
                results_num = 2 if support_field == DataType.BOOL.name else limit
                for idx in range(results_num):
                    top1 = res1[i][idx]
                    top1_grpby_pk = top1.id
                    top1_grpby_value = top1.get(support_field)
                    if isinstance(top1_grpby_value, bool):
                        filter_expr = f"{support_field}=={str(top1_grpby_value).lower()}"
                    else:
                        filter_expr = f"{support_field}=={top1_grpby_value}"
                    if support_field == DataType.VARCHAR.name:
                        filter_expr = f"{support_field}=='{top1_grpby_value}'"
                    if support_field == DataType.TIMESTAMPTZ.name:
                        filter_expr = f"{support_field}== ISO '{top1_grpby_value}'"
                    grpby_values.append(top1_grpby_value)
                    res_tmp = self.search(
                        client,
                        self.collection_name,
                        data=[search_vectors[i]],
                        anns_field=field,
                        search_params=search_params,
                        limit=1,
                        filter=filter_expr,
                        output_fields=[support_field],
                    )[0]
                    top1_expr_pk = res_tmp[0][0].id
                    if top1_grpby_pk != top1_expr_pk:
                        mismatch += 1
                        log.info(
                            f"{support_field} on {field} mismatch_item, top1_grpby_dis: {top1.distance}, top1_expr_dis: {res_tmp[0][0].distance}"
                        )
                log.info(
                    f"{support_field} on {field}  top1_mismatch_num: {mismatch}, results_num: {results_num}, mismatch_rate: {mismatch / results_num}"
                )
                baseline = 1 if support_field == DataType.BOOL.name else 0.2  # skip baseline check for boolean
                assert results_num > 0, "results_num should be greater than 0"
                assert mismatch / results_num <= baseline
                # verify no dup values of the group_by_field in results
                assert len(grpby_values) == len(set(grpby_values))

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "grpby_unsupported_field",
        [DataType.FLOAT.name, DataType.DOUBLE.name, DataType.GEOMETRY.name, ct.default_float_vec_field_name],
    )
    def test_search_group_by_unsupported_field(self, grpby_unsupported_field):
        """
        target: test search group by with the unsupported field
        method: 1. create a collection with data
                2. create index
                3. search with group by the unsupported fields
                verify: the error code and msg
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"metric_type": self.float_vector_metric}
        limit = 1
        # The rejection now happens at the proxy, which names the field rather
        # than repeating the executor's C++ type spelling; the executor's own
        # message is unreachable for these types because the request no longer
        # gets that far.
        error = {ct.err_code: 999,
                 ct.err_msg: f"unsupported data type for group by: field {grpby_unsupported_field}"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            limit=limit,
            group_by_field=grpby_unsupported_field,
            output_fields=[grpby_unsupported_field],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_pagination_group_by(self):
        """
        verify search group by works with pagination
        """
        limit = 10
        page_rounds = 3
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        search_param = {"metric_type": self.bf16_vector_metric}
        default_search_exp = f"{self.primary_field} >= 0"
        grpby_field = self.inverted_string_field
        default_search_field = self.vector_fields[1]
        search_vectors = cf.gen_vectors(
            1,
            dim=self.dims[1],
            vector_data_type=cf.get_field_dtype_by_field_name(collection_info, self.vector_fields[1]),
        )
        all_pages_ids = []
        all_pages_grpby_field_values = []
        for r in range(page_rounds):
            page_res = self.search(
                client,
                self.collection_name,
                data=search_vectors,
                anns_field=default_search_field,
                search_params=search_param,
                limit=limit,
                offset=limit * r,
                filter=default_search_exp,
                group_by_field=grpby_field,
                output_fields=[grpby_field],
                check_task=CheckTasks.check_search_results,
                check_items={"nq": 1, "limit": limit},
            )[0]
            for j in range(limit):
                all_pages_grpby_field_values.append(page_res[0][j].get(grpby_field))
            all_pages_ids += page_res[0].ids
        hit_rate = round(len(set(all_pages_grpby_field_values)) / len(all_pages_grpby_field_values), 3)
        assert hit_rate >= 0.8

        total_res = self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_param,
            limit=limit * page_rounds,
            filter=default_search_exp,
            group_by_field=grpby_field,
            output_fields=[grpby_field],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": 1, "limit": limit * page_rounds},
        )[0]
        hit_num = len(set(total_res[0].ids).intersection(set(all_pages_ids)))
        hit_rate = round(hit_num / (limit * page_rounds), 3)
        assert hit_rate >= 0.8
        log.info(f"search pagination with groupby hit_rate: {hit_rate}")
        grpby_field_values = []
        for i in range(limit * page_rounds):
            grpby_field_values.append(total_res[0][i].get(grpby_field))
        assert len(grpby_field_values) == len(set(grpby_field_values))

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("search_by_pk", [True, False])
    def test_search_pagination_group_size(self, search_by_pk):
        """
        verify search group by works with pagination and group_size
        """
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        limit = 10
        group_size = 5
        page_rounds = 3
        search_param = {"metric_type": self.bf16_vector_metric}
        default_search_exp = f"{self.primary_field} >= 0"
        grpby_field = self.inverted_string_field
        default_search_field = self.vector_fields[1]
        ids_to_search = None
        search_vectors = cf.gen_vectors(
            1,
            dim=self.dims[1],
            vector_data_type=cf.get_field_dtype_by_field_name(collection_info, self.vector_fields[1]),
        )
        if search_by_pk is True:
            query_res = self.query(client, self.collection_name, limit=1, output_fields=[self.primary_field])[0]
            ids_to_search = [query_res[0].get(self.primary_field)]
            search_vectors = None
        all_pages_ids = []
        all_pages_grpby_field_values = []
        res_count = limit * group_size
        for r in range(page_rounds):
            page_res = self.search(
                client,
                self.collection_name,
                data=search_vectors,
                ids=ids_to_search,
                anns_field=default_search_field,
                search_params=search_param,
                limit=limit,
                offset=limit * r,
                filter=default_search_exp,
                group_by_field=grpby_field,
                group_size=group_size,
                strict_group_size=True,
                output_fields=[grpby_field],
                check_task=CheckTasks.check_search_results,
                check_items={"nq": 1, "limit": res_count},
            )[0]
            for j in range(res_count):
                all_pages_grpby_field_values.append(page_res[0][j].get(grpby_field))
            all_pages_ids += page_res[0].ids

        hit_rate = round(len(set(all_pages_grpby_field_values)) / len(all_pages_grpby_field_values), 3)
        expect_hit_rate = round(1 / group_size, 3) * 0.7
        log.info(
            f"expect_hit_rate :{expect_hit_rate}, hit_rate:{hit_rate}, "
            f"unique_group_by_value_count:{len(set(all_pages_grpby_field_values))},"
            f"total_group_by_value_count:{len(all_pages_grpby_field_values)}"
        )
        assert hit_rate >= expect_hit_rate

        total_count = limit * group_size * page_rounds
        total_res = self.search(
            client,
            self.collection_name,
            data=search_vectors,
            ids=ids_to_search,
            anns_field=default_search_field,
            search_params=search_param,
            limit=limit * page_rounds,
            filter=default_search_exp,
            group_by_field=grpby_field,
            group_size=group_size,
            strict_group_size=True,
            output_fields=[grpby_field],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": 1, "limit": total_count},
        )[0]
        hit_num = len(set(total_res[0].ids).intersection(set(all_pages_ids)))
        hit_rate = hit_num / total_count
        assert hit_rate >= 0.8
        log.info(f"search pagination with groupby hit_rate: {hit_rate}")
        grpby_field_values = []
        for i in range(total_count):
            grpby_field_values.append(total_res[0][i].get(grpby_field))
        assert len(grpby_field_values) == total_count
        assert len(set(grpby_field_values)) == limit * page_rounds

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_group_size_min_max(self):
        """
        verify search group by works with min and max group size
        """
        client = self._client()
        collection_info = self.describe_collection(client, self.collection_name)[0]
        group_by_field = self.inverted_string_field
        default_search_field = self.vector_fields[1]
        search_vectors = cf.gen_vectors(
            1,
            dim=self.dims[1],
            vector_data_type=cf.get_field_dtype_by_field_name(collection_info, self.vector_fields[1]),
        )
        search_params = {"metric_type": self.bf16_vector_metric}
        limit = 10
        max_group_size = 10
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_params,
            limit=limit,
            group_by_field=group_by_field,
            group_size=max_group_size,
            strict_group_size=True,
            output_fields=[group_by_field],
        )
        exceed_max_group_size = max_group_size + 1
        error = {
            ct.err_code: 999,
            ct.err_msg: f"input group size:{exceed_max_group_size} exceeds configured max group size:{max_group_size}",
        }
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_params,
            limit=limit,
            group_by_field=group_by_field,
            group_size=exceed_max_group_size,
            strict_group_size=True,
            output_fields=[group_by_field],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        min_group_size = 1
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_params,
            limit=limit,
            group_by_field=group_by_field,
            group_size=max_group_size,
            strict_group_size=True,
            output_fields=[group_by_field],
        )
        below_min_group_size = min_group_size - 1
        error = {ct.err_code: 999, ct.err_msg: f"input group size:{below_min_group_size} is negative"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_params,
            limit=limit,
            group_by_field=group_by_field,
            group_size=below_min_group_size,
            strict_group_size=True,
            output_fields=[group_by_field],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        below_min_group_size = min_group_size - 10
        error = {ct.err_code: 999, ct.err_msg: f"input group size:{below_min_group_size} is negative"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=default_search_field,
            search_params=search_params,
            limit=limit,
            group_by_field=group_by_field,
            group_size=below_min_group_size,
            strict_group_size=True,
            output_fields=[group_by_field],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_search_iterator_not_support_group_by(self):
        """
        target: test search iterator does not support group by
        method: 1. create a collection with data
                2. create index HNSW
                3. search iterator with group by
                4. search with filtering every value of group_by_field
                verify: error code and msg
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"metric_type": self.float_vector_metric}
        grpby_field = DataType.VARCHAR.name
        error = {ct.err_code: 1100, ct.err_msg: "Not allowed to do groupBy when doing iteration"}
        self.search_iterator(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            batch_size=10,
            limit=100,
            group_by_field=grpby_field,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_range_search_not_support_group_by(self):
        """
        target: test range search does not support group by
        method: 1. create a collection with data
                2. create index hnsw
                3. range search with group by
                verify: the error code and msg
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        grpby_field = DataType.VARCHAR.name
        error = {ct.err_code: 1100, ct.err_msg: "Not allowed to do range-search when doing search-group-by"}
        range_search_params = {"metric_type": "COSINE", "params": {"radius": 0.1, "range_filter": 0.5}}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=range_search_params,
            limit=5,
            group_by_field=grpby_field,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_group_by_nonexistent_field_on_dynamic_enabled_collection(self):
        """
        target: test search group by with a non-existing field against dynamic field enabled collection
        method: 1. create a collection with dynamic field enabled
                2. search with group by a nonexistent dynamic field
                verify: returns 1 result (all rows have null value for the field, grouped into one group)
        """
        client = self._client()
        nq = 2
        search_vectors = cf.gen_vectors(nq, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"metric_type": self.float_vector_metric}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            limit=100,
            group_by_field="nonexist_field",
            check_task=CheckTasks.check_search_results,
            check_items={"nq": nq, "limit": 1},
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_group_by_invalid_field_type(self):
        """
        target: test search group by with an integer (invalid type) as field name
        method: search with group_by_field=21
        verify: server returns error
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"metric_type": self.float_vector_metric}
        error = {ct.err_code: 65535, ct.err_msg: "cannot parse identifier"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            limit=100,
            group_by_field=21,
            check_task=CheckTasks.err_res,
            check_items=error,
        )


@pytest.mark.xdist_group("TestGroupSearchInvalid")
@pytest.mark.tags(CaseLabel.GPU)
class TestGroupSearchInvalid(TestMilvusClientV2Base):
    """Shared collection for group-by invalid input tests.
    Schema: int64_pk(PK, auto_id), float_vector(128), int8_vector(64), all scalar types (nullable),
            dynamic=False
    Data: 2000 rows
    Index: FLAT/L2, HNSW/COSINE
    """

    def setup_class(self):
        super().setup_class(self)
        self.collection_name = "TestGroupSearchInvalid" + cf.gen_unique_str("group_by")
        self.primary_field = "int64_pk"
        self.float_vector_field_name = ct.default_float_vec_field_name
        self.int8_vector_field_name = "int8_vector"
        self.vector_fields = [self.float_vector_field_name, self.int8_vector_field_name]
        self.float_vector_dim = 128
        self.int8_vector_dim = 64
        self.dims = [self.float_vector_dim, self.int8_vector_dim]
        self.float_vector_metric = "L2"
        self.int8_vector_metric = "COSINE"
        self.float_vector_index = "FLAT"
        self.int8_vector_index = "HNSW"
        self.index_types = [self.float_vector_index, self.int8_vector_index]

    @pytest.fixture(scope="class", autouse=True)
    def prepare_collection(self, request):
        """
        Initialize collection before test class runs
        """
        # Get client connection
        client = self._client()

        # Create collection
        fields = []
        fields.append(FieldSchema(name=self.primary_field, dtype=DataType.INT64, is_primary=True, auto_id=True))
        fields.append(
            FieldSchema(name=self.float_vector_field_name, dtype=DataType.FLOAT_VECTOR, dim=self.float_vector_dim)
        )

        for data_type in ct.all_scalar_data_types:
            fields.append(cf.gen_scalar_field(data_type, name=data_type.name, nullable=True))

        collection_schema = CollectionSchema(fields, enable_dynamic_field=False)
        collection_schema.add_field(self.int8_vector_field_name, DataType.INT8_VECTOR, dim=self.int8_vector_dim)
        self.create_collection(client, self.collection_name, schema=collection_schema, force_teardown=False)

        # Define number of insert iterations
        insert_times = 2
        nb = 1000
        # Insert data multiple times with non-duplicated primary keys
        for _ in range(insert_times):
            rows = cf.gen_row_data_by_schema(nb, schema=collection_schema)
            # Insert into collection
            self.insert(client, self.collection_name, data=rows)

        self.flush(client, self.collection_name)

        # Create index
        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name=self.float_vector_field_name,
            metric_type=self.float_vector_metric,
            index_type=self.float_vector_index,
        )
        index_params.add_index(
            field_name=self.int8_vector_field_name,
            metric_type=self.int8_vector_metric,
            index_type=self.int8_vector_index,
        )
        self.create_index(client, self.collection_name, index_params=index_params)
        self.wait_for_index_ready(client, self.collection_name, index_name=self.float_vector_field_name)
        self.wait_for_index_ready(client, self.collection_name, index_name=self.int8_vector_field_name)

        # Load collection
        self.load_collection(client, self.collection_name)

        def teardown():
            self.drop_collection(self._client(), self.collection_name)

        request.addfinalizer(teardown)

    @pytest.mark.tags(CaseLabel.L2)
    def test_search_group_by_multi_fields(self):
        """
        target: test search group by with the multi fields
        method: 1. create a collection with data
                2. create index
                3. search with group by the multi fields
                verify: the error code and msg
        """
        client = self._client()
        search_params = {"metric_type": self.float_vector_metric}
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        # verify
        error = {ct.err_code: 1700, ct.err_msg: "groupBy field not found in schema"}
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            limit=10,
            group_by_field=[DataType.VARCHAR.name, DataType.INT32.name],
            output_fields=[DataType.VARCHAR.name, DataType.INT32.name],
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("grpby_nonexist_field", ["nonexist_field", 21])
    def test_search_group_by_nonexistent_field(self, grpby_nonexist_field):
        """
        target: test search group by with the nonexisting field
        method: 1. create a collection with data
                2. create index
                3. search with group by the unsupported fields
                verify: the error code and msg
        """
        client = self._client()
        search_vectors = cf.gen_vectors(1, dim=self.float_vector_dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"metric_type": self.float_vector_metric}
        limit = 1
        error = {
            ct.err_code: 1700,
            ct.err_msg: f"groupBy field not found in schema: field not found[field={grpby_nonexist_field}]",
        }
        self.search(
            client,
            self.collection_name,
            data=search_vectors,
            anns_field=self.float_vector_field_name,
            search_params=search_params,
            limit=limit,
            group_by_field=grpby_nonexist_field,
            check_task=CheckTasks.err_res,
            check_items=error,
        )


class TestSearchGroupByIndependent(TestMilvusClientV2Base):
    @pytest.mark.tags(CaseLabel.L0)
    def test_search_group_by_nullable_vector(self):
        """
        target: test group-by search on an indexed nullable vector field
        method: create collection with nullable FLOAT_VECTOR, insert mixed null/non-null vectors,
                build IVF_FLAT index, search with INT8 group-by and is-not-null scalar filter
        expected: search returns grouped results from non-null scalar groups
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        dim = 36
        nb = 10000
        vector_field = ct.default_float_vec_field_name
        group_by_field = DataType.INT8.name

        schema = self.create_schema(client, enable_dynamic_field=False)[0]
        schema.add_field(field_name=ct.default_primary_field_name, datatype=DataType.INT64, is_primary=True)
        schema.add_field(field_name=vector_field, datatype=DataType.FLOAT_VECTOR, dim=dim, nullable=True)
        schema.add_field(field_name=group_by_field, datatype=DataType.INT8, nullable=True)
        self.create_collection(client, collection_name, schema=schema)

        vectors = cf.gen_vectors(nb, dim=dim, vector_data_type=DataType.FLOAT_VECTOR)
        rows = [
            {
                ct.default_primary_field_name: i,
                vector_field: None if i % 10 == 9 else vectors[i],
                group_by_field: None if i % 5 == 0 else i % 100,
            }
            for i in range(nb)
        ]
        self.insert(client, collection_name, data=rows)
        self.flush(client, collection_name)

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(
            field_name=vector_field, metric_type="COSINE", index_type="IVF_FLAT", params={"nlist": 128}
        )
        self.create_index(client, collection_name, index_params=index_params)
        self.wait_for_index_ready(client, collection_name, index_name=vector_field)
        self.load_collection(client, collection_name)

        nq = 2
        limit = 15
        search_vectors = cf.gen_vectors(nq, dim=dim, vector_data_type=DataType.FLOAT_VECTOR)
        search_params = {"params": {"nprobe": 32}, "metric_type": "COSINE"}
        res = self.search(
            client,
            collection_name,
            data=search_vectors,
            anns_field=vector_field,
            search_params=search_params,
            limit=limit,
            filter=f"{group_by_field} is not null",
            group_by_field=group_by_field,
            output_fields=[group_by_field],
        )[0]

        for hits in res:
            group_values = [hit.get(group_by_field) for hit in hits]
            assert len(group_values) == limit
            assert None not in group_values
            assert len(group_values) == len(set(group_values))

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("metric", ["L2", "IP", "COSINE"])
    def test_search_group_by_flat_index_correctness(self, metric):
        """
        target: test search group by with FLAT index returns correct results
        method: 1. create a collection with FLAT index
                2. insert data with group_by field having multiple values per group
                3. search with and without group_by
                4. verify group_by search returns the best result (same as normal search top-1)
        expected: The top result from group_by search should match the top result from normal search
                  for the same group
        issue: https://github.com/milvus-io/milvus/issues/46349
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(client)[0]
        schema.add_field(field_name=ct.default_primary_field_name, datatype=DataType.INT64, is_primary=True)
        schema.add_field(field_name=ct.default_float_vec_field_name, datatype=DataType.FLOAT_VECTOR, dim=ct.default_dim)
        schema.add_field(field_name=ct.default_int32_field_name, datatype=DataType.INT32)

        index_params = self.prepare_index_params(client)[0]
        index_params.add_index(field_name=ct.default_float_vec_field_name, index_type="FLAT", metric_type=metric)
        self.create_collection(client, collection_name, schema=schema, index_params=index_params)
        self.load_collection(client, collection_name)

        for _ in range(10):
            all_vectors = cf.gen_vectors(ct.default_nb, dim=ct.default_dim)
            rows = [
                {
                    ct.default_primary_field_name: i,
                    ct.default_float_vec_field_name: all_vectors[i],
                    ct.default_int32_field_name: i,
                }
                for i in range(ct.default_nb)
            ]
            self.insert(client, collection_name, data=rows)
        self.flush(client, collection_name)

        nq = 1
        limit = 1
        search_vectors = cf.gen_vectors(nq, dim=ct.default_dim)
        grpby_field = ct.default_int32_field_name

        search_params = {"metric_type": metric}

        # normal search to get the best result
        normal_res = self.search(
            client,
            collection_name,
            data=search_vectors,
            search_params=search_params,
            limit=limit,
            output_fields=[grpby_field],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": nq, "limit": limit},
        )[0]
        # group_by search
        groupby_res = self.search(
            client,
            collection_name,
            data=search_vectors,
            search_params=search_params,
            limit=limit,
            group_by_field=grpby_field,
            output_fields=[grpby_field],
            check_task=CheckTasks.check_search_results,
            check_items={"nq": nq, "limit": limit},
        )[0]
        # verify that the top result from group_by search matches the normal search
        # for the same group value, group_by should return the best (closest) result
        normal_top_distance = normal_res[0][0].distance
        normal_top_group = normal_res[0][0].entity.get(grpby_field)
        groupby_top_distance = groupby_res[0][0].distance
        groupby_top_group = groupby_res[0][0].entity.get(grpby_field)

        log.info(f"Normal search top result: distance={normal_top_distance}, group={normal_top_group}")
        log.info(f"GroupBy search top result: distance={groupby_top_distance}, group={groupby_top_group}")

        # The group_by result should have the same or better distance as normal search
        # because group_by returns the best result per group
        if metric == "L2":
            # For L2, smaller is better
            assert groupby_top_distance <= normal_top_distance + epsilon, (
                "GroupBy search should return result with distance <= normal search for L2 metric"
            )
        else:
            # For IP/COSINE, larger is better
            assert groupby_top_distance >= normal_top_distance - epsilon, (
                f"GroupBy search should return result with distance >= normal search for {metric} metric"
            )

    def _load_exact_group_rows(self, client, name, rows):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("grp", DataType.INT64)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=2)
        self.create_collection(client, name, schema=schema, num_shards=1)
        self.insert(client, name, rows)
        self.flush(client, name)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index("vec", index_type="FLAT", metric_type="IP")
        self.create_index(client, name, index_params=indexes)
        self.load_collection(client, name)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        "sealed_ids, appended_ids, group_limit, group_size, offset, exclude_id, expected_ids",
        [
            pytest.param([1, 2, 3, 4], [], 1, 2, 0, None, [1, 3], id="single-segment"),
            pytest.param([1, 2], [3], 1, 2, 0, None, [1, 3], id="no-competing-group"),
            pytest.param([1, 2], [3, 4], 1, 2, 0, None, [1, 3], id="better-member-in-second-segment"),
            pytest.param([1, 2], [3, 4, 5], 1, 2, 0, None, [1, 3], id="winning-group-ranked-third-in-second-segment"),
            pytest.param([1, 2], [3, 4], 1, 2, 0, 2, [1, 3], id="filter-leaves-exactly-two"),
            pytest.param([1, 2], [4], 1, 2, 0, 2, [1], id="only-one-eligible-member"),
            pytest.param([1, 2, 8], [3, 4], 1, 3, 0, None, [1, 3, 2], id="group-size-three"),
            pytest.param([1, 4, 6], [3, 5, 7], 2, 2, 0, None, [1, 3, 4, 7], id="second-ranked-group"),
            pytest.param([1, 4, 6], [3, 5, 7], 1, 2, 1, None, [4, 7], id="second-page"),
        ],
    )
    def test_search_group_by_exact_members(
        self, sealed_ids, appended_ids, group_limit, group_size, offset, exclude_id, expected_ids
    ):
        """
        target: Return the best eligible members of each global group (#55665).
        method: Seal the first batch, append to the loaded collection, then compare plain and grouped FLAT searches.
        expected: Group membership, order and IP scores match the known rows, including legitimately short groups.
        """
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()

        # (group, IP score against [1, 0]); all scores are distinct.
        catalog = {
            1: (1, 1.0),
            2: (1, 0.80),
            3: (1, 0.95),
            4: (2, 0.99),
            5: (3, 0.98),
            6: (2, 0.79),
            7: (2, 0.92),
            8: (1, 0.75),
        }
        rows = {pk: {"id": pk, "grp": grp, "vec": [score, 0.0]} for pk, (grp, score) in catalog.items()}
        self._load_exact_group_rows(client, name, [rows[pk] for pk in sealed_ids])
        if appended_ids:
            self.insert(client, name, [rows[pk] for pk in appended_ids])

        params = dict(
            data=[[1.0, 0.0]],
            anns_field="vec",
            search_params={"metric_type": "IP"},
            filter="" if exclude_id is None else f"id != {exclude_id}",
            consistency_level="Strong",
            output_fields=["grp"],
        )
        eligible = [pk for pk in sealed_ids + appended_ids if pk != exclude_id]
        plain = self.search(client, name, limit=len(sealed_ids) + len(appended_ids), **params)[0][0]
        assert plain.ids == sorted(eligible, key=lambda pk: catalog[pk][1], reverse=True)

        hits = self.search(
            client,
            name,
            limit=group_limit,
            offset=offset,
            group_by_field="grp",
            group_size=group_size,
            strict_group_size=True,
            **params,
        )[0][0]
        assert hits.ids == expected_ids
        assert [hit.entity.get("grp") for hit in hits] == [catalog[pk][0] for pk in expected_ids]
        assert hits.distances == pytest.approx([catalog[pk][1] for pk in expected_ids], abs=1e-6)

    @pytest.mark.tags(CaseLabel.L0)
    def test_search_group_by_two_sealed_partitions(self):
        """Return the best two members across two sealed segments after release and reload (#55665)."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._load_exact_group_rows(
            client,
            name,
            [
                {"id": 1, "grp": 1, "vec": [1.0, 0.0]},
                {"id": 2, "grp": 1, "vec": [0.80, 0.0]},
            ],
        )
        self.create_partition(client, name, "later")
        self.insert(
            client,
            name,
            [
                {"id": 3, "grp": 1, "vec": [0.95, 0.0]},
                {"id": 4, "grp": 2, "vec": [0.99, 0.0]},
            ],
            partition_name="later",
        )
        self.flush(client, name)
        self.release_collection(client, name)
        self.load_collection(client, name)

        deadline = time.monotonic() + 60
        segments = []
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, f"Timed out waiting for two sealed partitions. Last segments: {segments}"
            segments = client.list_loaded_segments(name, timeout=remaining)
            partitions = {s.partition_id for s in segments if s.state == SegmentState.Sealed and s.num_rows == 2}
            if len(partitions) == 2:
                break
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))

        query = dict(
            data=[[1.0, 0.0]], anns_field="vec", search_params={"metric_type": "IP"}, consistency_level="Strong"
        )
        plain = self.search(client, name, limit=4, **query)[0][0]
        assert plain.ids == [1, 4, 3, 2]
        hits = self.search(
            client, name, limit=1, group_by_field="grp", group_size=2, strict_group_size=True, **query,
        )[0][0]
        assert hits.ids == [1, 3]

    @pytest.mark.tags(CaseLabel.L0)
    def test_search_group_by_ordered_pages(self):
        """Check all three two-group pages against the known ranking from exact IP scores."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        # (group key, IP score) in primary key order, starting at ID 1.
        members = [
            (30, 85),
            (10, 56),
            (20, 64),
            (60, 61),
            (50, 89),
            (40, 92),
            (60, 98),
            (50, 74),
            (40, 42),
            (30, 62),
            (20, 96),
            (10, 93),
        ]
        rows = [{"id": pk, "grp": grp, "vec": [float(score), 0.0]} for pk, (grp, score) in enumerate(members, start=1)]
        self._load_exact_group_rows(client, name, rows)

        # Each tuple holds the two IDs of a group. Groups rank by their best member.
        expected_groups = [(7, 4), (11, 3), (12, 2), (6, 9), (5, 8), (1, 10)]
        page_size = 2
        for offset in range(0, len(expected_groups), page_size):
            hits = self.search(
                client,
                name,
                data=[[1.0, 0.0]],
                anns_field="vec",
                search_params={"metric_type": "IP"},
                consistency_level="Strong",
                limit=page_size,
                offset=offset,
                group_by_field="grp",
                group_size=2,
                strict_group_size=True,
            )[0][0]
            expected_ids = [pk for group in expected_groups[offset : offset + page_size] for pk in group]
            assert hits.ids == expected_ids, f"group offset {offset}"
