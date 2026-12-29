# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""End-to-end Python SDK coverage for TEXT_MATCH, PHRASE_MATCH, and TEXT_MATCH_FUZZY
on StructArray VarChar sub-fields (PR #55993)."""

import time

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel, CheckTasks
from common.struct_array_text_match import has_array_text_match_markers
from pymilvus import DataType

DIM = 8
MAX_CAPACITY = 8


def _vec(seed: int) -> list[float]:
    return [float((seed + i) % 7 + 1) * 0.1 for i in range(DIM)]


class TestMilvusClientStructArrayTextMatch(TestMilvusClientV2Base):
    """Public PyMilvus MilvusClient contract tests for StructArray VarChar text match."""

    @pytest.mark.tags(CaseLabel.L0)
    def test_struct_array_text_match_lifecycle_and_element_search(self):
        """
        target: verify PyMilvus create, describe, insert, query, and element search on StructArray text match
        method: create struct with element-nullable VarChar (enable_analyzer + enable_match), insert valid,
                cross-element split, empty, row-null, and element-null rows; verify growing and sealed views
        expected: __array_text_match__ preserved in describe_collection; exact PK and element hits match oracle
        """
        client = self._client()
        coll_name = cf.gen_unique_str("py_struct_text")

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("pk", DataType.INT64, is_primary=True)
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=DIM)

        struct_schema = client.create_struct_field_schema()
        struct_schema.add_field(
            "body",
            DataType.VARCHAR,
            max_length=256,
            nullable=True,
            enable_analyzer=True,
            enable_match=True,
            analyzer_params={"type": "standard"},
        )
        struct_schema.add_field("lang", DataType.VARCHAR, max_length=16, nullable=False)
        struct_schema.add_field("vec", DataType.FLOAT_VECTOR, dim=DIM)
        schema.add_field(
            "reviews",
            datatype=DataType.ARRAY,
            element_type=DataType.STRUCT,
            struct_schema=struct_schema,
            max_capacity=MAX_CAPACITY,
            nullable=True,
        )

        index_params = client.prepare_index_params()
        index_params.add_index(field_name="embedding", index_type="HNSW", metric_type="COSINE")
        index_params.add_index(field_name="reviews[vec]", index_type="HNSW", metric_type="COSINE")

        self.create_collection(
            client,
            coll_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        desc = client.describe_collection(coll_name)
        assert has_array_text_match_markers(desc, "reviews", "body"), desc

        rows = [
            {
                "pk": 1,
                "embedding": _vec(1),
                "reviews": [
                    {"body": "new york harbor", "lang": "en", "vec": _vec(11)},
                    {"body": "plain text", "lang": "fr", "vec": _vec(12)},
                ],
            },
            {
                "pk": 2,
                "embedding": _vec(2),
                "reviews": [
                    {"body": "new", "lang": "en", "vec": _vec(21)},
                    {"body": "york", "lang": "en", "vec": _vec(22)},
                ],
            },
            {"pk": 3, "embedding": _vec(3), "reviews": []},
            {"pk": 4, "embedding": _vec(4), "reviews": None},
            {
                "pk": 5,
                "embedding": _vec(5),
                "reviews": [
                    {"body": None, "lang": "en", "vec": _vec(51)},
                    {"body": "new big york milvus", "lang": "en", "vec": _vec(52)},
                ],
            },
            {
                "pk": 6,
                "embedding": _vec(6),
                "reviews": [
                    {"body": "new york metro line", "lang": "en", "vec": _vec(61)},
                    {"body": "new fine york museum", "lang": "en", "vec": _vec(62)},
                ],
            },
        ]
        self.insert(client, coll_name, rows)

        def assert_queries(stage: str):
            sealed = stage == "sealed"
            if not sealed:
                time.sleep(0.5)
            checks = [
                ('MATCH_ANY(reviews, TEXT_MATCH($[body], "york"))', {1, 2, 5, 6}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))', {1, 6}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 99))', {1, 5, 6}),
                ('MATCH_MOST(reviews, TEXT_MATCH($[body], "york"), threshold=0)', {3}),
                ('MATCH_EXACT(reviews, TEXT_MATCH_FUZZY($[body], "mlivus", max_edit_distance=2), threshold=1)', {5}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1) && $[lang] == "en")', {1, 5, 6}),
                # PK 1 has the phrase and the French label on different elements.
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1) && $[lang] == "fr")', set()),
                ("MATCH_ANY(reviews, $[body] IS NULL)", {5}),
            ]
            for expr, expected_pks in checks:
                res = client.query(
                    coll_name,
                    filter=expr,
                    output_fields=["pk"],
                    consistency_level="Strong",
                    ignore_growing=sealed,
                )
                got = {r["pk"] for r in res}
                assert got == expected_pks, f"{stage} expr={expr} want={expected_pks} got={got}"

            for lang, expected_hits in [("en", [(1, 0), (5, 1), (6, 0), (6, 1)]), ("fr", [])]:
                for hints in [None, "iterative_filter"]:
                    search_params = {"hints": hints} if hints else {}
                    sres = client.search(
                        coll_name,
                        data=[_vec(11)],
                        anns_field="reviews[vec]",
                        filter=f'ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york", 2) && $[lang] == "{lang}")',
                        limit=10,
                        search_params=search_params,
                        output_fields=["pk"],
                        consistency_level="Strong",
                        ignore_growing=sealed,
                    )
                    raw_hits = []
                    for h in sres[0]:
                        off = h.get("offset", h.get("element_offset"))
                        assert off is not None, f"{stage} lang={lang} hints={hints} missing element offset in hit={h}"
                        raw_hits.append((h["entity"]["pk"], int(off)))
                    assert len(raw_hits) == len(set(raw_hits)), (
                        f"{stage} lang={lang} hints={hints} duplicate hits={raw_hits}"
                    )
                    assert sorted(raw_hits) == expected_hits, (
                        f"{stage} lang={lang} hints={hints} want={expected_hits} got={sorted(raw_hits)}"
                    )

        assert_queries("growing")
        client.flush(coll_name)
        client.release_collection(coll_name)
        client.load_collection(coll_name)
        assert_queries("sealed")

    @pytest.mark.tags(CaseLabel.L1)
    def test_struct_array_text_match_highlight_boundary(self):
        """
        target: verify top-level LexicalHighlighter works alongside StructArray text-match filter,
                and direct highlighting on struct sub-field follows explicit contract
        method: create collection with top-level VarChar headline + StructArray VarChar body (both
                enable_analyzer+enable_match); run search with MATCH_ANY(reviews, TEXT_MATCH(...)) and
                LexicalHighlighter on headline; probe direct highlight on reviews[body]
        expected: top-level headline highlight returns expected row and snippet; direct highlight on
                  reviews[body] is either cleanly rejected or returns structured error without crashing
        """
        from pymilvus import LexicalHighlighter

        client = self._client()
        coll_name = cf.gen_unique_str("py_struct_hl")

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("pk", DataType.INT64, is_primary=True)
        schema.add_field("headline", DataType.VARCHAR, max_length=256, enable_analyzer=True, enable_match=True)
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=DIM)
        ss = client.create_struct_field_schema()
        ss.add_field("body", DataType.VARCHAR, max_length=256, nullable=True, enable_analyzer=True, enable_match=True)
        schema.add_field(
            "reviews",
            datatype=DataType.ARRAY,
            element_type=DataType.STRUCT,
            struct_schema=ss,
            max_capacity=MAX_CAPACITY,
            nullable=True,
        )
        idx = client.prepare_index_params()
        idx.add_index("embedding", index_type="HNSW", metric_type="COSINE")
        self.create_collection(client, coll_name, schema=schema, index_params=idx, consistency_level="Strong")

        self.insert(
            client,
            coll_name,
            [
                {
                    "pk": 1,
                    "headline": "harbor cruise guide",
                    "embedding": _vec(1),
                    "reviews": [{"body": "new york harbor"}],
                },
                {"pk": 2, "headline": "harbor train map", "embedding": _vec(2), "reviews": [{"body": "tokyo station"}]},
            ],
        )
        client.flush(coll_name)

        hl = LexicalHighlighter(
            pre_tags=["<b>"],
            post_tags=["</b>"],
            highlight_search_text=False,
            highlight_query=[{"type": "TextMatch", "field": "headline", "text": "harbor"}],
        )
        res = client.search(
            coll_name,
            data=[_vec(1)],
            anns_field="embedding",
            filter='TEXT_MATCH(headline, "harbor") && MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))',
            limit=5,
            output_fields=["pk", "headline"],
            highlighter=hl,
            consistency_level="Strong",
        )
        assert [h["entity"]["pk"] for h in res[0]] == [1], res[0]
        assert "highlight" in res[0][0] and "headline" in res[0][0]["highlight"], res[0][0]
        assert any("<b>harbor</b>" in frag for frag in res[0][0]["highlight"]["headline"]["fragments"]), res[0][0]

        # Direct highlight on struct sub-field reviews[body] via explicit highlight_query must be
        # rejected upfront with code=1100 InvalidParameter (issue #56633, fixed by #56769).
        hl_sub = LexicalHighlighter(
            pre_tags=["<b>"],
            post_tags=["</b>"],
            highlight_search_text=False,
            highlight_query=[{"type": "TextMatch", "field": "reviews[body]", "text": "york"}],
        )
        with pytest.raises(Exception) as exc_info:
            client.search(
                coll_name,
                data=[_vec(1)],
                anns_field="embedding",
                filter='MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))',
                limit=5,
                output_fields=["pk"],
                highlighter=hl_sub,
                consistency_level="Strong",
            )
        err_str = str(exc_info.value).lower()
        assert "code=1100" in err_str, f"expected code=1100 InvalidParameter, got: {exc_info.value}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_struct_array_text_match_invalid_options_rejected(self):
        """
        target: verify PyMilvus create_collection rejects enable_match without enable_analyzer
        method: declare VarChar struct sub-field with enable_match=True and enable_analyzer=False
        expected: server rejects with code 1100 and collection is not created
        """
        client = self._client()
        coll_name = cf.gen_unique_str("py_struct_text_neg")

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("pk", DataType.INT64, is_primary=True)
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=DIM)
        struct_schema = client.create_struct_field_schema()
        struct_schema.add_field(
            "body",
            DataType.VARCHAR,
            max_length=64,
            nullable=True,
            enable_analyzer=False,
            enable_match=True,
        )
        schema.add_field(
            "reviews",
            datatype=DataType.ARRAY,
            element_type=DataType.STRUCT,
            struct_schema=struct_schema,
            max_capacity=MAX_CAPACITY,
            nullable=True,
        )
        error, _ = self.create_collection(
            client,
            coll_name,
            schema=schema,
            check_task=CheckTasks.err_res,
            check_items={"err_code": 1100, "err_msg": "enable_analyzer"},
        )
        assert error.code == 1100, error.message
        assert not client.has_collection(coll_name)
