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

"""RESTful v2 E2E coverage for TEXT_MATCH, PHRASE_MATCH, and TEXT_MATCH_FUZZY
on StructArray VarChar sub-fields (PR #55993)."""

import time

import pytest
from base.testbase import TestBase
from utils.constant import CaseLabel
from utils.utils import gen_collection_name

DIM = 8


def _vec(seed: int) -> list[float]:
    return [float((seed + i) % 7 + 1) * 0.1 for i in range(DIM)]


@pytest.mark.tags(CaseLabel.L1)
class TestRestfulStructArrayTextMatch(TestBase):
    """Direct HTTP JSON v2 contract tests for StructArray VarChar text match."""

    def test_rest_struct_array_text_match_lifecycle_and_negative(self):
        """
        target: verify RESTful v2 create, describe, insert, query, search, and negative rejection
        method: create collection with structFields VarChar enable_analyzer+enable_match via /v2/vectordb,
                verify describe exposes __array_text_match__, query MATCH_* and ELEMENT_FILTER,
                and reject invalid enable_match without enable_analyzer
        expected: REST code 0 and exact matching PKs for valid paths; code 1100 for invalid DDL
        """
        name = gen_collection_name("rest_stm")
        self.name = name
        payload = {
            "collectionName": name,
            "schema": {
                "autoID": False,
                "enableDynamicField": False,
                "fields": [
                    {"fieldName": "pk", "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "embedding", "dataType": "FloatVector", "elementTypeParams": {"dim": str(DIM)}},
                ],
                "structFields": [
                    {
                        "fieldName": "reviews",
                        "nullable": True,
                        "typeParams": {"max_capacity": "8"},
                        "fields": [
                            {
                                "fieldName": "body",
                                "dataType": "Array",
                                "elementDataType": "VarChar",
                                "elementNullable": True,
                                "elementTypeParams": {
                                    "max_length": "256",
                                    "enable_analyzer": True,
                                    "enable_match": True,
                                },
                            },
                            {
                                "fieldName": "lang",
                                "dataType": "Array",
                                "elementDataType": "VarChar",
                                "elementTypeParams": {"max_length": "16"},
                            },
                            {
                                "fieldName": "vec",
                                "dataType": "ArrayOfVector",
                                "elementDataType": "FloatVector",
                                "elementTypeParams": {"dim": str(DIM)},
                            },
                        ],
                    }
                ],
            },
            "indexParams": [
                {
                    "fieldName": "embedding",
                    "indexName": "embedding",
                    "metricType": "COSINE",
                    "indexType": "HNSW",
                    "params": {"M": 16, "efConstruction": 200},
                },
                {
                    "fieldName": "reviews[vec]",
                    "indexName": "reviews_vec",
                    "metricType": "COSINE",
                    "indexType": "HNSW",
                    "params": {"M": 16, "efConstruction": 200},
                },
            ],
        }
        rsp = self.collection_client.collection_create(payload)
        assert rsp["code"] == 0, rsp

        def wait_loaded(timeout=120):
            deadline = time.monotonic() + timeout
            last_rsp = None
            while time.monotonic() < deadline:
                last_rsp = self.collection_client.collection_describe(name)
                assert last_rsp["code"] == 0, last_rsp
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if last_rsp.get("data", {}).get("load") == "LoadStateLoaded":
                    return last_rsp
                time.sleep(min(1, remaining))
            pytest.fail(f"{name} did not load within {timeout}s, last describe response: {last_rsp}")

        # Describe must preserve __array_text_match__=true
        desc = wait_loaded()
        sfs = desc["data"].get("structFields", [])
        assert len(sfs) == 1
        body_field = next(f for f in sfs[0]["fields"] if f["name"] == "body")
        params_map = {kv["key"]: kv["value"] for kv in body_field.get("params", [])}
        assert params_map.get("__array_text_match__") == "true", params_map

        # Insert rows covering exact phrase, cross-element split, empty, row-null, element-null + fuzzy
        insert_rsp = self.vector_client.vector_insert(
            {
                "collectionName": name,
                "data": [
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
                ],
            }
        )
        assert insert_rsp["code"] == 0, insert_rsp
        time.sleep(0.5)

        def check_queries(stage: str):
            for expr, expected in [
                ('MATCH_ANY(reviews, TEXT_MATCH($[body], "york"))', {1, 2, 5, 6}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))', {1, 6}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 99))', {1, 5, 6}),
                ('MATCH_EXACT(reviews, TEXT_MATCH_FUZZY($[body], "mlivus", max_edit_distance=2), threshold=1)', {5}),
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1) && $[lang] == "en")', {1, 5, 6}),
                # PK 1 has the phrase and the French label on different elements.
                ('MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1) && $[lang] == "fr")', set()),
            ]:
                qr = self.vector_client.vector_query(
                    {
                        "collectionName": name,
                        "filter": expr,
                        "outputFields": ["pk"],
                        "consistencyLevel": "Strong",
                    },
                    timeout=5 if expected else 0,
                )
                assert qr["code"] == 0, f"{stage} {expr} -> {qr}"
                got = {row["pk"] for row in qr["data"]}
                assert got == expected, f"{stage} {expr} want={expected} got={got}"

            for lang, expected_hits in [("en", [(1, 0), (5, 1), (6, 0), (6, 1)]), ("fr", [])]:
                sr = self.vector_client.vector_search(
                    {
                        "collectionName": name,
                        "annsField": "reviews[vec]",
                        "data": [_vec(11)],
                        "filter": f'ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york", 2) && $[lang] == "{lang}")',
                        "limit": 10,
                        "outputFields": ["pk"],
                        "consistencyLevel": "Strong",
                    },
                    timeout=10 if expected_hits else 0,
                )
                assert sr["code"] == 0, sr
                raw_hits = []
                for row in sr["data"]:
                    assert "offset" in row and row["offset"] is not None, f"{stage} lang={lang} missing offset in {row}"
                    raw_hits.append((row["pk"], int(row["offset"])))
                assert len(raw_hits) == len(set(raw_hits)), f"{stage} lang={lang} duplicate hits={raw_hits}"
                assert sorted(raw_hits) == expected_hits, (
                    f"{stage} lang={lang} want={expected_hits} got={sorted(raw_hits)}"
                )

        check_queries("growing")
        flush_rsp = self.collection_client.flush(name)
        assert flush_rsp["code"] == 0, flush_rsp
        rel_rsp = self.collection_client.collection_release(collection_name=name)
        assert rel_rsp["code"] == 0, rel_rsp
        load_rsp = self.collection_client.collection_load(collection_name=name)
        assert load_rsp["code"] == 0, load_rsp
        wait_loaded()
        check_queries("sealed")

        # Negative REST DDL: enable_match=true without enable_analyzer=true rejected with code 1100
        bad_name = gen_collection_name("rest_stm_neg")
        bad_payload = {
            "collectionName": bad_name,
            "schema": {
                "autoID": False,
                "fields": [
                    {"fieldName": "pk", "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "embedding", "dataType": "FloatVector", "elementTypeParams": {"dim": str(DIM)}},
                ],
                "structFields": [
                    {
                        "fieldName": "reviews",
                        "nullable": True,
                        "typeParams": {"max_capacity": "8"},
                        "fields": [
                            {
                                "fieldName": "body",
                                "dataType": "Array",
                                "elementDataType": "VarChar",
                                "elementNullable": True,
                                "elementTypeParams": {
                                    "max_length": "64",
                                    "enable_analyzer": False,
                                    "enable_match": True,
                                },
                            }
                        ],
                    }
                ],
            },
        }
        bad_rsp = self.collection_client.collection_create(bad_payload)
        assert bad_rsp["code"] == 1100 and "enable_analyzer" in bad_rsp.get("message", ""), bad_rsp
