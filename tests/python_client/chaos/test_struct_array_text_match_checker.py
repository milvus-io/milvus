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

from unittest.mock import Mock

import pytest
from chaos import checker as checker_mod


@pytest.fixture
def struct_text_client(monkeypatch):
    client = Mock()
    client.has_collection.return_value = False
    client.list_indexes.return_value = []
    client.get_collection_stats.return_value = {"row_count": 0}
    client.describe_collection.return_value = {
        "fields": [
            {
                "name": "reviews",
                "struct_fields": [{"name": "body", "params": {"__array_text_match__": "true"}}],
            }
        ]
    }
    # Keep the real schema builders and Checker setup, replacing only the RPC client.
    factory = Mock(wraps=checker_mod.MilvusClient, return_value=client)
    monkeypatch.setattr(checker_mod, "MilvusClient", factory)
    monkeypatch.setattr(checker_mod, "request_records", Mock())
    return client


@pytest.mark.parametrize("workload", ["single_request", "concurrent"])
def test_struct_array_text_match_registration_and_operations(monkeypatch, struct_text_client, workload):
    from chaos.testcases import test_concurrent_operation, test_single_request_operation

    module = test_single_request_operation if workload == "single_request" else test_concurrent_operation
    for name in vars(module):
        if name.endswith("Checker") and name != "StructArrayTextMatchChecker":
            monkeypatch.setattr(module, name, Mock())
    suite = module.TestOperations()
    suite.enable_import = False
    suite.init_health_checkers()
    checker = suite.health_checkers[checker_mod.Op.struct_array_text_match]
    assert checker.supported
    client = struct_text_client
    client.drop_collection.assert_not_called()
    assert len(client.insert.call_args.kwargs["data"]) == 6
    client.flush.assert_called_once()
    client.query.side_effect = [
        [{"pk": 1}, {"pk": 2}, {"pk": 3}],
        [{"pk": 1}],
        [{"pk": 1}, {"pk": 3}],
        [{"pk": 4}],
        [{"pk": 3, "offset": 1}, {"pk": 1, "offset": 0}],
    ]
    client.search.return_value = [[{"entity": {"pk": 1}}, {"entity": {"pk": 3}}]]
    for _ in range(6):
        result, ok = checker.run_task()
        assert ok, result
    assert len({call.kwargs["filter"] for call in client.query.call_args_list}) == 5
    client.search.assert_called_once()
    assert checker._succ == 6 and checker._fail == 0


@pytest.mark.parametrize("version", ["v2.6.11", "3.0.7"])
def test_struct_array_text_match_legacy_missing_marker(struct_text_client, version):
    struct_text_client.describe_collection.return_value["fields"][0]["struct_fields"][0]["params"].clear()
    struct_text_client.get_server_version.return_value = version
    checker = checker_mod.StructArrayTextMatchChecker()
    assert not checker.supported
    struct_text_client.drop_collection.assert_called_once()
    struct_text_client.insert.assert_not_called()


@pytest.mark.parametrize("version", ["3.0.8", "3.0.0-beta", "3.1.0", "2.6.11-dev", ""])
def test_struct_array_text_match_missing_marker_fails_closed(struct_text_client, version):
    struct_text_client.describe_collection.return_value["fields"][0]["struct_fields"][0]["params"].clear()
    struct_text_client.get_server_version.return_value = version
    with pytest.raises(RuntimeError, match="__array_text_match__ absent"):
        checker_mod.StructArrayTextMatchChecker()


def test_struct_array_text_match_setup_error_propagates(struct_text_client):
    struct_text_client.get_server_version.return_value = "2.6.11"
    struct_text_client.create_collection.side_effect = RuntimeError("enable_match: service not supported")
    with pytest.raises(RuntimeError, match="enable_match: service not supported"):
        checker_mod.StructArrayTextMatchChecker()


@pytest.mark.parametrize("extra", [[{"pk": 3, "offset": 0}], [{"pk": 3}], [{"pk": 3, "offset": 1}] * 2])
def test_struct_array_text_match_bad_element_hits_fail(struct_text_client, extra):
    checker = checker_mod.StructArrayTextMatchChecker()
    checker._op_idx = 4
    struct_text_client.query.return_value = [{"pk": 1, "offset": 0}, *extra]
    _, ok = checker.run_task()
    assert not ok
    assert checker._fail == 1
