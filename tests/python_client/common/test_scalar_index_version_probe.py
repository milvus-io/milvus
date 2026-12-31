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

from pathlib import Path
from unittest.mock import Mock, call

import pymilvus
import pytest
from common import milvus_sys

pytest_plugins = ["pytester"]


@pytest.mark.parametrize("failure", ["connect", "metrics"])
def test_scalar_index_version_retries_failed_probe_and_reuses_success(pytester, monkeypatch, failure):
    # Run the real marker and session fixture in an isolated pytest session.
    pytester.makeconftest((Path(__file__).parents[1] / "conftest.py").read_text())
    first, second = Mock(), Mock()
    timeout = TimeoutError("first probe timed out")
    create_client = Mock(side_effect=[timeout if failure == "connect" else first, second])
    monkeypatch.setattr(pymilvus, "MilvusClient", create_client)
    server = Mock(resolved_scalar_index_version=4)
    read_metrics = Mock(side_effect=[timeout, server] if failure == "metrics" else [server])
    monkeypatch.setattr(milvus_sys, "MilvusSys", read_metrics)
    pytester.makepyfile(
        """
        import pytest

        @pytest.fixture(scope="session")
        def initialize_env():
            # Keep the outer session's client configuration and logs intact.
            pass

        @pytest.mark.requires_scalar_index_version(4)
        def test_supported():
            pass

        @pytest.mark.requires_scalar_index_version(5)
        def test_unsupported():
            pytest.fail("unsupported version should be skipped")
        """
    )

    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    result = pytester.runpytest_inprocess(
        "-p",
        "pytest_rerunfailures",
        "-p",
        "no:plugin.log_filter",
        "--reruns=1",
        "--uri=https://127.0.0.1:19530",
        "--secure=True",
    )
    result.assert_outcomes(passed=1, skipped=1)
    assert result.parseoutcomes()["rerun"] == 1
    assert create_client.call_count == 2
    assert create_client.call_args.kwargs["secure"] is True
    clients = [first, second] if failure == "metrics" else [second]
    assert read_metrics.call_args_list == [call(client=client) for client in clients]
    for client in clients:
        client.close.assert_called_once_with()
