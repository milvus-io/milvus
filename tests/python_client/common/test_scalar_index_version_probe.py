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
from unittest.mock import Mock

from common import milvus_sys
from pymilvus import connections

pytest_plugins = ["pytester"]


def test_scalar_index_version_retries_failed_probe_and_reuses_success(pytester, monkeypatch):
    # Run the real marker and session fixture in an isolated pytest session.
    pytester.makeconftest((Path(__file__).parents[1] / "conftest.py").read_text())
    connect = Mock(side_effect=[TimeoutError("first connect timed out"), None])
    disconnect = Mock()
    monkeypatch.setattr(connections, "connect", connect)
    monkeypatch.setattr(connections, "disconnect", disconnect)
    server = Mock()
    server.return_value.resolved_scalar_index_version = 4
    monkeypatch.setattr(milvus_sys, "MilvusSys", server)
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
    result = pytester.runpytest_inprocess("-p", "pytest_rerunfailures", "-p", "no:plugin.log_filter", "--reruns", "1")
    result.assert_outcomes(passed=1, skipped=1)
    assert result.parseoutcomes()["rerun"] == 1
    assert connect.call_count == 2
    disconnect.assert_called_once_with("resolved_scalar_index_version_probe")
