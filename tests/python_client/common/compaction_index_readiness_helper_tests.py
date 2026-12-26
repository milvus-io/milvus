"""Offline checks for the schema bump switch used by backup import."""

from unittest.mock import Mock

import pytest
from common import compaction_utils


@pytest.mark.parametrize(
    "raw, expected", [("true", True), ("false", False), ("1", True), ("0", False), ("T", True), ("F", False)]
)
def test_schema_bump_uses_mixcoord_setting(monkeypatch, raw, expected):
    key = "dataCoord.compaction.bumpSchemaVersion.enabled"
    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", "http://proxy:9091")
    monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", "http://mixcoord:9091")

    def get(url, **kwargs):
        response = Mock()
        if url == "http://proxy:9091/api/v1/_cluster/configs":
            response.json.return_value = {key.lower(): f"{str(not expected).lower()}[FileSource]"}
        else:
            assert url == "http://mixcoord:9091/management/config/get"
            assert kwargs["params"] == {"keys": key}
            response.json.return_value = {"configs": [{"key": key, "value": raw}]}
        return response

    monkeypatch.setattr(compaction_utils.requests, "get", get)
    assert compaction_utils.is_schema_bump_enabled() is expected


@pytest.mark.parametrize("raw", ["TrUe", "false "])
def test_schema_bump_rejects_malformed_bool(monkeypatch, raw):
    key = "dataCoord.compaction.bumpSchemaVersion.enabled"
    monkeypatch.setattr(compaction_utils, "_mixcoord_settings", Mock(return_value=[{"key": key, "value": raw}]))
    with pytest.raises(ValueError, match="invalid setting"):
        compaction_utils.is_schema_bump_enabled()


def test_only_backup_accepts_stable_unsorted_segments(monkeypatch):
    segment = Mock(segment_id=1, num_rows=2, state_name="Flushed", level_name="L1", is_sorted=False)
    sorted_segment = Mock(segment_id=2, num_rows=2, state_name="Flushed", level_name="L1", is_sorted=True)
    read = Mock(side_effect=[[segment], [segment], [sorted_segment], [sorted_segment]])
    monkeypatch.setattr(compaction_utils, "list_persistent_segments_once", read)
    wait = compaction_utils.wait_for_compaction_eligible_segments
    assert wait(None, "test", 1, poll_interval=0, expected_rows=2) == [sorted_segment]
    read.side_effect = [[segment], [segment]]
    assert wait(None, "test", 1, poll_interval=0, expected_rows=2, require_sorted=False) == [segment]
