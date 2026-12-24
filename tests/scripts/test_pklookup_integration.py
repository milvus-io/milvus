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

"""Regression tests for PK lookup suite selection and gotestsum accounting."""

import json
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

runner = runpy.run_path(str(Path(__file__).resolve().parents[2] / "scripts/run_pklookup_integration.py"))


@pytest.mark.parametrize(
    "changes,tier",
    [
        ("internal/proxy/other.go", "basic"),
        ("other.go\0internal/datacoord/index/task.go", "related"),
        ("internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp", "related"),
        ("internal/core/src/segcore/storagev2translator/SystemIndexTranslator.cpp", "related"),
        ("internal/core/src/segcore/storagev2translator/SystemIndexTranslator.h", "related"),
        ("internal/core/src/segcore/InsertRecord.h", "related"),
        ("internal/datacoord/server.go", "related"),
        ("internal/datacoord/meta/helpers.go", "related"),
        ("internal/datanode/util/field_index.go", "related"),
        ("internal/storagev2/packed/stat_entry_builders.go", "related"),
        ("internal/metastore/datacoord_segment_model.go", "related"),
        ("internal/querynodev2/qvresource/qv_physical_segment_loader.go", "related"),
        ("internal/querynodev2/qvresource/qv_physical_load_plan.go", "related"),
        ("internal/querynodev2/segmentload/execute.go", "related"),
        ("internal/querynodev2/segmentload/scheduler/scheduler.go", "related"),
        ("internal/querynodev2/segments/native_load.go", "related"),
        ("internal/datanode/services.go", "related"),
        ("tests/integration/failpoint/fixture.go", "related"),
        ("tests/integration/pklookup/mode_test.go", "related"),
        ("pkg/util/indexparams/pk_lookup.go", "related"),
        ("internal/datacoord/meta/index_artifact_reader.go", "related"),
        ("internal/datacoord/meta/manifest_index.go", "related"),
        ("internal/metastore/model/segment_index_summary.go", "related"),
        ("pkg/storagev2/manifest.go", "related"),
        ("internal/storagev2/packed/ffi_index.go", "related"),
        ("internal/util/segmentutil/query_view_index.go", "related"),
    ],
)
def test_auto_tier(monkeypatch, changes, tier):
    monkeypatch.setenv("PULL_BASE_SHA", "abcdef")

    def diff(cmd, **kwargs):
        assert "abcdef...HEAD" in cmd and "--no-renames" in cmd
        return changes + "\0"

    monkeypatch.setattr(subprocess, "check_output", diff)
    assert runner["auto_tier"]() == tier


def test_no_base_does_not_reduce_coverage(monkeypatch):
    def missing(*args, **kwargs):
        raise subprocess.CalledProcessError(128, "git")

    monkeypatch.setattr(subprocess, "check_output", missing)
    assert runner["auto_tier"]() == "related"


@pytest.mark.parametrize("tier,count", [("basic", 17), ("related", 53), ("full", 57)])
def test_inventory(tier, count):
    names = runner["INVENTORY"].read_text().splitlines()
    suites = {"Basic"}
    if tier != "basic":
        suites.update({"Pipeline", "Read", "Recovery"})
    if tier == "full":
        suites.add("Restart")
    selected = [name for name in names if name.split("/")[0].removeprefix("TestPKLookup") in suites]
    assert len(selected) == count
    expected = {"/".join(n.split("/")[:i]) for n in selected for i in range(1, len(n.split("/")) + 1)}
    events = [json.dumps({"Test": n, "Action": action}) for n in sorted(expected) for action in ("run", "pass")]
    check = runner["check_events"]
    check(events, names, tier)
    for bad in [events[:-1], events + events[:1], events + [json.dumps({"Action": "skip", "Test": selected[0]})]]:
        with pytest.raises(ValueError):
            check(bad, names, tier)


@pytest.mark.parametrize("action", ["delete", "rename", "move", "unrelated"])
def test_ciloop_merge_base(tmp_path, monkeypatch, action):
    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
                *args,
            ],
            cwd=tmp_path,
            text=True,
        ).strip()

    git("init", "-q")
    path = tmp_path / "internal/core/src/segcore/InsertRecord.h"
    path.parent.mkdir(parents=True)
    path.write_text("int value;")
    git("add", ".")
    git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD")
    if action == "delete":
        path.unlink()
    elif action == "unrelated":
        (tmp_path / "README.md").write_text("docs")
    else:
        path.rename(path.with_name("OffsetMap.h") if action == "rename" else tmp_path / "moved.h")
    git("add", "-A")
    git("commit", "-qm", action)
    monkeypatch.setitem(runner["auto_tier"].__globals__, "ROOT", tmp_path)
    monkeypatch.delenv("PULL_BASE_SHA", raising=False)
    monkeypatch.setenv("MCI_RUNNER_SOURCE", "jenkins-shared-library")
    assert runner["auto_tier"]() == "related"
    marker = tmp_path / ".ciloop_base_commit"
    marker.write_text("invalid")
    assert runner["auto_tier"]() == "related"
    marker.write_text(base + "\n")
    assert runner["auto_tier"]() == ("basic" if action == "unrelated" else "related")


@pytest.mark.parametrize("tier", ["basic", "related", "full"])
def test_direct_runner_plan(tier):
    output = subprocess.check_output([sys.executable, runner["__file__"], "--plan", tier], text=True)
    plan = json.loads(output)
    assert plan["tier"] == tier
    suites = {name.split("/")[0] for name in runner["INVENTORY"].read_text().splitlines()}
    assert set(plan["excluded"]) == suites - set(plan["cases"])
    assert len(plan["excluded"]) == {"basic": 4, "related": 1, "full": 0}[tier]
    events = [json.dumps({"Test": n, "Action": a}) for n in plan["cases"] for a in ("run", "pass")]
    runner["check_events"](events, runner["INVENTORY"].read_text().splitlines(), tier)


def test_ciloop_group_discovery(tmp_path, monkeypatch):
    plan = runner["main"]
    monkeypatch.setitem(plan.__globals__, "ROOT", tmp_path)
    package = "github.com/milvus-io/milvus/tests/integration/pklookup"
    manifest = tmp_path / ".ciloop-test-groups.json"
    basic, restart = "TestPKLookupBasic", "TestPKLookupRestart"
    first = f"^({basic}|{restart})$"
    other = ["TestPKLookupRead", "TestPKLookupRecovery", "TestPKLookupPipeline"]

    def write(names):
        groups = {
            package + "#group-1": {"package": package, "tests": [basic, restart]},
            package + "#group-2": {"package": package, "tests": names},
            "other#group-1": {"package": "other", "tests": ["TestOther"]},
        }
        manifest.write_text(json.dumps(groups))

    with pytest.raises(FileNotFoundError):
        plan("--plan", "related", first)
    write(other)
    plan("--plan", "related", first)
    plan("--plan", "basic", "^(" + "|".join(other) + ")$")
    with pytest.raises(ValueError, match="group filter"):
        plan("--plan", "related", f"^({basic})$")
    for invalid in [other[:-1], other + [basic], other + ["TestUnexpected"]]:
        write(invalid)
        with pytest.raises(ValueError, match="discovery mismatch"):
            plan("--plan", "related", first)
