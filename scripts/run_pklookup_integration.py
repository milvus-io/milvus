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

"""Select a PK lookup tier and validate gotestsum events against the independent case list."""

import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "tests/integration/pklookup/testdata/required_cases.v1.txt"
TIERS = {
    "basic": ("Basic",),
    "related": ("Basic", "Read", "Pipeline", "Recovery"),
    "full": (),
}
RELATED = (
    "internal/util/pklookupfixture/",
    "pkg/util/indexparams/pk_lookup",
    "pkg/storagev2/manifest",
    "internal/storagev2/packed/ffi_index",
    "internal/storagev2/packed/stat_entry_builders.go",
    "internal/metastore/datacoord_segment_model.go",
    "internal/metastore/model/segment_index_summary",
    "internal/util/segmentutil/query_view_index",
    "internal/core/src/index/contracts/query/IPkLookupReader",
    "internal/core/src/index/scalar/sort/",
    "internal/core/src/index/Meta.h",
    "internal/core/src/segcore/Utils.cpp",
    "internal/core/src/segcore/ChunkedSegmentSealedImpl",
    "internal/core/src/segcore/SegmentGrowingImpl",
    "internal/core/src/segcore/InsertRecord.h",
    "internal/core/src/segcore/storagev2translator/SystemIndexTranslator",
    "internal/core/src/segcore/indexing/FieldIndexCapability",
    "internal/core/src/query/ExecPlanNodeVisitor",
    "internal/datacoord/server.go",
    "internal/datacoord/index/",
    "internal/datacoord/index_service",
    "internal/datacoord/segment_change_inspector",
    "internal/datacoord/stats/",
    "internal/datacoord/meta/helpers.go",
    "internal/datacoord/meta/index_artifact_reader",
    "internal/datacoord/meta/manifest_index",
    "internal/datacoord/meta/dataview_compaction",
    "internal/datacoord/meta/segment_readiness",
    "internal/datacoord/meta/segment_manifest_commit",
    "internal/datacoord/meta/pk_lookup",
    "internal/datacoord/compaction/task/mix",
    "internal/datacoord/compaction/policy/",
    "internal/compaction/merge_sort",
    "internal/datanode/compactor/compactor_common",
    "internal/datanode/index/",
    "internal/datanode/util/field_index.go",
    "internal/datanode/index_services",
    "internal/datanode/services.go",
    "tests/integration/failpoint/",
    "internal/querynodev2/qnview/",
    "internal/querynodev2/qvresource/qv_physical_segment_loader.go",
    "internal/querynodev2/qvresource/qv_physical_load_plan.go",
    "internal/querynodev2/segmentload/",
    "internal/querynodev2/segments/native_load.go",
    "tests/integration/pklookup/",
    "tests/scripts/test_pklookup_integration.py",
    ".github/workflows/pk-lookup-nightly.yml",
    "scripts/run_pklookup_integration.py",
    "scripts/build_failpoint_fixture.sh",
)


def select_tier(paths):
    return "related" if any(path.startswith(RELATED) for path in paths) else "basic"


def auto_tier():
    # No fetch in builders. Use the whole PR when a base ref is available.
    base = os.getenv("PULL_BASE_SHA")
    if not base and os.getenv("MCI_RUNNER_SOURCE") == "jenkins-shared-library":
        # CILoop removes its temporary target ref after persisting the merge base.
        try:
            base = (ROOT / ".ciloop_base_commit").read_text().strip()
        except (OSError, UnicodeError):
            return "related"
        if not re.fullmatch("[a-fA-F0-9]{40}", base):
            return "related"
    base = base or "origin/" + os.getenv("GITHUB_BASE_REF", "master")
    try:
        diff = subprocess.check_output(
            [
                "git",
                "diff",
                "--no-renames",
                "--name-only",
                "-z",
                f"{base}...HEAD",
                "--",
            ],
            cwd=ROOT,
            text=True,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.CalledProcessError):
        # A PR-only ref or source archive cannot prove a change is unrelated.
        print("PK lookup: base diff unavailable, selecting related", file=sys.stderr)
        return "related"
    return select_tier(diff.split("\0"))


def required_cases(names, tier):
    suites = tuple("TestPKLookup" + name + "/" for name in TIERS[tier])
    required = [name for name in names if not suites or name.startswith(suites)]
    if not required or len(set(required)) != len(required):
        raise ValueError("empty or duplicate required PK lookup cases")
    expected = set()
    for name in required:
        parts = name.split("/")
        expected.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
    return required, expected


def check_events(lines, names, tier):
    required, expected = required_cases(names, tier)
    events = {"run": Counter(), "pass": Counter()}
    for line in lines:
        event = json.loads(line)
        name, action = event.get("Test"), event["Action"]
        if not name:
            continue
        if action in ("skip", "fail"):
            raise ValueError(f"{action} {name}")
        if action in events:
            events[action][name] += 1
    for action, observed in events.items():
        missing = sorted(expected - observed.keys())
        extra = sorted(observed.keys() - expected)
        duplicates = sorted(k for k, n in observed.items() if n > 1)
        if missing or extra or duplicates:
            raise ValueError(
                f"{tier} {action} mismatch {missing=} {extra=} {duplicates=}"
            )
    print(f"Verified {len(required)} PK lookup leaves in {tier}")


def validate_groups(suites, pattern):
    # CILoop copies the complete discovery map to every shard. A missing
    # top-level test would otherwise disappear from every -run filter.
    package = "github.com/milvus-io/milvus/tests/integration/pklookup"
    groups = json.loads((ROOT / ".ciloop-test-groups.json").read_text())
    tests = []
    filters = set()
    for task, group in groups.items():
        if task.partition("#")[0] != package:
            continue
        if group["package"] != package or not group["tests"]:
            raise ValueError(f"invalid PK lookup group {task}")
        tests.extend(group["tests"])
        filters.add("^(" + "|".join(map(re.escape, group["tests"])) + ")$")
    if Counter(tests) != Counter(suites):
        raise ValueError(f"PK lookup discovery mismatch: {tests=} {suites=}")
    if pattern not in filters:
        raise ValueError(f"unknown PK lookup group filter {pattern}")


def main(gotestsum, tier, pattern=""):
    if tier == "auto":
        tier = auto_tier()
    if gotestsum == "--plan":
        # Direct package runners do not expose the gotestsum JSON file.
        names = INVENTORY.read_text().splitlines()
        _, expected = required_cases(names, tier)
        suites = {name.split("/")[0] for name in names}
        if pattern:
            validate_groups(suites, pattern)
        excluded = suites - expected
        print(
            json.dumps(
                {"tier": tier, "cases": sorted(expected), "excluded": sorted(excluded)}
            )
        )
        return
    print(f"PK lookup integration tier: {tier}", flush=True)
    suites = TIERS[tier]
    pattern = "^TestPKLookup(" + "|".join(suites) + ")$" if suites else "."
    with tempfile.TemporaryDirectory() as temp:
        report = Path(temp) / "events.jsonl"
        subprocess.run(
            [
                "bash",
                "scripts/run_intergration_test.sh",
                "--package",
                "./pklookup",
                str(Path(gotestsum).resolve()),
                "--jsonfile",
                str(report),
                "--",
                "-run",
                pattern,
            ],
            cwd=ROOT,
            check=True,
        )
        with report.open() as lines:
            check_events(lines, INVENTORY.read_text().splitlines(), tier)


if __name__ == "__main__":
    main(*sys.argv[1:])
