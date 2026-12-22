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
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "tests/integration/pklookup/testdata/required_cases.v1.txt"
TIERS = {"basic": ("Basic",), "related": ("Basic", "Read", "Pipeline"), "full": ()}


def check_events(lines, names, tier):
    suites = tuple("TestPKLookup" + name + "/" for name in TIERS[tier])
    required = [name for name in names if not suites or name.startswith(suites)]
    if not required or len(set(required)) != len(required):
        raise ValueError("empty or duplicate required PK lookup cases")
    expected = set()
    for name in required:
        parts = name.split("/")
        expected.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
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


def main(gotestsum, tier):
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
