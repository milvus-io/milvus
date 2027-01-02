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

"""Check PyUDF dependency locks and the commands that consume them."""

import re
import unittest
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    from setuptools._vendor import tomli as tomllib

PYTHON_DIR = Path(__file__).resolve().parents[1]
ROOT = PYTHON_DIR.parents[4]
CODEGEN_EXTRA_PACKAGES = {"packaging", "setuptools", "wheel"}


class DependencyLockTests(unittest.TestCase):
    def parse_lock(self, filename: str) -> dict[str, set[str]]:
        locked: dict[str, set[str]] = {}
        for line in (PYTHON_DIR / filename).read_text().replace("\\\n", " ").splitlines():
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            pin, *hashes = line.split()
            self.assertRegex(pin, r"^[\w.-]+==[\w.+-]+$")
            self.assertNotIn(pin, locked, f"Duplicate pin {pin} in {filename}")
            self.assertTrue(hashes, pin)
            for digest in hashes:
                self.assertRegex(digest, r"^--hash=sha256:[0-9a-f]{64}$")
            locked[pin] = set(hashes)
        return locked

    def test_locked_dependencies(self):
        project = tomllib.loads((PYTHON_DIR / "pyproject.toml").read_text())["project"]
        runtime = set(project["dependencies"])
        codegen = set(project["optional-dependencies"]["codegen"])

        runtime_locked = self.parse_lock("requirements.lock")
        self.assertEqual(set(runtime_locked), runtime)

        codegen_locked = self.parse_lock("requirements-codegen.lock")
        self.assertTrue(
            (runtime | codegen).issubset(codegen_locked),
            f"Missing pins: {(runtime | codegen) - set(codegen_locked)}",
        )
        for pin, hashes in runtime_locked.items():
            self.assertEqual(codegen_locked[pin], hashes, f"Hash mismatch for {pin}")
        extra_names = {pin.split("==", 1)[0] for pin in set(codegen_locked) - (runtime | codegen)}
        self.assertEqual(extra_names, CODEGEN_EXTRA_PACKAGES)

    def assert_locked_installs(self, source, lock, wheel, *, require_force_reinstall=False):
        self.assertNotIn("COPY --from=uv", source)
        installs = re.findall(r"\bpip install\b[^;&\n]*", source.replace("\\\n", " "))
        self.assertEqual(len(installs), 2, installs)
        dependencies, local = installs
        for flag in ("--require-hashes", "--only-binary :all:", "--no-deps"):
            self.assertIn(flag, dependencies)
        if require_force_reinstall:
            self.assertIn("--force-reinstall", dependencies)
        self.assertRegex(dependencies, rf"-r \S*/{re.escape(lock)}\s*$")
        self.assertIn("--no-deps", local)
        self.assertIn(wheel, local)
        self.assertNotRegex(source, r"\b(setuptools|msgpack|urllib3)\b")

    def test_runtime_images(self):
        for image in (
            "ubuntu20.04",
            "ubuntu22.04",
            "rockylinux9",
            "amazonlinux2023",
            "gpu/ubuntu20.04",
            "gpu/ubuntu22.04",
        ):
            with self.subTest(image=image):
                dockerfile = (ROOT / "build/docker/milvus" / image / "Dockerfile").read_text()
                self.assertRegex(dockerfile, r"FROM ghcr\.io/astral-sh/uv:[\d.]+@sha256:[0-9a-f]{64} AS uv")
                self.assertEqual(dockerfile.count("--mount=from=uv,source=/uv,target=/usr/local/bin/uv"), 2)
                self.assert_locked_installs(dockerfile, "requirements.lock", "milvus_pyudf_runtime-*.whl")

    def test_make_install(self):
        target = (ROOT / "Makefile").read_text().split("\ninstall-pyudf-runtime-wheel:", 1)[1].split("\n\n", 1)[0]
        self.assert_locked_installs(target, "requirements.lock", '"$$1"', require_force_reinstall=True)
        self.assertIn("--force-reinstall", target)

    def test_ci_install(self):
        workflow = (ROOT / ".github/workflows/python-lint.yaml").read_text()
        codegen_step = workflow.split("Build and install PyUDF runtime wheel", 1)[1].split("\n      - name:", 1)[0]
        self.assert_locked_installs(
            codegen_step, "requirements-codegen.lock", "milvus_pyudf_runtime-*.whl", require_force_reinstall=True
        )
        runtime_step = workflow.split("Verify PyUDF runtime dependency lock", 1)[1].split("\n      - name:", 1)[0]
        self.assert_locked_installs(
            runtime_step, "requirements.lock", "milvus_pyudf_runtime-*.whl", require_force_reinstall=True
        )
