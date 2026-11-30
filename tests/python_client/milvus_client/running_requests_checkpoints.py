"""Read the file-gate protocol from an explicitly provisioned checkpoint image."""

import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from os import environ
from time import monotonic, sleep

import pytest


@dataclass(frozen=True)
class CheckpointPod:
    namespace: str
    pod: str
    container: str

    def run(self, *args, check=True, input_text=None):
        stdin = ["-i"] if input_text is not None else []
        return subprocess.run(
            ["kubectl", "-n", self.namespace, "exec", *stdin, self.pod, "-c", self.container, "--", *args],
            input=input_text,
            capture_output=True,
            text=True,
            timeout=10,
            check=check,
        )

    def logs(self):
        return subprocess.check_output(
            ["kubectl", "-n", self.namespace, "logs", self.pod, "-c", self.container, "--tail=10000"],
            text=True,
            timeout=10,
        )

    def wait_for_file(self, path, timeout=30):
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            result = self.run("cat", path, check=False)
            if result.returncode == 0 and result.stdout.strip():
                return result.stdout.strip()
            sleep(0.1)
        pytest.fail(f"Checkpoint did not publish {path}")

    @contextmanager
    def arm(self, gate, *, cleanup=()):
        self.run("touch", f"{gate}.armed")
        try:
            yield
        finally:
            self.run("rm", "-f", f"{gate}.armed", *(f"{gate}.{suffix}" for suffix in cleanup))


def checkpoint_pod(component):
    namespace = environ.get("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE")
    pod = environ.get(f"MILVUS_RUNNING_REQUEST_CHECKPOINT_{component.upper()}_POD")
    if not namespace or not pod:
        pytest.skip(f"Requires an isolated checkpoint image and configured {component} Pod")
    return CheckpointPod(namespace, pod, component)
