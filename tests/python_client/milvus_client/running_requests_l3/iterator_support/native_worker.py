"""Native Go transport for the original iterator RPC assertions."""

import json
import os
import queue
import subprocess
import threading
from uuid import uuid4

import pytest
from milvus_client.running_requests_l3.iterator_support.l1_support import TOPK as TOPK
from milvus_client.running_requests_l3.iterator_support.l1_support import (
    assert_search_baseline as assert_search_baseline,
)
from milvus_client.running_requests_l3.iterator_support.l1_support import check_record as check_record
from milvus_client.running_requests_l3.iterator_support.l1_support import deployment as deployment
from milvus_client.running_requests_l3.iterator_support.l1_support import search_collection as search_collection
from milvus_client.running_requests_l3.iterator_support.l1_support import shared_dataset as shared_dataset
from milvus_client.running_requests_l3.iterator_support.l1_support import workload as workload
from milvus_client.running_requests_l3.iterator_support.l1_support import workload_baseline as workload_baseline


class Native:
    def __init__(self, language, log):
        assert language == "go"
        executable = os.environ.get("MILVUS_RUNNING_REQUEST_GO_NATIVE")
        if not executable:
            pytest.skip("Build tests/go_client/compat/running_requests_native and set MILVUS_RUNNING_REQUEST_GO_NATIVE")
        cmd = [executable]
        self.language = language
        self.stderr = open(log, "w")
        self.process = subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.stderr, text=True, bufsize=1
        )
        self.replies = queue.Queue()

        def reader():
            for line in self.process.stdout:
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if isinstance(obj, dict) and "ok" in obj:
                    self.replies.put(obj)
            self.replies.put({"ok": False, "message": "native worker exited"})

        threading.Thread(target=reader, daemon=True).start()

    def call(self, op, client="b", **kwargs):
        payload = dict(Op=op, Client=client, **kwargs)
        self.process.stdin.write(json.dumps(payload) + "\n")
        self.process.stdin.flush()
        try:
            return self.replies.get(timeout=150)
        except queue.Empty:
            pytest.fail(f"{self.language} worker reply timeout ({op}); see native stderr")

    def ok(self, op, client="b", **kwargs):
        result = self.call(op, client, **kwargs)
        assert result["ok"], result
        return result

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=10)
        self.stderr.close()


def complete(native, result):
    assert result["ok"], result
    assert {n["node_id"] for n in result["nodes"]} == native.nodes, result
    assert all(n["answered"] and (not n["unimplemented"]) for n in result["nodes"]), result
    return result


def start(native, data, kind="Search", client="a"):
    call = uuid4().hex
    expr = f"id >= -{int(call[:7], 16)}"
    args = dict(data, Kind=kind, Call=call, Expr=expr)
    if kind == "Query":
        args["Limit"] = 16384
    native.ok("start", client, **args)
    return (call, expr)
