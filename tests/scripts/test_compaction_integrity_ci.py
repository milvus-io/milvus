"""Server-independent regression checks for the dedicated integrity CI boundary."""

import ast
import importlib.util
import json
import logging
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
MARKER = "compaction_data_integrity_serial"
NODEID = "test_example.py::TestExample::test_data"
FIXED_TIME = datetime(2026, 9, 15, 0, 0, 0)


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_TIME


@pytest.fixture
def log_plugin(monkeypatch):
    path = ROOT / "tests/python_client/plugin/log_filter.py"
    spec = importlib.util.spec_from_file_location("integrity_log_filter_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "datetime", FixedDatetime)
    return module


def make_item(marked=False, opt_in=False, worker=False):
    config = SimpleNamespace(getoption=lambda name: opt_in)
    if worker:
        config.workerinput = {}
    return SimpleNamespace(
        nodeid=NODEID,
        config=config,
        get_closest_marker=lambda name: object() if marked and name == MARKER else None,
        iter_markers=lambda name: iter(()),
    )


def finish_test(handler, item, outcome="passed", audit_record=False):
    handler.start_test(item)
    for message, retained in [("ordinary log", False), ("audit log", audit_record)]:
        record = logging.LogRecord("ci_test", logging.INFO, "test_example.py", 7, message, (), None)
        record.created = FIXED_TIME.timestamp()
        if retained:
            record.persist_on_pass = True
        handler.emit(record)
    report = SimpleNamespace(
        passed=outcome in {"passed", "xpass"},
        failed=outcome == "failed",
        skipped=outcome in {"skipped", "xfail"},
        duration=1.25,
        longrepr=("test_example.py", 7, "reason"),
    )
    if outcome in {"xfail", "xpass"}:
        report.wasxfail = "expected reason"
    handler.end_test(item, report)


@pytest.mark.parametrize("worker_merge", [False, True])
@pytest.mark.parametrize("marked,audit_record", [(False, False), (False, True), (True, False), (True, True)])
def test_pass_report_retains_audit_only_for_marked_workloads(log_plugin, tmp_path, marked, audit_record, worker_merge):
    config = SimpleNamespace(log_path=str(tmp_path))
    handler = log_plugin.ConditionalLogHandler(config)
    finish_test(handler, make_item(marked=marked), audit_record=audit_record)
    if worker_merge:
        handler._save_worker_data(tmp_path / ".worker_gw0_data.json")
        handler = log_plugin.ConditionalLogHandler(config)
        handler._merge_worker_data()
    handler.generate_report()
    result = json.loads(Path(handler.report_json).read_text())
    expected = {
        "id": NODEID,
        "file": "test_example.py",
        "class": "TestExample",
        "function": "test_data",
        "duration": 1.25,
        "timestamp": FIXED_TIME.isoformat(),
    }
    if marked and audit_record:
        expected["logs"] = {
            "debug": [],
            "info": [
                {
                    "message": "audit log",
                    "timestamp": FIXED_TIME.isoformat(),
                    "location": "test_example.py:7",
                    "logger": "ci_test",
                }
            ],
            "warning": [],
            "error": [],
            "critical": [],
        }
    assert result["tests"]["passed"] == [expected]
    # The existing HTML success section still contains only test metadata.
    html = Path(handler.report_html).read_text()
    assert NODEID in html
    assert "ordinary log" not in html
    assert "audit log" not in html


@pytest.mark.parametrize("outcome", ["passed", "failed", "skipped", "xfail", "xpass"])
def test_unmarked_outcomes_ignore_audit_opt_in(log_plugin, tmp_path, outcome):
    artifacts = []
    for audit_record in [False, True]:
        handler = log_plugin.ConditionalLogHandler(SimpleNamespace(log_path=str(tmp_path)))
        finish_test(handler, make_item(), outcome=outcome, audit_record=audit_record)
        handler._save_worker_data(tmp_path / "worker.json")
        handler.generate_report()
        artifacts.append(
            tuple((tmp_path / name).read_bytes() for name in ["worker.json", "test_report.json", "test_report.html"])
        )
        entry = json.loads(Path(handler.report_json).read_text())["tests"][outcome][0]
        if outcome in {"failed", "xpass"}:
            assert [record["message"] for record in entry["logs"]["info"]] == ["ordinary log", "audit log"]
        else:
            assert "logs" not in entry
    assert artifacts[0] == artifacts[1]


@pytest.mark.parametrize(
    "marked,opt_in,worker,exception",
    [
        (False, False, False, None),
        (False, True, True, None),
        (True, False, False, pytest.skip.Exception),
        (True, False, True, pytest.skip.Exception),
        (True, True, True, pytest.fail.Exception),
        (True, True, False, None),
    ],
)
def test_execution_guard_is_scoped_to_integrity_workloads(marked, opt_in, worker, exception):
    # Load just the real hook, avoiding unrelated SDK and server fixtures.
    path = ROOT / "tests/python_client/conftest.py"
    tree = ast.parse(path.read_text())
    hook = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "pytest_runtest_setup")
    namespace = {"pytest": pytest}
    exec(compile(ast.Module(body=[hook], type_ignores=[]), str(path), "exec"), namespace)
    item = make_item(marked=marked, opt_in=opt_in, worker=worker)
    if exception is None:
        namespace["pytest_runtest_setup"](item)
    else:
        with pytest.raises(exception):
            namespace["pytest_runtest_setup"](item)


@pytest.mark.parametrize("exit_code", [0, 5, 7])
@pytest.mark.parametrize("custom_diagnostics", [False, True])
@pytest.mark.parametrize(
    "script,options,selection",
    [
        (
            "ci_compaction_integrity.sh",
            ["-p", "common.data_integrity_diagnostics", "--log-cli-level=INFO"],
            [
                "--tags",
                "L3",
                "--run-compaction-integrity-serial",
                "-m",
                MARKER,
                "milvus_client/test_milvus_client_data_integrity.py::TestMilvusClientCompactionDataIntegrity",
                "milvus_client/test_milvus_client_continuous_data_integrity.py::TestMilvusClientContinuousStreamingDataIntegrity",
            ],
        ),
        (
            "ci_compaction_integrity_unit.sh",
            [],
            [
                "--tags",
                "CompactionIntegrityUnit",
                "--",
                "testcases/test_compaction_waiter.py",
                "common/compaction_index_readiness_helper_tests.py",
                "milvus_client/compaction_integrity_helper_tests.py",
                "milvus_client/test_milvus_client_data_integrity.py",
                "milvus_client/test_milvus_client_continuous_data_integrity.py",
                "milvus_client/test_data_integrity_diagnostics_unit.py",
            ],
        ),
    ],
)
def test_dedicated_entry_preserves_arguments_and_exit_status(
    tmp_path, exit_code, custom_diagnostics, script, options, selection
):
    capture = tmp_path / "calls.jsonl"
    fake_pytest = tmp_path / "pytest"
    fake_pytest.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"with open({str(capture)!r}, 'a') as stream:\n"
        "    stream.write(json.dumps({'args': sys.argv[1:], 'cwd': os.getcwd(), "
        "'log_path': os.environ['CI_LOG_PATH'], "
        "'python_path': os.getenv('PYTHONPATH'), "
        "'diagnostics_path': os.getenv('DATA_INTEGRITY_DIAGNOSTICS_PATH')}) + '\\n')\n"
        f"sys.exit({exit_code})\n"
    )
    fake_pytest.chmod(0o755)
    caller_args = [
        "--uri",
        "http://custom-milvus:19530",
        "--etcd_host",
        "custom-etcd",
        "--etcd_root_path",
        "isolated-root",
        "--minio_bucket",
        "custom-bucket",
        "--collect-only",
        "-k",
        "storage_v2 or storage_v3",
        "-n",
        "6",
    ]
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", CI_LOG_PATH=str(tmp_path / "report"))
    env.pop("DATA_INTEGRITY_DIAGNOSTICS_PATH", None)
    env["PYTHONPATH"] = str(tmp_path / "caller-modules")
    if custom_diagnostics:
        env["DATA_INTEGRITY_DIAGNOSTICS_PATH"] = str(tmp_path / "custom-events.jsonl")
    result = subprocess.run(
        ["bash", str(ROOT / "tests/scripts" / script), *caller_args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == exit_code, result.stderr
    calls = [json.loads(line) for line in capture.read_text().splitlines()]
    assert calls == [
        {
            "args": [
                *caller_args,
                *options,
                "-n",
                "0",
                *selection,
            ],
            "cwd": str(ROOT / "tests/python_client"),
            "log_path": str(tmp_path / "report"),
            "python_path": (
                f"{ROOT / 'tests/python_client'}:{tmp_path / 'caller-modules'}"
                if options
                else str(tmp_path / "caller-modules")
            ),
            "diagnostics_path": (
                str(tmp_path / "custom-events.jsonl")
                if custom_diagnostics
                else str(tmp_path / "report/case-events.jsonl")
                if options
                else None
            ),
        }
    ]


def test_sdk_helpers_are_isolated_and_all_oracle_units_are_selectable():
    directory = ROOT / "tests/python_client/milvus_client"
    helper = directory / "compaction_integrity_helper_tests.py"
    assert helper.is_file()
    assert not (directory / "test_compaction_integrity_helper_tests.py").exists()
    assert not helper.match("test_*.py") and not helper.match("*_test.py")
    helper_tree = ast.parse(helper.read_text())
    marker = next(
        node.value
        for node in helper_tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "pytestmark" for target in node.targets)
    )
    assert ast.unparse(marker) == "pytest.mark.tags('CompactionIntegrityUnit')"
    tree = ast.parse((directory / "test_milvus_client_data_integrity.py").read_text())
    unit_functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name.startswith("test_")]
    assert unit_functions
    for node in unit_functions:
        assert any(
            ast.unparse(decorator) == "pytest.mark.tags('CompactionIntegrityUnit')" for decorator in node.decorator_list
        ), node.name


@pytest.mark.parametrize(
    "cluster,override,expected",
    [
        ("false", "", ""),
        ("true", "", "http://mdp-12-n-milvus-mixcoord.milvus-ci:9091"),
        ("true", "http://other:1234", "http://other:1234"),
    ],
)
def test_helm_mixcoord_endpoint(cluster, override, expected):
    env = dict(
        os.environ,
        MILVUS_CLUSTER_ENABLED=cluster,
        MILVUS_HELM_RELEASE_NAME="mdp-12-n\n",
        MILVUS_HELM_NAMESPACE="milvus-ci",
        MILVUS_MIXCOORD_MANAGEMENT_URI=override,
    )
    result = subprocess.run(
        [
            "bash",
            "-eu",
            "-c",
            'source "$1"; echo "$MILVUS_SERVICE_NAME"; echo "$MINIO_SERVICE_NAME"; printenv MILVUS_MIXCOORD_MANAGEMENT_URI',
            "bash",
            str(ROOT / "tests/scripts/ci-milvus-services.sh"),
        ],
        env=env,
        check=True,
        text=True,
        capture_output=True,
    )
    assert result.stdout.splitlines() == ["mdp-12-n-milvus.milvus-ci", "mdp-12-n-minio.milvus-ci", expected]


@pytest.mark.parametrize(
    "service,cluster,mix_port,override",
    [
        ("ClusterIP", True, "", False),
        ("ClusterIP", True, "broken", False),
        ("ClusterIP", True, "desktop", False),
        ("ClusterIP", True, "direct", False),
        ("NodePort", True, "32091", False),
        ("NodePort", True, "", False),
        ("NodePort", False, "", False),
        ("LoadBalancer", True, "32091", False),
        ("LoadBalancer", True, "", False),
        ("LoadBalancer", True, "", True),
        ("NodePort", True, "32091", True),
    ],
)
def test_kind_management_uris(tmp_path, service, cluster, mix_port, override):
    import yaml

    compose = yaml.safe_load((ROOT / "tests/docker/docker-compose.yml").read_text())
    environment = compose["services"]["pytest"]["environment"]
    assert environment["MILVUS_CLUSTER_ENABLED"] == "${MILVUS_CLUSTER_ENABLED:-false}"
    keys = ["MILVUS_MANAGEMENT_URI", "MILVUS_MIXCOORD_MANAGEMENT_URI", "MILVUS_EXPECTED_PK_POLICY"]
    for key in keys[:2]:
        assert environment[key] == "${" + key + ":-}"
    assert environment["MILVUS_EXPECTED_PK_POLICY"] == "${MILVUS_EXPECTED_PK_POLICY-either}"
    commands = {
        "uname": 'if [[ "$TEST_MIX_PORT" == desktop ]]; then echo Darwin; else echo Linux; fi',
        "kubectl": """case "$*" in
        *port-forward*)
            address=172.19.0.1
            if [[ "$TEST_MIX_PORT" == desktop ]]; then address=127.0.0.1; fi
            [[ "$*" == *"--address $address"* ]] || exit 1
            if [[ "$TEST_MIX_PORT" == broken && "$*" == *service/mixcoord* ]]; then exit 2; fi
            case "$*" in
                *service/mixcoord*:9091) port=48123 ;;
                *service/proxy*:9091) port=48124 ;;
                *service/proxy*:19530) port=48125 ;;
                *) exit 2 ;;
            esac
            echo "$$" >> "$TEST_PIDS"
            echo "Forwarding from $address:$port -> ${!#}"
            exec sleep 30 ;;
        *mixcoord*metadata.name*) echo mixcoord ;;
        *metadata.name*) echo proxy ;;
        *mixcoord*clusterIP*) echo 10.0.0.5 ;;
        *clusterIP*) echo 10.0.0.4 ;;
        *spec.type*) echo "$TEST_SERVICE" ;;
        *loadBalancer*) echo 10.0.0.3 ;;
        *addresses*) echo 10.0.0.2 ;;
        *mixcoord*9091*) if [[ "$TEST_MIX_PORT" == 32091 ]]; then echo "$TEST_MIX_PORT"; fi ;;
        *ports*0*.port*) echo 19530 ;;
        *9091*) echo 31091 ;;
        *nodePort*) echo 31530 ;;
        *) exit 1 ;;
        esac""",
        "docker": """if [[ "$1 $2" == "network inspect" ]]; then echo 172.19.0.1;exit;fi
        echo "$MILVUS_SERVICE_IP $MILVUS_SERVICE_PORT $MILVUS_MANAGEMENT_URI $MILVUS_MIXCOORD_MANAGEMENT_URI $MILVUS_EXPECTED_PK_POLICY" """,
    }
    for name, script in commands.items():
        command = tmp_path / name
        command.write_text("#!/bin/bash\n" + script)
        command.chmod(0o755)
    env = dict(
        os.environ,
        PATH=f"{tmp_path}:{os.environ['PATH']}",
        TEST_ENV="kind",
        TEST_SERVICE=service,
        TEST_MIX_PORT="" if mix_port == "direct" else mix_port,
        TEST_PIDS=str(tmp_path / "pids"),
        DISABLE_KIND="1" if mix_port == "direct" else "",
        MANUAL="false",
        MILVUS_CLUSTER_ENABLED=str(cluster).lower(),
    )
    env.update(dict.fromkeys(keys, ""))
    env["MILVUS_EXPECTED_PK_POLICY"] = "pk_indexed"
    if override:
        env.update(MILVUS_MANAGEMENT_URI="http://proxy:9091", MILVUS_MIXCOORD_MANAGEMENT_URI="http://mix:9091")
    result = subprocess.run(
        ["bash", ROOT / "tests/scripts/e2e.sh"], env=env, check=False, capture_output=True, text=True, timeout=20
    )
    pids = tmp_path / "pids"
    assert pids.exists() == (cluster and mix_port not in ("direct", "32091") and not override)
    if pids.exists():
        for pid in pids.read_text().splitlines():
            with pytest.raises(ProcessLookupError):
                os.kill(int(pid), 0)
    if mix_port == "broken":
        assert result.returncode != 0
        assert "Failed to forward mixcoord:9091" in result.stderr
        assert "docker compose run" not in result.stderr
        return
    assert result.returncode == 0, result.stderr
    host, port, proxy = "10.0.0.3", "19530", ""
    mix = f"http://10.0.0.2:{mix_port}" if mix_port else ""
    if service == "NodePort":
        host, port, proxy = "10.0.0.2", "31530", "http://10.0.0.2:31091"
    if mix_port == "direct":
        host, mix = "10.0.0.4", "http://10.0.0.5:9091"
    elif mix_port == "desktop":
        host, port = "host.docker.internal", "48125"
        proxy, mix = f"http://{host}:48124", f"http://{host}:48123"
    elif cluster and not mix_port:
        mix = "http://172.19.0.1:48123"
        if service == "ClusterIP":
            host, port, proxy = "172.19.0.1", "48125", "http://172.19.0.1:48124"
    if override:
        proxy, mix = "http://proxy:9091", "http://mix:9091"
    assert f"{host} {port} {proxy} {mix} pk_indexed" in result.stdout


@pytest.mark.parametrize(
    "image,policy,override,ready,expected",
    [
        ("3.0-20261223-abcdef12", None, "", 0, ["sorted", ""]),
        ("v3.0.8", None, "", 0, ["sorted", ""]),
        ("3.0.0-beta", None, "", 1, ["either", "http://10.0.0.1:9091"]),
        ("3.0-unknown", None, "", 1, ["either", "http://10.0.0.1:9091"]),
        ("master-20261223-abcdef12", None, "", 1, ["either", "http://10.0.0.1:9091"]),
        ("master", "", "", 1, "Invalid MILVUS_EXPECTED_PK_POLICY"),
        ("master", "pk_indexed ", "", 1, "Invalid MILVUS_EXPECTED_PK_POLICY"),
        ("master", "none", "", 0, ["none", ""]),
        ("master", "sorted", "", 0, ["sorted", ""]),
        ("3.0", "either", "", 1, ["either", "http://10.0.0.1:9091"]),
        ("3.0", "pk_indexed", "http://coord:9091", 0, ["pk_indexed", "http://coord:9091"]),
        ("master", "either", "", 0, None),
        ("master", "pk_indexed", "", 2, None),
    ],
)
def test_operator_pk_readiness(tmp_path, image, policy, override, ready, expected):
    pytest_stub = tmp_path / "pytest"
    pytest_stub.write_text(
        f"#!{sys.executable}\nimport os, json\n"
        "print(json.dumps([os.getenv('MILVUS_EXPECTED_PK_POLICY'), os.getenv('MILVUS_MIXCOORD_MANAGEMENT_URI')]))\n"
    )
    pytest_stub.chmod(0o755)
    status = {"conditions": [{"type": "Ready", "status": "True"}], "podIP": "10.0.0.1"}
    pods = [{"status": status}] * ready + [
        {"metadata": {"deletionTimestamp": "now"}, "status": status},
        {"status": dict(status, conditions=[])},
    ]
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(
        f"#!{sys.executable}\nimport sys\n"
        "assert 'app.kubernetes.io/instance=foo,app.kubernetes.io/component=mixcoord' in sys.argv\n"
        "assert sys.argv[sys.argv.index('-n')+1]=='qa'\n"
        f"print({json.dumps({'items': pods})!r})\n"
    )
    kubectl.chmod(0o755)
    env = dict(
        os.environ,
        PATH=f"{tmp_path}:{os.environ['PATH']}",
        MILVUS_IMAGE=f"registry:5000/milvus:{image}",
        MILVUS_VERSION="3.0.0",
        MILVUS_NAMESPACE="qa",
        MILVUS_MIXCOORD_MANAGEMENT_URI=override,
    )
    env.pop("MILVUS_EXPECTED_PK_POLICY", None)
    if policy is not None:
        env["MILVUS_EXPECTED_PK_POLICY"] = policy
    result = subprocess.run(
        ["bash", ROOT / "tests/scripts/ci_compaction_integrity.sh", "--host", "foo-milvus.qa.svc.cluster.local"],
        env=env,
        text=True,
        capture_output=True,
    )
    if isinstance(expected, str):
        assert result.returncode and expected in result.stderr
    elif expected is None:
        assert result.returncode and "expected one ready MixCoord" in result.stderr
    else:
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == expected
