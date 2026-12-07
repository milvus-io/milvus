import os
import sys

import pytest

CHAOS_SIGNAL_FILE_ENV = "CHAOS_SIGNAL_FILE"
CHAOS_WAIT_SIGNAL_TIMEOUT_ENV = "CHAOS_WAIT_SIGNAL_TIMEOUT"


def pytest_addoption(parser):
    parser.addoption("--chaos_type", action="store", default="pod_kill", help="chaos_type")
    parser.addoption("--role_type", action="store", default="activated", help="role_type")
    parser.addoption("--target_component", action="store", default="querynode", help="target_component")
    parser.addoption("--target_pod", action="store", default="etcd_leader", help="target_pod")
    parser.addoption("--target_scope", action="store", default="all", help="target_scope")
    parser.addoption("--target_number", action="store", default="1", help="target_number")
    parser.addoption("--chaos_duration", action="store", default="7m", help="chaos_duration")
    parser.addoption("--chaos_interval", action="store", default="2m", help="chaos_interval")
    parser.addoption(
        "--wait_signal",
        type=str.lower,
        choices=("true", "false"),
        default="true",
        help="Wait for workload readiness before fault injection",
    )
    parser.addoption(
        "--signal_file",
        action="store",
        default=None,
        help="Per-run chaos readiness signal file path (overrides CHAOS_SIGNAL_FILE)",
    )
    parser.addoption(
        "--wait_signal_timeout",
        action="store",
        default=None,
        help="Timeout for workload readiness before fault injection (e.g. '45m', '1h30m', or seconds)",
    )
    parser.addoption("--enable_import", action="store", type=bool, default=False, help="enable_import")
    parser.addoption(
        "--target_rgs",
        action="store",
        default="",
        help="comma-separated resource group names to target for chaos (e.g. rg1,rg2)",
    )
    parser.addoption(
        "--chaos_mode",
        action="store",
        default="one",
        help="chaos mode: 'one' (random single pod) or 'all' (all matching pods)",
    )
    parser.addoption(
        "--target_components",
        action="store",
        default="querynode,streamingnode",
        help="comma-separated components to inject chaos (e.g. querynode,streamingnode)",
    )
    parser.addoption(
        "--chaos_template",
        action="store",
        default="",
        help="path to external ChaosMesh YAML template (overrides built-in config)",
    )
    parser.addoption("--collection_num", action="store", default="1", help="collection_num")
    parser.addoption("--search_timeout", action="store", type=float, default=None, help="search API timeout in seconds")
    parser.addoption("--query_timeout", action="store", type=float, default=None, help="query API timeout in seconds")


@pytest.fixture(scope="session", autouse=True)
def configure_client_timeouts(request):
    import chaos.checker as checker

    search_timeout = request.config.getoption("--search_timeout")
    query_timeout = request.config.getoption("--query_timeout")

    if search_timeout is not None:
        checker.search_timeout = search_timeout
    if query_timeout is not None:
        checker.query_timeout = query_timeout


@pytest.fixture(scope="session", autouse=True)
def configure_chaos_signal(request):
    configured_signal_file = request.config.getoption("--signal_file")
    if not configured_signal_file:
        yield
        return

    previous = os.environ.get(CHAOS_SIGNAL_FILE_ENV)
    os.environ[CHAOS_SIGNAL_FILE_ENV] = configured_signal_file
    updated_instances = []
    for mod_name in ("chaos.checker", "checker"):
        mod = sys.modules.get(mod_name)
        if mod is not None and hasattr(mod, "Singleton") and hasattr(mod, "EventRecords"):
            inst = mod.Singleton.instances.get(mod.EventRecords)
            if inst is not None:
                updated_instances.append((inst, inst.file_name))
                inst.file_name = configured_signal_file
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(CHAOS_SIGNAL_FILE_ENV, None)
        else:
            os.environ[CHAOS_SIGNAL_FILE_ENV] = previous
        for inst, prev_path in updated_instances:
            inst.file_name = prev_path


@pytest.fixture
def chaos_type(request):
    return request.config.getoption("--chaos_type")


@pytest.fixture
def role_type(request):
    return request.config.getoption("--role_type")


@pytest.fixture
def target_component(request):
    return request.config.getoption("--target_component")


@pytest.fixture
def target_pod(request):
    return request.config.getoption("--target_pod")


@pytest.fixture
def target_scope(request):
    return request.config.getoption("--target_scope")


@pytest.fixture
def target_number(request):
    return request.config.getoption("--target_number")


@pytest.fixture
def collection_num(request):
    return request.config.getoption("--collection_num")


@pytest.fixture
def chaos_duration(request):
    return request.config.getoption("--chaos_duration")


@pytest.fixture
def chaos_interval(request):
    return request.config.getoption("--chaos_interval")


@pytest.fixture
def wait_signal(request):
    return request.config.getoption("--wait_signal") == "true"


@pytest.fixture
def signal_file(request):
    return request.config.getoption("--signal_file") or os.environ.get(CHAOS_SIGNAL_FILE_ENV)


@pytest.fixture
def wait_signal_timeout(request):
    return request.config.getoption("--wait_signal_timeout") or os.environ.get(CHAOS_WAIT_SIGNAL_TIMEOUT_ENV)


@pytest.fixture
def enable_import(request):
    return request.config.getoption("--enable_import")


@pytest.fixture
def target_rgs(request):
    return request.config.getoption("--target_rgs")


@pytest.fixture
def chaos_mode(request):
    return request.config.getoption("--chaos_mode")


@pytest.fixture
def target_components(request):
    return request.config.getoption("--target_components")


@pytest.fixture
def chaos_template(request):
    return request.config.getoption("--chaos_template")
