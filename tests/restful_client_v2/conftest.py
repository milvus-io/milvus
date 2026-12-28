import errno

import pytest
import yaml


def _running_request_record_exists(record):
    # Retry a single local I/O fault without replaying any cleanup RPC.
    for attempt in range(2):
        try:
            record.stat()
            return True
        except FileNotFoundError:
            return False
        except OSError as error:
            if error.errno != errno.EIO or attempt:
                raise


def pytest_runtest_logreport(report):
    # xdist can stop consuming worker reports after the first failure.
    collection = getattr(report, "running_request_cleanup", None)
    if collection and report.failed and report.when == "setup" and getattr(report, "node", None) is not None:
        report.node.config._running_request_cleanup = collection


def pytest_sessionfinish(session):
    # Run after xdist shuts down workers but before pytest removes the
    # controller's basetemp under tmp_path_retention_policy=failed.
    config = session.config
    if not config.pluginmanager.hasplugin("dsession"):
        return
    try:
        directory = config._tmp_path_factory._basetemp
        if directory is None or not any(
            _running_request_record_exists(directory / name)
            for name in ("running-requests.json", "running-requests.failed", "running-requests.users")
        ):
            return
        from testcases.test_running_requests import reconcile_rest_workload

        failures = reconcile_rest_workload(directory, config)
    except Exception as error:
        failures = [type(error).__name__]
    if not failures:
        return
    if session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
    config.hook.pytest_collectreport(
        report=pytest.CollectReport(
            nodeid="REST running-request controller cleanup",
            outcome="failed",
            result=None,
            longrepr="\n".join(failures),
        )
    )
    # xdist teardown can finish after pytest has already serialized JUnit.
    if config.getoption("xmlpath", default=None):
        from _pytest.junitxml import xml_key

        xml = config.stash.get(xml_key, None)
        if xml is not None:
            xml.pytest_sessionfinish()


def pytest_addoption(parser):
    parser.addoption("--endpoint", action="store", default="http://127.0.0.1:19530", help="endpoint")
    parser.addoption("--token", action="store", default="root:Milvus", help="token")
    parser.addoption("--minio_host", action="store", default="127.0.0.1", help="minio host")
    parser.addoption("--bucket_name", action="store", default="milvus-bucket", help="minio bucket name")
    parser.addoption("--root_path", action="store", default="file", help="minio bucket root path")
    parser.addoption("--release_name", action="store", default="my-release", help="release name")
    parser.addoption("--secondary_endpoint", action="store", default=None, help="secondary Milvus endpoint")
    parser.addoption("--secondary_token", action="store", default="root:Milvus", help="secondary Milvus token")
    parser.addoption("--secondary_release_name", action="store", default=None, help="secondary Milvus release name")
    parser.addoption("--secondary_minio_host", action="store", default=None, help="secondary MinIO host")
    parser.addoption("--secondary_bucket_name", action="store", default=None, help="secondary MinIO bucket name")
    parser.addoption("--secondary_root_path", action="store", default="file", help="secondary MinIO root path")
    parser.addoption(
        "--source-cluster-id", "--source_cluster_id", action="store", default=None, help="CDC source cluster ID"
    )
    parser.addoption(
        "--target-cluster-id", "--target_cluster_id", action="store", default=None, help="CDC target cluster ID"
    )
    parser.addoption(
        "--pchannel-num", "--pchannel_num", action="store", default="16", help="CDC physical channel count"
    )
    # a tei endpoint for text embedding, default is http://text-embeddings-service.milvus-ci.svc.cluster.local:80 which is deployed in house
    parser.addoption(
        "--tei_endpoint",
        action="store",
        default="http://text-embeddings-service.milvus-ci.svc.cluster.local:80",
        help="tei endpoint",
    )
    parser.addoption(
        "--tei_reranker_endpoint",
        action="store",
        default="http://text-rerank-service.milvus-ci.svc.cluster.local:80",
        help="tei reranker endpoint",
    )


@pytest.fixture(scope="class")
def endpoint(request):
    return request.config.getoption("--endpoint")


@pytest.fixture(scope="class")
def token(request):
    return request.config.getoption("--token")


@pytest.fixture(scope="session")
def ensure_pymilvus_connection():
    """Reuse the default ORM connection within this pytest worker only."""
    from pymilvus import connections

    active = None

    def ensure(endpoint, token):
        nonlocal active
        if active == (endpoint, token) and connections.has_connection("default"):
            return
        if active is not None:
            connections.remove_connection("default")
            active = None
        connections.connect(alias="default", uri=endpoint, token=token)
        active = (endpoint, token)

    yield ensure

    if active is not None:
        connections.remove_connection("default")


@pytest.fixture
def minio_host(request):
    return request.config.getoption("--minio_host")


@pytest.fixture
def bucket_name(request):
    return request.config.getoption("--bucket_name")


@pytest.fixture
def root_path(request):
    return request.config.getoption("--root_path")


@pytest.fixture
def release_name(request):
    return request.config.getoption("--release_name")


@pytest.fixture
def secondary_endpoint(request):
    return request.config.getoption("--secondary_endpoint")


@pytest.fixture
def secondary_token(request):
    return request.config.getoption("--secondary_token")


@pytest.fixture
def secondary_release_name(request):
    return request.config.getoption("--secondary_release_name")


@pytest.fixture
def secondary_minio_host(request):
    return request.config.getoption("--secondary_minio_host")


@pytest.fixture
def secondary_bucket_name(request):
    return request.config.getoption("--secondary_bucket_name")


@pytest.fixture
def secondary_root_path(request):
    return request.config.getoption("--secondary_root_path")


@pytest.fixture
def source_cluster_id(request):
    return request.config.getoption("--source_cluster_id")


@pytest.fixture
def target_cluster_id(request):
    return request.config.getoption("--target_cluster_id")


@pytest.fixture
def pchannel_num(request):
    return int(request.config.getoption("--pchannel_num"))


@pytest.fixture
def tei_endpoint(request):
    return request.config.getoption("--tei_endpoint")


@pytest.fixture
def tei_reranker_endpoint(request):
    return request.config.getoption("--tei_reranker_endpoint")
