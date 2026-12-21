import pytest
import yaml


def pytest_addoption(parser):
    parser.addoption("--endpoint", action="store", default="http://127.0.0.1:19530", help="endpoint")
    parser.addoption("--token", action="store", default="root:Milvus", help="token")


@pytest.fixture
def endpoint(request):
    return request.config.getoption("--endpoint")


@pytest.fixture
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
