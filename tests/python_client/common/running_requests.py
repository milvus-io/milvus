"""Fixtures and checks for running-request E2E tests."""

import re
from collections import Counter
from contextlib import ExitStack, asynccontextmanager, contextmanager
from functools import cache, partial
from io import BytesIO
from math import isfinite
from threading import Lock
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import uuid4

import grpc
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from common.external_table_common import build_external_source, build_external_spec
from common.external_table_fixtures import minio_env as minio_env
from minio.error import S3Error
from pymilvus import DataType, Function, FunctionType, MilvusClient, MilvusException
from pymilvus.client.types import IndexState
from pymilvus.grpc_gen import common_pb2
from utils.util_log import test_log

DIM = 128
ROWS = 100_000
INDEXED_ROWS = 60_000
INDEXED_BM25_ROWS = 50_000
NQ = 12_288
TOPK = 10


_DATASET_FIXTURES = pytest.StashKey[dict]()


class CleanupFailures:
    """Keep unresolved names across fixture teardown and pytest reruns on one worker."""

    pending = set()
    before_item = pytest.StashKey[set]()

    @classmethod
    def register(cls, config):
        plugins = config.pluginmanager
        if not plugins.hasplugin("running-requests-cleanup"):
            plugins.register(cls(), "running-requests-cleanup")

    def pytest_sessionfinish(self, session):
        # A retry may fail before the function fixture can restore parent finalizers.
        # Config cleanup runs after xdist has sent the worker's final report.
        active = session.config.stash.get(_DATASET_FIXTURES, {})
        errors = []
        for fixture, owner in reversed(list(active.items())):
            try:
                fixture.finish(owner)
            except Exception as error:
                errors.append(f"{fixture.argname} teardown failed: {type(error).__name__}")
        if self.pending:
            errors.append(f"Unresolved resources after teardown: {sorted(self.pending)}")
            self.pending.clear()
        if not errors:
            return
        if session.exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED
        session.config.hook.pytest_collectreport(
            report=pytest.CollectReport(
                nodeid="Running-request resource cleanup",
                outcome="failed",
                result=None,
                longrepr="\n".join(errors),
            )
        )


def track_dataset_fixture(request):
    """Keep only live dataset fixtures, in setup order, on the current worker."""
    CleanupFailures.register(request.config)
    active = request.config.stash.setdefault(_DATASET_FIXTURES, {})
    fixture = request._fixturedef
    active[fixture] = request
    request.addfinalizer(lambda: active.pop(fixture, None))


def restore_dataset_finalizers(item):
    # pytest-rerunfailures 14 clears parent teardown stacks but keeps successful
    # fixture caches. Reattach pytest's own finish so it also invalidates the cache.
    chain = item.listchain()
    active = []
    stale = []
    for fixture, owner in list(item.config.stash.get(_DATASET_FIXTURES, {}).items()):
        # A dynamic getfixturevalue() can keep a failed setup cached across retries.
        if owner.node not in chain or (fixture.cached_result is not None and fixture.cached_result[2] is not None):
            stale.append((fixture, owner))
        else:
            active.append((fixture, owner))
    for fixture, owner in active:
        owner.node.addfinalizer(partial(fixture.finish, request=owner))
    for fixture, owner in stale:
        fixture.finish(owner)


class DatasetSetup:
    """Keep fixture cleanup armed until a failed build has been rolled back."""

    def __init__(self, addfinalizer):
        self.cleanup = None
        self.created = False
        addfinalizer(self.close)

    def close(self):
        if self.cleanup is not None:
            self.cleanup()
            self.cleanup = None


def cached_dataset(addfinalizer, build):
    """Reuse successful builds. Finish failed rollbacks before rebuilding the same key."""
    failed = {}
    recovery_attempts = Counter()

    @cache
    def prepare(key):
        if key in failed:
            # Share recovery across consumers and reruns. The fixture finalizer stays armed.
            if failed[key].cleanup is not None and recovery_attempts[key] >= 2:
                raise RuntimeError(f"Dataset rollback still unresolved for {key}")
            recovery_attempts[key] += 1
            failed[key].close()
            del failed[key]
            del recovery_attempts[key]
        setup = DatasetSetup(addfinalizer)
        try:
            return build(setup, key)
        except BaseException:
            # A timed-out Create may still commit. Leave its finalizer armed
            # instead of removing a Parquet file before the collection appears.
            if setup.created:
                try:
                    setup.close()
                except Exception:
                    test_log.warning("Dataset rollback raised for %s", key, exc_info=True)
            if setup.cleanup is not None:
                failed[key] = setup
            raise

    return prepare


def wait_for_created_resource(exists, *, resource, uncertain, timeout):
    """Recheck after the final wait only when Create was not acknowledged."""
    if not uncertain:
        return exists(timeout)
    deadline = monotonic() + timeout
    final_timeout = 0.5
    while True:
        remaining = deadline - monotonic()
        try:
            if exists(max(final_timeout, remaining)):
                return True
            final_timeout = 0.5
        except (MilvusException, grpc.RpcError, TimeoutError, ConnectionError) as error:
            if not _transient_cleanup_error(error, lookup=True):
                raise
            if remaining <= 0:
                raise RuntimeError(f"Create outcome unresolved for {resource}") from error
            # A stalled lookup can consume the entire visibility window.
            final_timeout = 5
        if remaining <= 0:
            raise RuntimeError(f"Create outcome unresolved for {resource}")
        sleep(min(0.5, max(0, deadline - monotonic())))


@contextmanager
def _report_cleanup_failure(original):
    """Report secondary failures without hiding the first failure or turning errors into skips."""
    try:
        yield
    except Exception as error:
        if isinstance(original, pytest.skip.Exception):
            raise
        if hasattr(original, "add_note"):
            original.add_note(f"Additional cleanup failure: {error!r}")
        test_log.warning("Additional running-request cleanup failure", exc_info=True)


@contextmanager
def cleanup_on_exit(cleanup):
    try:
        yield
    except BaseException as original:
        with _report_cleanup_failure(original):
            cleanup()
        raise
    else:
        cleanup()


@asynccontextmanager
async def close_client_on_exit(client):
    try:
        yield
    except BaseException as original:
        with _report_cleanup_failure(original):
            await client.close()
        raise
    else:
        await client.close()


def _transient_cleanup_error(error, *, lookup=False):
    if isinstance(error, MilvusException):
        if error.is_input_error:
            return False
        # PyMilvus wraps exhausted retries without the server flags. Its error
        # handler resets __cause__, but the original status remains in __context__.
        original = error.__context__
        if (
            isinstance(original, MilvusException)
            and original.code == error.code
            and isinstance(error.message, str)
            and "] Retry timeout: " in error.message
            and error.message.endswith(f", message={original.message}")
        ):
            error = original
            if error.is_input_error:
                return False
        # PyMilvus also uses code 1 for generic client errors.
        if error.code == 1:
            return error.compatible_code == common_pb2.NotReadyServe and error.retriable
        if error.code == 8:
            return _limiter_rejection(error)
        # Other retryable statuses apply only to the read-only visibility check.
        if lookup and error.retriable:
            return True
    code = getattr(error, "code", None)
    if callable(code):
        code = code()
    return isinstance(error, (TimeoutError, ConnectionError)) or code in (
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.UNAVAILABLE,
        2,
        10001,
    )


def _limiter_rejection(error):
    return (
        error.code == 8
        and error.compatible_code == common_pb2.RateLimit
        and error.retriable
        and not error.is_input_error
    )


def _create_rejected(app, method, name, error):
    """Only disarm cleanup when the failed Create left no resource to reconcile."""
    if isinstance(error, grpc.RpcError):
        return error.code() == grpc.StatusCode.PERMISSION_DENIED
    if isinstance(error, MilvusException):
        if method == "create_collection":
            if error.code == 102:
                # A coordinator retry can hit the quota before checking the original name.
                try:
                    return app.has_collection(name, timeout=10) is False
                except Exception:
                    # Preserve the Create error and leave ownership-checked cleanup armed.
                    return False
            return error.code == 1401 or _limiter_rejection(error)
        if method == "create_database":
            return error.code in (801, 1401) or _limiter_rejection(error)
    return False


def ddl_once(app, method, name, timeout, *, on_send=None, on_reject=None, **options):
    # A replayed Create can outlive cleanup. A replayed Drop can hit a replacement.
    # With a timeout, PyMilvus ignores retry_times. Bypass only the handler's retry decorator.
    if method == "create_collection":
        schema = options.pop("schema")
        schema.verify()
        options["fields"] = schema
    handler = app._get_connection()
    send = getattr(handler, method).__wrapped__
    context = app._generate_call_context()
    if on_send is not None:
        on_send()
    try:
        return send(handler, name, timeout=timeout, context=context, **options)
    except (MilvusException, grpc.RpcError) as error:
        if on_reject is not None and _create_rejected(app, method, name, error):
            on_reject()
        raise


def drop_owned_resource(exists, drop, *, resource, uncertain, timeout, lookup_timeout=10):
    """Each new send requires a fresh ownership check, even after a lost response."""
    CleanupFailures.pending.add(resource)
    first_error = None
    attempted = False
    # Ownership lookup failures must not exhaust the Drop budget, or vice versa.
    retried = Counter()
    while True:
        phase = "lookup"
        try:
            if not wait_for_created_resource(
                exists,
                resource=resource,
                uncertain=uncertain,
                timeout=5 if retried["lookup"] else (timeout if uncertain else lookup_timeout),
            ):
                break
            uncertain = False
            if attempted:
                sleep(0.5)
                if not exists(5):
                    break
            phase = "drop"
            attempted = True
            drop(5 if retried["drop"] else timeout)
            break
        except Exception as error:
            # A failed ownership check must stop compensation and retain the original RPC failure.
            if retried[phase] >= 2 or not _transient_cleanup_error(error, lookup=phase == "lookup"):
                if first_error is not None:
                    raise first_error from error
                raise
            if first_error is None:
                first_error = error
            retried[phase] += 1
            sleep(0.1 * retried[phase])
    CleanupFailures.pending.discard(resource)
    if first_error is not None:
        raise first_error


def _drop_owned_collection(
    app, collection, owner, *, timeout, uncertain=False, setup=None, after_drop=None, object_key=None
):
    if setup is not None:
        uncertain = not setup.created

    def exists(timeout):
        try:
            info = app.describe_collection(collection, timeout=timeout)
        except MilvusException as error:
            if error.code == 100:  # Collection not found.
                return False
            raise
        if info.get("description") != owner:
            raise RuntimeError(f"Refusing to drop collection {collection} without its test owner marker")
        # Keep the confirmed Create across teardown retries even if Drop loses its reply.
        if setup is not None and uncertain:
            setup.created = True
        return True

    attempted = False

    def drop(seconds):
        nonlocal attempted
        attempted = True
        ddl_once(app, "drop_collection", collection, seconds)

    resource = f"{collection} (retained Parquet object {object_key})" if object_key else collection
    try:
        drop_owned_resource(exists, drop, resource=resource, uncertain=uncertain, timeout=timeout)
    except Exception as error:
        # A reconciled Drop still raises the original RPC error. Only external sources need further cleanup.
        if setup is not None and after_drop is None and resource not in CleanupFailures.pending:
            setup.cleanup = None
        # A lost Drop response still allows a separate absence check. A failed
        # ownership lookup alone must never authorize deleting the data source.
        if attempted and after_drop is not None:
            with _report_cleanup_failure(error):
                after_drop()
                CleanupFailures.pending.discard(resource)
        raise
    if after_drop is not None:
        after_drop()


@contextmanager
def search_collection(
    app, collection, *, fields=("vector",), index_type="FLAT", rows=ROWS, on_insert=None, drop_timeout=30
):
    owner = uuid4().hex
    schema = app.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    for field in fields:
        schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
    attempted = False
    created = False

    def mark_attempted():
        nonlocal attempted
        attempted = True

    def clear_attempted():
        nonlocal attempted
        attempted = False

    def cleanup():
        if not attempted:
            return
        _drop_owned_collection(app, collection, owner, timeout=drop_timeout, uncertain=not created)

    with cleanup_on_exit(cleanup):
        ddl_once(
            app,
            "create_collection",
            collection,
            schema=schema,
            consistency_level="Strong",
            timeout=120,
            on_send=mark_attempted,
            on_reject=clear_attempted,
        )
        created = True
        generator = np.random.default_rng(1113)
        for start in range(0, rows, 5000):
            count = min(5000, rows - start)
            columns = [generator.random((count, DIM), dtype=np.float32).tolist() for _ in fields]
            batch = [
                {"id": start + offset, **dict(zip(fields, vectors))} for offset, vectors in enumerate(zip(*columns))
            ]
            insert_checked_batch(app, collection, batch)
            if on_insert is not None:
                on_insert(batch)
            del batch, columns
        app.flush(collection, timeout=120)
        indexes = app.prepare_index_params()
        index_params = {"nlist": 128} if index_type == "IVF_FLAT" else {}
        for field in fields:
            indexes.add_index(field, index_type=index_type, metric_type="L2", params=index_params)
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        visible = app.query(
            collection,
            filter="id >= 0",
            output_fields=["count(*)"],
            consistency_level="Strong",
            timeout=30,
        )
        assert isinstance(visible, list) and len(visible) == 1, (collection, visible)
        assert set(visible[0]) == {"count(*)"}, (collection, visible)
        assert sdk_int64(visible[0]["count(*)"]) == rows, (collection, visible)
        yield generator.random((NQ, DIM), dtype=np.float32)


class _PrivateArgument(str):
    """Keep connection credentials out of pytest argument displays and JUnit."""

    def __repr__(self):
        return "<redacted>"


def _uri_token(parsed):
    if not parsed.username:
        return None
    return f"{parsed.username}:{parsed.password}" if parsed.password else parsed.username


def _connection_uri_token(uri):
    # PyMilvus interprets any .db suffix as a local file and reports its parent on failure.
    if uri.endswith(".db"):
        parsed = urlsplit(uri)
        if parsed.scheme or parsed.netloc:
            raise ValueError
        return None
    if uri.startswith("unix:"):
        return None
    parsed = urlsplit(uri)
    if parsed.scheme not in ("http", "https", "tcp") or not parsed.hostname or parsed.port == 0:
        raise ValueError
    if re.search(r"\s", parsed.hostname) or re.search(r"[\x00-\x1f\x7f]", uri):
        raise ValueError
    # A split token can look like a bare host. Allow proxy segments like /@team,
    # but reject embedded userinfo and /@host:port before connecting.
    if "@" in parsed.query or "@" in parsed.fragment or re.search(r"(?<!/)@|@[^/]*:", parsed.path):
        raise ValueError
    return _uri_token(parsed)


def connection_arguments(config):
    option = config.getoption
    uri = _PrivateArgument((option("--uri") or f"http://{option('--host')}:{option('--port')}").rstrip("/"))
    try:
        uri_token = _connection_uri_token(uri)
    except ValueError:
        # Keep parser messages and local variables out of pytest --full-trace.
        raise ValueError("Invalid Milvus URI, scheme or port. Pass credentials separately with --token.") from None
    token = option("--token")
    if not token and uri_token:
        token = uri_token
    return uri, _PrivateArgument(token) if token else token


@pytest.fixture
def running_requests_endpoint(pytestconfig):
    return connection_arguments(pytestconfig)[0]


@pytest.fixture
def management_clients(running_requests_endpoint, token):
    """Use the configured endpoint for both clients, including on Standalone."""
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=running_requests_endpoint,
                token=token,
                dedicated=True,
                grpc_options={"grpc.use_local_subchannel_pool": 1},
            )
            resources.enter_context(cleanup_on_exit(client.close))
            clients.append(client)
        yield tuple(clients)


def search_for_management(client, collection, vectors, expr, *, client_request_id=None, timeout=90):
    options = {} if client_request_id is None else {"client_request_id": client_request_id}
    return client.search(
        collection,
        vectors,
        anns_field="vector",
        filter=expr,
        limit=TOPK,
        search_params={"metric_type": "L2"},
        timeout=timeout,
        **options,
    )


def answered_node_id(node):
    assert type(node.node_id) is int and node.node_id > 0, node
    assert node.answered is True and node.unimplemented is False, node
    return node.node_id


def assert_request_owner(request_id, proxy_id):
    # The registry encodes the decimal owner, base-36 process start and sequence in each issued ID.
    assert type(proxy_id) is int and proxy_id > 0, proxy_id
    assert isinstance(request_id, str) and re.fullmatch(rf"{proxy_id}-[0-9a-z]+-[0-9a-z]+", request_id), (
        request_id,
        proxy_id,
    )


def assert_running_request_owner_answer(result, owning_proxy_id):
    # Cancel can succeed despite an unrelated Proxy being unavailable.
    nodes = result.node_results
    assert isinstance(nodes, list) and nodes, result
    seen = set()
    for node in nodes:
        assert type(node.node_id) is int and node.node_id > 0 and node.node_id not in seen, nodes
        seen.add(node.node_id)
        if node.node_id == owning_proxy_id:
            answered_node_id(node)
    assert owning_proxy_id in seen, result


def assert_queue_time(queued_ms, elapsed_ms, started):
    # The Proxy samples elapsed time before locking the entry. A task can start
    # in between, but the gap cannot exceed this management call's duration.
    if queued_ms > elapsed_ms:
        window_ms = int((monotonic() - started) * 1000) + 1
        assert queued_ms - elapsed_ms <= window_ms, (queued_ms, elapsed_ms, window_ms)


def check_task_owners(owners, proxy_id, request_id, task_ids):
    for task in task_ids:
        key = (proxy_id, task)
        owner = owners.setdefault(key, request_id)
        assert owner == request_id, ("Task shared by different requests", key, owner, request_id)


def assert_sdk_snapshots(rows, started, *, previous=(), owners=None):
    # A live request may gain tasks, but never a sibling's task. The latest
    # List includes all earlier tasks because progress is checked on each poll.
    if owners is None:
        owners = {}
    assert isinstance(rows, list), rows
    for row in previous:
        check_task_owners(owners, row.proxy_id, row.request_id, row.task_ids)
    for row in rows:
        assert_queue_time(row.queued_ms, row.elapsed_ms, started)
        check_task_owners(owners, row.proxy_id, row.request_id, row.task_ids)


def management_records(operator, *, expected_owners=(), **filters):
    started = monotonic()
    result = operator.list_running_requests(timeout=10, **filters)
    return validate_management_records(result, started, expected_owners=expected_owners)


def validate_management_records(result, started, *, expected_owners=()):
    """Validate the complete List snapshot before filtering rows or accepting an empty result."""
    nodes = result.node_results
    assert result.complete is True and isinstance(nodes, list) and nodes, result
    node_ids = {answered_node_id(node) for node in nodes}
    assert len(node_ids) == len(nodes) and set(expected_owners) <= node_ids, result
    seen = set()
    for row in result.requests:
        assert_request_owner(row.request_id, row.proxy_id)
        assert row.proxy_id in node_ids, result
        assert row.request_id not in seen, f"Duplicate request ID in List: {row.request_id}"
        seen.add(row.request_id)
    assert_sdk_snapshots(result.requests, started)
    return result.requests


def assert_live_request(row, *, expected_user=None):
    if expected_user is not None:
        assert row.user == expected_user, (row.user, expected_user)
    assert row.cancellable is True and row.state in {"Queued", "Running"}, row
    for field in ("request_id", "type", "db_name", "collection_name", "user", "client_addr", "trace_id", "expr"):
        assert isinstance(getattr(row, field), str), (field, row)
    for field in ("proxy_id", "nq", "topk", "start_time_ms", "queued_ms", "elapsed_ms"):
        assert type(getattr(row, field)) is int, (field, row)
    assert isinstance(row.task_ids, list), row
    assert row.start_time_ms > 0 and row.queued_ms >= 0 and row.elapsed_ms >= 0, row
    if row.state == "Queued":
        assert row.queued_ms == 0, row
    else:
        assert row.task_ids, row
    assert all(type(task) is int and 0 < task < 2**63 for task in row.task_ids), row
    assert len(row.task_ids) == len(set(row.task_ids)), row


def assert_request_progress(row, snapshot):
    """Compare successive live snapshots, including the state just before the first Cancel."""
    assert_live_request(row)
    assert_live_request(snapshot)
    for field in (
        "request_id",
        "proxy_id",
        "type",
        "db_name",
        "collection_name",
        "user",
        "trace_id",
        "expr",
        "nq",
        "topk",
        "start_time_ms",
        "client_addr",
    ):
        assert getattr(snapshot, field) == getattr(row, field), (field, row, snapshot)
    assert snapshot.elapsed_ms >= row.elapsed_ms, (snapshot, row)
    assert set(row.task_ids) <= set(snapshot.task_ids), (row.task_ids, snapshot.task_ids)
    # Once the first task starts, its queue time is fixed even if later tasks join.
    if row.state == "Running":
        assert snapshot.state == "Running" and snapshot.queued_ms == row.queued_ms, (snapshot, row)


def assert_poll_progress(previous, current, compare):
    """Only for unchanged filters while the test requires all calls to overlap."""
    for key, row in previous.items():
        assert key in current, (
            f"Cannot establish concurrent requests: previously visible {key!r} disappeared before Cancel"
        )
        compare(row, current[key])


def checked_live_requests(matches, collection, request_type, expected, db_name, expected_user, previous):
    for row in matches:
        if db_name is not None:
            assert row.db_name == db_name, row
        assert row.collection_name == collection, (collection, row)
        assert_live_request(row, expected_user=expected_user)
        assert row.type == request_type and row.expr in expected, row
        assert (row.trace_id, row.nq, row.topk) == expected[row.expr], row
    assert len({row.expr for row in matches}) == len(matches), matches
    current = {row.expr: row for row in matches}
    assert_poll_progress(previous, current, assert_request_progress)
    return current


def require_in_flight(message, *calls, rest=False):
    """Surface completed RPC errors before reporting a missed overlap."""
    completed = False
    for call in calls:
        if call.done():
            result = call.result()
            if rest:
                assert type(result["code"]) is int and result["code"] == 0, (result["code"], result.get("message"))
            completed = True
    if completed:
        pytest.fail(message)


def wait_for_requests(operator, collection, calls, request_type="Search", *, expected, expected_user, db_name=None):
    """Check (trace ID, NQ, TopK) by expression even when only some calls are visible."""
    assert calls.keys() == expected.keys()
    live = {}
    deadline = monotonic() + 30
    while monotonic() < deadline:
        matches = management_records(operator, collection_name=collection, db_name=db_name)
        # A call can finish while List is in flight, even when its snapshot still contains the row.
        require_in_flight(f"{request_type} completed before List returned all expected requests", *calls.values())
        live = checked_live_requests(matches, collection, request_type, expected, db_name, expected_user, live)
        if len(live) == len(calls):
            return live
        sleep(0.02)
    pytest.fail("List did not capture all expected requests within 30 seconds")


class _Authorization(bytes):
    """Send the same UTF-8 bytes as PyMilvus without exposing them in pytest."""

    def __repr__(self):
        return "<redacted>"


def rest_auth_headers(token):
    return {"Authorization": _PrivateArgument(f"Bearer {token}")} if token else {}


def post_running_requests_rest(uri, path, *, json, timeout, headers=None, trace_id=None):
    uri = _PrivateArgument(uri)
    endpoint = urlsplit(uri)
    database = endpoint.path.strip("/").split("/", 1)[0]
    if database and not path.startswith("requests/running/") and "dbName" not in json:
        json = {**json, "dbName": database}
    host = endpoint.hostname or "localhost"
    if ":" in host:
        host = f"[{host}]"
    scheme = "https" if endpoint.scheme == "https" else "http"
    port = endpoint.port or (443 if scheme == "https" else 19530)
    headers = requests.structures.CaseInsensitiveDict(headers)
    if trace_id:
        headers["traceparent"] = f"00-{trace_id}-{uuid4().hex[:16]}-00"
    if endpoint.username and "Authorization" not in headers:
        headers.update(rest_auth_headers(_uri_token(endpoint)))
    # SplitResult includes the raw userinfo in pytest --showlocals.
    del endpoint
    if "Authorization" in headers:
        # http.client encodes text headers as Latin-1.
        headers["Authorization"] = _Authorization(headers["Authorization"], "utf-8")
    try:
        response = requests.post(
            f"{scheme}://{host}:{port}/v2/vectordb/{path}",
            json=json,
            headers=headers,
            allow_redirects=False,
            timeout=timeout,
            # Prevent Requests from replacing the SDK identity via netrc.
            auth=lambda request: request,
        )
    except requests.RequestException as error:
        # HTTP frames can expose raw Authorization bytes in pytest and JUnit.
        raise error.with_traceback(None) from None
    assert not 300 <= response.status_code < 400, (path, response.status_code)
    return response


@contextmanager
def dql_rpc_attempts(client, *, start_barrier=None):
    counts = Counter()
    lock = Lock()
    originals = {}

    class ObservedCall:
        def __init__(self, call):
            self.call = call

        def record(self, request):
            if hasattr(request, "requests"):
                expressions = {subrequest.dsl for subrequest in request.requests}
                assert len(expressions) == 1, "Expected a shared filter for all HybridSearch branches"
                (expression,) = expressions
            else:
                expression = request.dsl if hasattr(request, "dsl") else request.expr
            with lock:
                counts[expression] += 1
                first = counts[expression] == 1
            if start_barrier is not None and first:
                # Synchronize after the SDK has prepared each request, before dispatch.
                start_barrier.wait(timeout=10)

        def __call__(self, request, *args, **kwargs):
            self.record(request)
            return self.call(request, *args, **kwargs)

        def future(self, request, *args, **kwargs):
            self.record(request)
            return self.call.future(request, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.call, name)

    handler = client._get_connection()
    stub = handler._stub
    try:
        for name in ("Search", "HybridSearch", "Query"):
            call = getattr(stub, name, None)
            if call is not None:
                originals[name] = call
                setattr(stub, name, ObservedCall(call))
        yield counts
        assert client._get_connection() is handler and handler._stub is stub, (
            "SDK replaced the monitored connection or stub; RPC attempt counts are incomplete"
        )
    finally:
        for name, call in originals.items():
            setattr(stub, name, call)


# External Parquet collections


def prepare_running_request_external_collection(setup, app, minio_env, kind):
    minio, config = minio_env
    collection = f"running_requests_external_{uuid4().hex}"
    dim = 512 if kind == "Query" else 128
    vectors = np.random.default_rng(1314).random((40_000, dim), dtype=np.float32)
    table = pa.table(
        {
            "id": pa.array(np.arange(len(vectors))),
            "embedding": pa.FixedSizeListArray.from_arrays(vectors.ravel(), list_size=dim),
        }
    )
    prefix = f"external-e2e-core/{collection}"
    object_key = f"{prefix}/data.parquet"
    owner = uuid4().hex
    version_id = None
    uploaded = False
    collection_attempted = False
    create_rejected = False

    def cleanup_external():
        nonlocal uploaded, version_id
        CleanupFailures.pending.add(object_key)
        if not uploaded:
            # DELETE also succeeds for a missing key. First reconcile the unacknowledged PUT.
            deadline = monotonic() + 30
            while True:
                try:
                    info = minio.stat_object(config["bucket"], object_key)
                    if info.metadata.get("x-amz-meta-test-owner") != owner:
                        raise RuntimeError(f"Refusing to remove unowned Parquet object {object_key}")
                    version_id = info.version_id
                    uploaded = True
                    break
                except S3Error as error:
                    if error.code != "NoSuchKey":
                        raise
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        raise RuntimeError(f"Unresolved Parquet upload: {object_key}") from error
                    sleep(min(0.5, remaining))
        if not collection_attempted:
            minio.remove_object(config["bucket"], object_key, version_id=version_id)
            CleanupFailures.pending.discard(object_key)
            return

        def remove_source():
            try:
                exists = app.has_collection(collection, timeout=10)
            except (TimeoutError, ConnectionError, MilvusException, grpc.RpcError) as error:
                if not _transient_cleanup_error(error, lookup=True):
                    raise
                exists = app.has_collection(collection, timeout=10)
            if exists:
                raise RuntimeError(
                    f"External collection {collection} still exists; retained Parquet object {object_key}"
                )
            minio.remove_object(config["bucket"], object_key, version_id=version_id)
            CleanupFailures.pending.discard(object_key)
            setup.cleanup = None

        if create_rejected:
            remove_source()
            return

        _drop_owned_collection(
            app,
            collection,
            owner,
            timeout=60,
            setup=setup,
            after_drop=remove_source,
            object_key=object_key,
        )

    try:
        with BytesIO() as data:
            pq.write_table(table, data)
            table = None  # Drop the Arrow view before upload and subsequent DDL.
            setup.cleanup = cleanup_external
            size = data.tell()
            data.seek(0)
            upload = minio.put_object(
                config["bucket"],
                object_key,
                data,
                length=size,
                content_type="application/octet-stream",
                metadata={"Test-Owner": owner},
            )
            version_id = upload.version_id
            uploaded = True

        source = build_external_source(config, prefix)
        schema = app.create_schema(
            description=owner,
            external_source=source,
            external_spec=build_external_spec(config),
        )
        schema.add_field("id", DataType.INT64, external_field="id")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=dim, external_field="embedding")

        def mark_collection_attempted():
            nonlocal collection_attempted
            collection_attempted = True

        def mark_create_rejected():
            nonlocal create_rejected
            create_rejected = True

        ddl_once(
            app,
            "create_collection",
            collection,
            schema=schema,
            timeout=90,
            on_send=mark_collection_attempted,
            on_reject=mark_create_rejected,
        )
        setup.created = True
        job = ddl_once(app, "refresh_external_collection", collection, timeout=30)
        assert sdk_int64(job) > 0, job
        deadline = monotonic() + 180
        while monotonic() < deadline:
            progress = app.get_refresh_external_collection_progress(job, timeout=10)
            assert (sdk_int64(progress.job_id), progress.collection_name) == (job, collection), (
                progress.job_id,
                progress.collection_name,
            )
            assert progress.state != "RefreshFailed", "External Parquet refresh failed"
            if progress.state == "RefreshCompleted":
                assert progress.external_source == source, "Refresh used an unexpected external source"
                break
            sleep(1)
        else:
            pytest.fail("External Parquet refresh did not finish within 180 seconds")

        indexes = app.prepare_index_params()
        indexes.add_index("embedding", index_type="FLAT", metric_type="L2")
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        (count,) = app.query(collection, filter="", output_fields=["count(*)"], consistency_level="Strong", timeout=30)
        assert sdk_int64(count["count(*)"]) == len(vectors), count
        return collection, vectors
    finally:
        # A retained setup traceback must not pin the source vectors.
        del table, vectors


# Specialized schemas, StructArray fields, and indexes


def insert_checked_batch(app, collection, rows):
    # Keep the schema-mismatch retry after rejection, but never replay an ambiguous Insert.
    result = ddl_once(app, "insert_rows", collection, timeout=60, entities=rows, partition_name="")
    assert sdk_int64(result.insert_count) == len(rows), (
        f"{collection} batch starting at ID {rows[0]['id']}: expected {len(rows)}, insert_count={result.insert_count}"
    )


def prepare_running_request_schema_collection(setup, app, variant):
    collection = f"running_requests_schema_{uuid4().hex}"
    owner = uuid4().hex
    schema = app.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
    if variant == "nullable":
        schema.add_field("extra", DataType.INT64, nullable=True)

    def arm_cleanup():
        setup.cleanup = lambda: _drop_owned_collection(app, collection, owner, timeout=60, setup=setup)

    def disarm_cleanup():
        setup.cleanup = None

    ddl_once(
        app,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=60,
        on_send=arm_cleanup,
        on_reject=disarm_cleanup,
    )
    setup.created = True
    vectors = np.random.default_rng(1315).random((32_000, 128), dtype=np.float32)
    for start in range(0, len(vectors), 1000):
        rows = [{"id": i, "vector": vectors[i].tolist()} for i in range(start, start + 1000)]
        if variant == "nullable":
            for row in rows:
                row["extra"] = None if row["id"] % 2 == 0 else row["id"]
        insert_checked_batch(app, collection, rows)
        del rows
    app.flush(collection, timeout=120)
    return collection, vectors


def load_running_request_schema_collection(app, collection, variant):
    if variant == "mmap":
        app.alter_collection_properties(collection, {"mmap.enabled": True}, timeout=30)
        properties = app.describe_collection(collection, timeout=30)["properties"]
        assert str(properties.get("mmap.enabled")).lower() == "true", properties
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)


STRUCT_ROWS = 20_000
STRUCT_DIM = 32


def prepare_running_request_struct_collection(request, app):
    collection = f"running_requests_struct_{uuid4().hex}"
    owner = uuid4().hex
    schema = app.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    struct = app.create_struct_field_schema()
    struct.add_field("value", DataType.INT64)
    struct.add_field("embedding", DataType.FLOAT_VECTOR, dim=STRUCT_DIM)
    schema.add_field("chunks", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=struct, max_capacity=2)
    setup = DatasetSetup(request.addfinalizer)

    def arm_cleanup():
        setup.cleanup = lambda: _drop_owned_collection(app, collection, owner, timeout=60, setup=setup)

    def disarm_cleanup():
        setup.cleanup = None

    ddl_once(
        app,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=90,
        on_send=arm_cleanup,
        on_reject=disarm_cleanup,
    )
    setup.created = True
    embeddings = np.random.default_rng(1313).random((STRUCT_ROWS, 2, STRUCT_DIM)).astype(np.float32)
    for start in range(0, STRUCT_ROWS, 1000):
        rows = [
            {"id": i, "chunks": [{"value": i % 2, "embedding": vector.tolist()} for vector in embeddings[i]]}
            for i in range(start, start + 1000)
        ]
        if start == 0:
            # The REST control reads IDs 0 through 2. Make MATCH_ANY depend on opposite chunks for IDs 0 and 2.
            rows[0]["chunks"][1]["value"] = 1
            rows[2]["chunks"][0]["value"] = 1
        insert_checked_batch(app, collection, rows)
        del rows
    app.flush(collection, timeout=120)
    indexes = app.prepare_index_params()
    indexes.add_index(
        "chunks[embedding]",
        index_type="HNSW",
        metric_type="MAX_SIM_COSINE",
        params={"M": 8, "efConstruction": 64},
    )
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)
    return collection, embeddings


def search_distance(hit):
    value = hit["distance"]
    assert isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, bool), hit
    assert isfinite(value), hit
    return value


def sdk_int64(value):
    assert isinstance(value, (int, np.integer)) and not isinstance(value, bool), f"Invalid Int64 value: {value!r}"
    result = int(value)
    assert -(2**63) <= result < 2**63, value
    return result


def rest_int64(value):
    if isinstance(value, str):
        assert re.fullmatch(r"-?[0-9]+", value), f"Invalid REST Int64 value: {value!r}"
        value = int(value)
    return sdk_int64(value)


def assert_struct_query_rows(rows, expected_ids, embeddings, *, decode_int64=sdk_int64):
    ids = [decode_int64(row["id"]) for row in rows]
    assert sorted(ids) == expected_ids
    for pk, row in zip(ids, rows):
        chunks = row["chunks"]
        expected_values = {0: [0, 1], 2: [1, 0]}.get(pk, [0, 0])
        assert [decode_int64(item["value"]) for item in chunks] == expected_values, pk
        actual = np.asarray([item["embedding"] for item in chunks])
        assert actual.shape == embeddings[pk].shape and actual.dtype.kind in "fi", pk
        np.testing.assert_array_equal(actual.astype(np.float32), embeddings[pk], err_msg=f"StructArray ID {pk}")


@pytest.fixture(scope="class")
def indexed_searches(request):
    track_dataset_fixture(request)
    uri, token = connection_arguments(request.config)
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=uri, token=token, dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1}
            )
            resources.enter_context(cleanup_on_exit(client.close))
            clients.append(client)

        def build(setup, path):
            return prepare_indexed_search(path, setup, *clients)

        yield cached_dataset(resources.callback, build)


@pytest.fixture
def indexed_search(request, indexed_searches):
    return indexed_searches(request.param)


def assert_indexed_segments(app, collection, index_type, *, row_count):
    # PyMilvus fills segment.collection_name from the request. Compare server IDs instead.
    info = app.describe_collection(collection, timeout=10)
    assert info["collection_name"] == collection and sdk_int64(info["collection_id"]) > 0, collection
    # MilvusClient.list_indexes strips indexID. Use the same connection and database context.
    indexes = app._get_connection().list_indexes(collection, context=app._generate_call_context(), timeout=10)
    (index,) = [item for item in indexes if item.field_name == "vector"]
    params = {param.key: param.value for param in index.params}
    assert index.indexID > 0 and params["index_type"] == index_type, index
    assert index.state == IndexState.Finished, index
    assert index.total_rows == index.indexed_rows == row_count and index.pending_index_rows == 0, index
    segments = app.list_loaded_segments(collection, timeout=10)
    # QueryView exposes only the first index, which can be the implicit primary key index.
    (primary,) = [field for field in info["fields"] if field.get("is_primary") is True]
    for segment in segments:
        assert sdk_int64(segment.collection_id) == info["collection_id"] and segment.state_name == "Sealed", segment
        if sdk_int64(segment.index_id) != index.indexID:
            assert (segment.index_id, segment.index_name) == (-sdk_int64(primary["field_id"]), "STL_SORT"), segment
    assert len({sdk_int64(segment.segment_id) for segment in segments}) == len(segments), segments
    assert sum(sdk_int64(segment.num_rows) for segment in segments) == row_count, (collection, row_count, segments)


def prepare_indexed_search(path, setup, target, operator):
    collection = f"running_t13_{path}_{uuid4().hex[:12]}"
    nq = 4096 if path == "bm25" else 5120
    row_count = INDEXED_BM25_ROWS if path == "bm25" else INDEXED_ROWS
    owner = uuid4().hex
    schema = target.create_schema(description=owner, auto_id=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    rng = np.random.default_rng(13)
    if path == "binary":
        schema.add_field("vector", DataType.BINARY_VECTOR, dim=128)
        index, metric = "BIN_FLAT", "HAMMING"

        def samples(count):
            return [row.tobytes() for row in rng.integers(0, 256, (count, 16), dtype=np.uint8)]
    elif path == "ivf":
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
        index, metric = "IVF_FLAT", "L2"

        def samples(count):
            return rng.random((count, 128), dtype=np.float32).astype("float64").round(6).tolist()
    else:
        schema.add_field("vector", DataType.SPARSE_FLOAT_VECTOR)
        index, metric = "SPARSE_INVERTED_INDEX", "BM25" if path == "bm25" else "IP"
        if path == "bm25":
            schema.add_field("text", DataType.VARCHAR, max_length=128, enable_analyzer=True)
            schema.add_function(
                Function(
                    name="bm25",
                    input_field_names=["text"],
                    output_field_names=["vector"],
                    function_type=FunctionType.BM25,
                )
            )

        def samples(count):
            if path == "bm25":
                return ["request cancellation" if i % 2 else "request cancellation search" for i in range(count)]
            return [{0: 1.0, int(i): float(rng.random())} for i in rng.integers(1, 64, count)]

    def arm_cleanup():
        setup.cleanup = lambda: _drop_owned_collection(target, collection, owner, timeout=30, setup=setup)

    def disarm_cleanup():
        setup.cleanup = None

    ddl_once(
        target,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=120,
        on_send=arm_cleanup,
        on_reject=disarm_cleanup,
    )
    setup.created = True
    input_field = "text" if path == "bm25" else "vector"
    for first in range(0, row_count, 5000):
        data = samples(min(5000, row_count - first))
        rows = [{"id": first + i, input_field: value} for i, value in enumerate(data)]
        insert_checked_batch(target, collection, rows)
        del rows, data
    target.flush(collection, timeout=120)
    indexes = target.prepare_index_params()
    indexes.add_index("vector", index_type=index, metric_type=metric, params={"nlist": 64} if path == "ivf" else {})
    target.create_index(collection, indexes, timeout=120)
    target.load_collection(collection, timeout=120)
    assert_indexed_segments(target, collection, index, row_count=row_count)

    def invoke(client, data, *, filter_expr="", limit=TOPK, client_request_id=None):
        return client.search(
            collection,
            data,
            anns_field="vector",
            client_request_id=client_request_id,
            limit=limit,
            filter=filter_expr,
            search_params={"metric_type": metric, "params": {"nprobe": 64} if path == "ivf" else {}},
            timeout=90,
        )

    vectors = samples(nq)
    if path == "sparse":
        # Exercise more posting lists per query so mmap and cached searches
        # leave time for the management client to observe the request.
        vectors = [{**{dim: 1.0 / (dim + 1) for dim in range(1, 64)}, **vector} for vector in vectors]
    return path, collection, target, operator, vectors, invoke


def assert_ranked_control(actual, baseline, vectors, invoke, control, *, descending, eligible):
    assert len(actual) == len(baseline) == len(vectors)
    verified = set()
    for hits, expected, vector in zip(actual, baseline, vectors):
        assert all(eligible(hit["id"]) for hit in expected), expected
        assert all(eligible(hit["id"]) for hit in hits), hits
        scores = [search_distance(hit) for hit in hits]
        expected_scores = [search_distance(hit) for hit in expected]
        assert len(scores) == len(expected_scores) == TOPK
        assert scores == sorted(scores, reverse=descending)
        assert scores == pytest.approx(expected_scores)
        expected_by_id = {hit["id"]: hit["distance"] for hit in expected}
        assert len(expected_by_id) == TOPK, expected
        for hit in hits:
            if hit["id"] in expected_by_id:
                assert hit["distance"] == pytest.approx(expected_by_id[hit["id"]]), hit
        ids = {hit["id"] for hit in hits}
        assert len(ids) == TOPK
        cutoff = expected_scores[-1]
        assert {hit["id"] for hit in expected if hit["distance"] != cutoff} <= ids
        extra = ids - {hit["id"] for hit in expected}
        if not extra:
            continue
        assert all(hit["distance"] == pytest.approx(cutoff) for hit in hits if hit["id"] in extra)
        key = repr(vector), frozenset(extra), cutoff
        if key in verified:
            continue
        (candidates,) = invoke(control, [vector], filter_expr=f"id in {sorted(extra)}", limit=len(extra))
        assert len(candidates) == len(extra) and {sdk_int64(hit["id"]) for hit in candidates} == extra
        assert all(search_distance(hit) == pytest.approx(cutoff) for hit in candidates)
        verified.add(key)
