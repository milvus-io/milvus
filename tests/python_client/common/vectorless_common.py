"""Shared client, reporting and bounded SDK operations for vectorless tests."""

import os
import shlex
import time
import traceback
from contextlib import contextmanager
from copy import copy
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import grpc
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from pymilvus import MilvusClient, MilvusException
from pymilvus.exceptions import ErrorCode
from pymilvus.grpc_gen import common_pb2


def _mounted_secret(setting):
    filename = os.getenv(setting)
    if not filename:
        pytest.fail(f"Mount a Kubernetes Secret and set {setting}")
    value = _Sensitive(Path(filename).read_text(encoding="utf-8").rstrip("\r\n"))
    if not value or not value.isascii() or not value.isprintable() or " " in value:
        pytest.fail(f"Invalid Secret in {setting}")
    return value


class _Sensitive(str):
    """Keep wire values unchanged while hiding them in pytest argument and locals displays."""

    def __repr__(self):
        return "<redacted>"


class _StorageOperation:
    """Keep signed errors out of pytest locals, including the context manager's own frame."""

    def __init__(self, operation):
        self.operation = operation

    def __enter__(self):
        return self

    def __exit__(self, kind, value, tb):
        if kind is None or not issubclass(kind, Exception):
            return False
        del value, tb
        raise RuntimeError(f"MinIO {self.operation} failed ({kind.__name__})") from None


class _RedactedRpcError(grpc.RpcError):
    def __init__(self, status):
        super().__init__("Credentialed RPC failed")
        self.status = status

    def code(self):
        return self.status

    def details(self):
        return str(self)


def _credential_call(fn, *args, **kwargs):
    stage = getattr(fn, "__name__", "")
    if stage not in {
        "MilvusClient",
        "AsyncMilvusClient",
        "connect",
        "get_server_version",
        "_admit_external",
        "create_reader",
        "create_user",
        "submit",
    }:
        stage = "SDK"
    # SDK frames may contain derived connection keys, gRPC metadata or encoded passwords.
    try:
        return fn(*args, **kwargs)
    except pytest.xfail.Exception:
        raise
    except pytest.fail.Exception as exc:
        # A retry guard can fail inside an SDK frame containing the external schema.
        message = f"Credentialed {stage} check failed"
        if str(exc) == "Missing required evidence setting: VECTORLESS_EXTERNAL_CONTRACT":
            message += " (missing VECTORLESS_EXTERNAL_CONTRACT)"
        error = pytest.fail.Exception(message, pytrace=False)
    except Exception as exc:
        message = f"Credentialed {stage} call failed ({type(exc).__name__})"
        if isinstance(exc, MilvusException):
            error = MilvusException(code=exc.code, message=message, compatible_code=exc.compatible_code)
        elif isinstance(exc, grpc.RpcError):
            error = _RedactedRpcError(exc.code() if hasattr(exc, "code") else grpc.StatusCode.UNKNOWN)
        elif isinstance(exc, AssertionError):
            error = AssertionError(message)
        elif isinstance(exc, grpc.FutureTimeoutError):
            error = grpc.FutureTimeoutError(message)
        elif isinstance(exc, TimeoutError):
            error = TimeoutError(message)
        else:
            error = RuntimeError(message)
    del fn, args, kwargs
    raise error from None


@pytest.fixture(scope="module", autouse=True)
def _protect_rpc_reports(request):
    # Keep RPC identity, details and retry causes intact until the test has made its verdict.
    module = request.module

    class Reports:
        @pytest.hookimpl(tryfirst=True)
        def pytest_runtest_makereport(self, item, call):
            if call.excinfo is None or getattr(item, "module", None) is not module:
                return
            pending = [call.excinfo.value]
            seen = set()
            while pending:
                exc = pending.pop()
                if not isinstance(exc, BaseException) or id(exc) in seen:
                    continue
                seen.add(id(exc))
                pending.extend((exc.__cause__, exc.__context__))
                children = getattr(exc, "exceptions", None)
                if isinstance(children, tuple):
                    pending.extend(children)
                tb = exc.__traceback__
                # Full trace mode can show locals even for pytrace=False failures.
                if isinstance(exc, pytest.fail.Exception) and not exc.pytrace:
                    traceback.clear_frames(tb)
                    continue
                while tb:
                    # Lazy connection keys and sync/async RPC metadata can contain credentials.
                    if tb.tb_frame.f_globals.get("__name__") in (
                        "grpc._interceptor",
                        "grpc.aio._interceptor",
                        "grpc.aio._call",
                        "pymilvus.client.interceptor",
                        "pymilvus.client.async_interceptor",
                        "pymilvus.client.connection_manager",
                    ):
                        traceback.clear_frames(tb)
                        break
                    tb = tb.tb_next

    # Keep the guard through the last item's teardown report.
    plugin = Reports()
    manager = request.config.pluginmanager
    manager.register(plugin)
    request.config.add_cleanup(lambda: manager.unregister(plugin))


def _split_endpoint(url):
    try:
        endpoint = urlsplit(url)
        # Port validation is lazy and its ValueError can include the input.
        _ = endpoint.port
        return endpoint
    except ValueError:
        pass
    pytest.fail("Invalid endpoint URI", pytrace=False)


class _ScopedClient:
    _user_supplied = False
    _password_supplied = False
    _token_supplied = False

    @pytest.fixture(scope="class", autouse=True)
    def _track_password_option(self, request):
        # Only retain whether the option was supplied, never its value.
        config = request.config
        supplied = {
            str(arg).partition("=")[0]
            for args in (
                config.getini("addopts"),
                shlex.split(os.getenv("PYTEST_ADDOPTS", "")),
                config.invocation_params.args,
            )
            for arg in args
            if str(arg).partition("=")[0] in {"--user", "--password", "--token"}
        }
        with (
            patch.object(request.cls, "_user_supplied", "--user" in supplied),
            patch.object(request.cls, "_password_supplied", "--password" in supplied),
            patch.object(request.cls, "_token_supplied", "--token" in supplied),
        ):
            yield

    @classmethod
    def _connection_params(cls):
        uri, _ = TestMilvusClientV2Base._connection_params()
        explicit_token = cf.param_info.param_token if cls._token_supplied else ""
        token = _Sensitive(explicit_token or "")
        user = cf.param_info.param_user or ""
        if ((cls._user_supplied or user != ct.default_user) and user.casefold() == "root") or (
            explicit_token and token.partition(":")[0].casefold() == "root"
        ):
            pytest.fail("A non-root Milvus identity is required", pytrace=False)
        if not explicit_token:
            # An empty token must not opt an anonymous run into the framework's
            # default account or silently pair one override with a default.
            has_user = bool(cf.param_info.param_user) and cf.param_info.param_user != ct.default_user
            has_password = bool(cf.param_info.param_password) and (
                cf.param_info.param_password != ct.default_password or cls._password_supplied
            )
            explicit = cls._user_supplied or cls._password_supplied
            if has_user != has_password or (explicit and not (has_user and has_password)):
                pytest.fail("Provide a non-default --user with --password or an explicit token", pytrace=False)
            if has_user:
                token = _Sensitive(f"{user}:{cf.param_info.param_password}")
        endpoint = _split_endpoint(uri)
        if endpoint.username is not None or endpoint.query or endpoint.fragment or "\\" in uri:
            pytest.fail("Unexpected credentials or parameters in Milvus URI", pytrace=False)
        # PyMilvus otherwise defaults to localhost or the scheme port and takes only the first path segment.
        if endpoint.scheme in ("http", "https", "tcp") and (
            not endpoint.hostname or endpoint.port == 0 or "/" in endpoint.path.strip("/") or ";" in endpoint.path
        ):
            pytest.fail("Expected a Milvus host, a valid port and at most one database name", pytrace=False)
        # The shared host/port resolver defaults to HTTP even with --secure.
        secure = str(cf.param_info.param_secure).strip().lower()
        if secure not in {"false", "0", "no", "off", "true", "1", "yes", "on"}:
            pytest.fail("Invalid --secure value", pytrace=False)
        if secure in {"true", "1", "yes", "on"}:
            if not cf.param_info.param_uri:
                uri = endpoint._replace(scheme="https").geturl()
            elif endpoint.scheme != "https":
                pytest.fail("--secure requires an HTTPS Milvus URI", pytrace=False)
        return uri, token

    def _teardown_objects(self):
        # Base cleanup ignores connect's return value. Only override this instance during cleanup.
        wrapper = self.connection_wrap

        def connect(**kwargs):
            kwargs["db_name"] = _split_endpoint(kwargs["uri"]).path.strip("/") or "default"
            return _credential_call(wrapper.connection.connect, **kwargs)

        with patch.object(wrapper, "connect", connect):
            super()._teardown_objects()

    def _client(self, **kwargs):
        if self.skip_connection:
            return None
        uri, token = self._connection_params()
        # api_request logs positional credentials, including during teardown.
        client = _credential_call(MilvusClient, uri=uri, token=token, **kwargs)
        try:
            _bounded_server_version(client, detail=True)
        except BaseException:
            client.close()
            raise
        return client


class _RequestAuth(requests.auth.AuthBase):
    def __init__(self, token, header="Authorization"):
        self.token = _Sensitive(token)
        self.header = header

    def __call__(self, request):
        value = f"Bearer {self.token}" if self.header == "Authorization" else self.token
        request.headers[self.header] = _Sensitive(value)
        return request


def _management_admin_kwargs():
    options = {"headers": {"X-Milvus-Admin-Request": "true"}}
    if os.getenv("MILVUS_MANAGEMENT_TOKEN_FILE"):
        options["auth"] = _RequestAuth(_mounted_secret("MILVUS_MANAGEMENT_TOKEN_FILE"))
    return options


def _create_collection_once(client, name, schema, **options):
    # A numeric SDK timeout overrides retry_times. Keep validation and request
    # construction in MilvusClient while bypassing retries on the Create RPC.
    handler = copy(client._get_connection())
    handler.create_collection = handler.create_collection.__wrapped__.__get__(handler)
    single_send_client = copy(client)
    single_send_client._handler = handler
    return single_send_client.create_collection(name, schema=schema, timeout=30, **options)


def _bounded_handler(handler, name, deadline, *reads, before_attempt=None, retry_until_deadline=False):
    # Scope polling to one operation. The SDK otherwise retries with the full
    # timeout on every read and omits it altogether for AllocTimestamp.
    original = handler
    handler = copy(handler)

    def bounded_read(method_name):
        # The SDK caches Connect metadata on its handler. Keep that cache on the live connection.
        version_probe = method_name == "get_server_version"
        use_budget = version_probe or retry_until_deadline
        receiver = original if version_probe else handler
        read = getattr(handler, method_name).__wrapped__

        def progress(*args, timeout=None, **kwargs):
            read_deadline = deadline

            def remaining_budget(message="Readiness timed out"):
                now = time.monotonic()
                # Discard a late RPC result. A cleanup caller can retry the read
                # under its original operation deadline, including its ownership guards.
                if read_deadline <= now < deadline:
                    raise TimeoutError(name, message)
                assert now < read_deadline, (name, message)
                return read_deadline - now

            attempt = 0
            delay = 0.1
            while True:
                if before_attempt is not None:
                    remaining_budget()
                    before_attempt(read_deadline)
                if not attempt and timeout is not None:
                    read_deadline = min(deadline, time.monotonic() + timeout)
                remaining = remaining_budget()
                try:
                    result = read(receiver, *args, timeout=remaining, **kwargs)
                except (grpc.RpcError, MilvusException) as exc:
                    # Cleanup treats these errors as evidence of absence, subject to the same read deadline.
                    if isinstance(exc, MilvusException) and exc.code in (ErrorCode.COLLECTION_NOT_FOUND, 800, 2600):
                        remaining_budget("Absence check timed out")
                    if method_name == "search" and isinstance(exc, MilvusException) and exc.code == 2027:
                        assert time.monotonic() < read_deadline, (name, "Search rejection timed out")
                    if isinstance(exc, grpc.RpcError):
                        code = exc.code()
                        transient = code == grpc.StatusCode.UNAVAILABLE
                        if use_budget and code in (
                            grpc.StatusCode.UNKNOWN,
                            grpc.StatusCode.INTERNAL,
                            grpc.StatusCode.CANCELLED,
                        ):
                            transient = _lost_reply(exc)
                    else:
                        transient = exc.code == ErrorCode.RATE_LIMIT or exc.compatible_code == common_pb2.RateLimit
                    # Polling and cleanup retain their three-attempt cap.
                    if not transient or (not use_budget and attempt == 2) or time.monotonic() >= read_deadline:
                        raise
                    time.sleep(min(delay, max(0, read_deadline - time.monotonic())))
                    attempt += 1
                    if use_budget:
                        delay = min(2, delay * 2)
                else:
                    remaining_budget()
                    return result

        return progress

    if reads:
        for method in reads:
            setattr(handler, method, bounded_read(method))
        return handler

    # The SDK also retries the whole polling loop after the inner read exhausts its attempts.
    for method in ("wait_for_loading_collection", "wait_for_loading_partitions", "wait_for_creating_index"):
        setattr(handler, method, getattr(handler, method).__wrapped__.__get__(handler))
    handler.get_loading_progress = bounded_read("get_loading_progress")
    handler.alloc_timestamp = bounded_read("alloc_timestamp")
    handler.get_index_state = bounded_read("get_index_state")
    flush_state = bounded_read("get_flush_state")

    def flush_progress(segment_ids, collection_name, flush_ts, timeout, **kwargs):
        # The SDK passes this timeout positionally.
        return flush_state(segment_ids, collection_name, flush_ts, **kwargs)

    handler.get_flush_state = flush_progress
    return handler


class _CleanupPoll:
    """Pace publication checks from the last RPC, including internal retries."""

    _min_interval = 0.1

    def __init__(self, deadline):
        self.deadline = deadline
        self.final = False
        self.sent = None

    def record_send(self, read_deadline):
        # An outer retry may immediately follow the last SDK attempt.
        if self.sent is not None:
            earliest = self.sent + self._min_interval
            if earliest >= read_deadline:
                raise TimeoutError("No time left for another cleanup read")
            if (pause := earliest - time.monotonic()) > 0:
                time.sleep(pause)
        self.sent = time.monotonic()

    def wait(self, interval):
        now = time.monotonic()
        wake = self.sent + interval
        if wake >= self.deadline:
            # One last observation, leaving time for its reply. Avoid a tight tail loop.
            if self.final or self.sent + self._min_interval >= self.deadline:
                raise TimeoutError("Resource visibility unconfirmed before cleanup deadline")
            self.final = True
            wake = max(self.sent + self._min_interval, now + (self.deadline - now) * 2 / 3)
        time.sleep(max(0, wake - now))


def _bounded_reader(client, name, deadline, *reads, before_attempt=None, retry_until_deadline=False):
    reader = copy(client)
    reader._handler = _bounded_handler(
        client._get_connection(),
        name,
        deadline,
        *reads,
        before_attempt=before_attempt,
        retry_until_deadline=retry_until_deadline,
    )
    return reader


def _bounded_server_version(client, *, detail=False):
    reader = _bounded_reader(client, "server version", time.monotonic() + 30, "get_server_version")
    return _credential_call(reader.get_server_version, detail=detail, timeout=30)


def _flush_delay(client, name, deadline):
    # Pace consecutive batches at the default per-collection Flush quota without replaying writes.
    previous, ready = getattr(client, "_vectorless_flush_slot", (None, 0))
    if previous != name:
        return 0
    assert ready < deadline, (name, "Flush budget exhausted before submission")
    return max(0, ready - time.monotonic())


def _flush_once(client, name, *, timeout=180):
    deadline = time.monotonic() + timeout
    if delay := _flush_delay(client, name, deadline):
        time.sleep(delay)
    handler = _bounded_handler(client._get_connection(), name, deadline)
    context = client._generate_call_context()
    with _operation_budget(name, "flush", deadline) as remaining:
        client._vectorless_flush_slot = (name, time.monotonic() + 1)
        handler.flush.__wrapped__(handler, [name], timeout=remaining, context=context)


@contextmanager
def _operation_budget(name, method, deadline):
    remaining = deadline - time.monotonic()
    assert remaining > 0, (name, method, "Operation timed out before submission")
    # Negative tests also consume Milvus errors as evidence. Reject late replies on either path.
    try:
        yield remaining
    except MilvusException:
        assert time.monotonic() < deadline, (name, method, "Operation timed out")
        raise
    assert time.monotonic() < deadline, (name, method, "Operation timed out")


def _wait_for_ready(operation, name, *args, timeout, **kwargs):
    deadline = time.monotonic() + timeout
    client = copy(operation.__self__)
    handler = _bounded_handler(client._get_connection(), name, deadline)
    # Only progress queries may retry. A lost submission reply leaves the outcome unknown.
    method = getattr(handler, operation.__name__)
    once = method.__wrapped__.__get__(handler)

    def submit_index(*args, timeout, **kwargs):
        # MilvusClient reuses the batch timeout for each index, including after polling.
        with _operation_budget(name, "create_index", deadline) as left:
            return once(*args, timeout=min(timeout, left), **kwargs)

    setattr(handler, operation.__name__, submit_index if operation.__name__ == "create_index" else once)
    client._handler = handler
    with _operation_budget(name, operation.__name__, deadline) as remaining:
        getattr(client, operation.__name__)(name, *args, timeout=remaining, **kwargs)


def _lost_reply(exc):
    seen = set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (grpc.FutureTimeoutError, TimeoutError)):
            return True
        if isinstance(current, grpc.RpcError):
            code = current.code()
            if code in (grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNAVAILABLE):
                return True
            # A response without grpc-status leaves the outcome unknown even after a DATA frame.
            if code == grpc.StatusCode.UNKNOWN:
                return current.details() in (
                    "Stream removed (Data frame with END_STREAM flag received)",
                    "No status received",
                )
            # Match the peer reset and its C-core status together. Ordinary
            # cancellations, quota errors and INADEQUATE_SECURITY stay terminal.
            reasons = {
                grpc.StatusCode.CANCELLED: (8,),
                grpc.StatusCode.RESOURCE_EXHAUSTED: (11,),
                grpc.StatusCode.INTERNAL: (0, 1, 2, 3, 4, 5, 6, 9, 10, 13),
            }.get(code, ())
            if not reasons:
                return False
            details = current.details()
            for reason in reasons:
                message = f"Received RST_STREAM with error code {reason}"
                if details in (message, f"Stream removed (RST_STREAM ({message}))"):
                    return True
            return False
        if isinstance(current, MilvusException):
            if current.code in (grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNAVAILABLE, 2, 10000, 10001, 65535):
                return True
            current = current.__cause__
            continue
        break
    return False


def _service_busy(exc):
    # Code 1 also represents unrelated SDK failures. Check the server reason.
    return isinstance(exc, MilvusException) and (
        exc.code == 4 or (exc.code == 1 and exc.message.endswith("service not ready"))
    )


def wait_refresh_progress(get_progress, reader, job_id, *, timeout):
    """Poll only the bounded reader and return the terminal response for the caller to validate."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        progress = get_progress(reader, job_id=job_id)[0]
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if progress.state in ("RefreshCompleted", "RefreshFailed"):
            return progress
        time.sleep(min(2, remaining))
    raise AssertionError(f"Refresh polling deadline exceeded for job {job_id}")
