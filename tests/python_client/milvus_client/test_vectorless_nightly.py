"""Scalar-only collections. Run with the Milvus Python client E2E suite."""

import asyncio
import io
import json
import logging
import math
import os
import re
import socket
import ssl
import struct
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from copy import copy, deepcopy
from datetime import datetime
from functools import partial
from itertools import pairwise
from threading import Barrier, BrokenBarrierError, Event, Lock
from threading import local as thread_local
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import grpc
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pymilvus
import pytest
import requests
import urllib3
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from common.compaction_utils import get_compaction_state_info, is_segment_not_found
from common.external_table_common import (
    REFRESH_TIMEOUT,
    build_external_source,
    build_external_spec,
    get_minio_config,
)
from common.vectorless_common import (
    _bounded_handler,
    _bounded_reader,
    _bounded_server_version,
    _CleanupPoll,
    _create_collection_once,
    _credential_call,
    _flush_delay,
    _flush_once,
    _lost_reply,
    _management_admin_kwargs,
    _operation_budget,
    _ScopedClient,
    _Sensitive,
    _service_busy,
    _split_endpoint,
    _StorageOperation,
    _wait_for_ready,
    wait_refresh_progress,
)
from common.vectorless_common import _protect_rpc_reports as _protect_rpc_reports
from pymilvus import (
    AnnSearchRequest,
    AsyncMilvusClient,
    Collection,
    DataType,
    Function,
    FunctionType,
    MilvusClient,
    MilvusException,
    RRFRanker,
    connections,
)
from pymilvus.client.cache import GlobalCache
from pymilvus.client.types import LoadState
from pymilvus.exceptions import (
    ClusteringKeyException,
    ErrorCode,
    ParamError,
    PartitionKeyException,
    PrimaryKeyException,
    SchemaNotReadyException,
)
from pymilvus.grpc_gen import common_pb2, schema_pb2


class _IteratorUsesDefaultConsistency(AssertionError):
    """PyMilvus #3978: every iterator request ignores explicit Strong."""


def _rpc_diagnostic(exc):
    # Exception repr can omit the code or expose server-controlled details in JUnit.
    if isinstance(exc, grpc.RpcError):
        return type(exc).__name__, getattr(exc.code(), "name", "UNKNOWN") if hasattr(exc, "code") else "UNKNOWN"
    if isinstance(exc, MilvusException):
        return type(exc).__name__, exc.code, exc.compatible_code
    return (type(exc).__name__,)


def assert_no_vector_error(exc, name):
    if exc.code != 1100 or f"collection {name} has no vector field, search is not supported" not in exc.message:
        raise AssertionError(("Unexpected vectorless rejection", name, exc.code))


def _check_rpc_database(request, metadata, database):
    headers = [value or "default" for key, value in metadata or () if key == "dbname"]
    assert headers == [database] and (request.db_name or database) == database, (headers, request.db_name, database)


@contextmanager
def _capture_create(client, database, name, *, single_attempt=False, expected_fields=None):
    handler = client._get_connection()
    reconnect = handler.reconnect
    calls, replies = [], []
    with ExitStack() as stack:

        def bind():
            stub = handler._stub
            send = stub.CreateCollection.future
            rpc = stack.enter_context(patch.object(stub, "CreateCollection", wraps=stub.CreateCollection))

            def checked_create(request, *args, **kwargs):
                _check_rpc_database(request, kwargs.get("metadata"), database)
                calls.append(request.collection_name)
                assert name and request.collection_name == name, calls
                if expected_fields is not None:
                    assert expected_fields, "Expected SDK rejection before CreateCollection"
                    schema = schema_pb2.CollectionSchema.FromString(request.schema)
                    assert schema.name == name and not schema.autoID and not schema.enable_dynamic_field
                    assert [(f.name, f.data_type, f.is_primary_key) for f in schema.fields] == expected_fields
                if single_attempt and len(calls) > 1:
                    pytest.fail(f"Unexpected CreateCollection retry for {database}.{name}")
                assert rpc.future.call_count == 1, calls
                reply = send(request, *args, **kwargs)
                replies.append(reply)
                return reply

            rpc.future.side_effect = checked_create
            return rpc

        def reconnect_and_bind(*args, **kwargs):
            result = reconnect(*args, **kwargs)
            captures.append(bind())
            return result

        # Resolve the current stub after prior reads and rebind before the SDK retries CreateCollection.
        captures = [bind()]
        stack.enter_context(patch.object(handler, "reconnect", new=reconnect_and_bind))
        yield calls, replies
        if not name:
            assert not any(rpc.mock_calls for rpc in captures)


def _check_create_refusal(replies, error, reason):
    # The negative case must reach CreateCollection, not fail in SDK setup or a subsequent RPC.
    assert len(replies) == 1, ("Expected one CreateCollection response", len(replies))
    status = replies[0].result()
    if status.code != 1100 or not re.search(rf"(?<!\w){re.escape(reason)}(?!\w)", status.reason):
        raise AssertionError(("Unexpected CreateCollection rejection", status.code))
    if error.code != status.code or error.message != status.reason:
        raise AssertionError(("SDK CreateCollection rejection mismatch", error.code))


def _watch_stubs(handler, monkeypatch, bind):
    wait_ready = handler._wait_for_channel_ready

    def ready_and_bind(*args, **kwargs):
        channel, stub = wait_ready(*args, **kwargs)
        # Reconnect publishes the replacement stub after channel setup returns.
        if stub is not handler._stub:
            bind(stub)
        return channel, stub

    bind(handler._stub)
    monkeypatch.setattr(handler, "_wait_for_channel_ready", ready_and_bind)


@contextmanager
def _capture_queries(client, *, probe_timestamps=None, rpc_durations=None, statuses=None, deadline=None):
    database = client._generate_call_context().get_db_name() or "default"
    calls = []
    with pytest.MonkeyPatch.context() as patches:

        def bind(stub):
            send = stub.Query

            def capture(request, *args, **kwargs):
                _check_rpc_database(request, kwargs.get("metadata"), database)
                start = time.monotonic() if rpc_durations is not None else None
                # Keep the SDK argument for the exact timeout assertion. Only a replay
                # needs a shorter transport timeout after the SDK's retry backoff.
                sdk_timeout = kwargs.get("timeout")
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    assert remaining > 0, (request.collection_name, "Query deadline expired before dispatch")
                    if calls:
                        kwargs["timeout"] = min(sdk_timeout, remaining)
                calls.append((request, sdk_timeout))
                try:
                    response = send(request, *args, **kwargs)
                finally:
                    if start is not None:
                        rpc_durations.append(time.monotonic() - start)
                if statuses is not None:
                    statuses.append(response.status)
                if probe_timestamps is not None and request.guarantee_timestamp == 0 and response is not None:
                    probe_timestamps.append(response.session_ts)
                return response

            patches.setattr(stub, "Query", capture)

        handler = client._get_connection()
        _watch_stubs(handler, patches, bind)
        if deadline is not None:
            # Timed Count probes check the SDK timeout at dispatch. Keep the same
            # backoff as PyMilvus, but do not sleep past the last possible retry.
            reader = copy(handler)
            query_once = handler.query.__wrapped__

            def timed_query(*args, **kwargs):
                delay = 0.01
                while True:
                    try:
                        return query_once(handler, *args, **kwargs)
                    except (grpc.RpcError, MilvusException) as exc:
                        if isinstance(exc, grpc.RpcError):
                            transient = exc.code() == grpc.StatusCode.UNAVAILABLE or (
                                exc.code() in (grpc.StatusCode.UNKNOWN, grpc.StatusCode.INTERNAL) and _lost_reply(exc)
                            )
                        else:
                            transient = exc.code == ErrorCode.RATE_LIMIT or exc.compatible_code == common_pb2.RateLimit
                        if not transient or time.monotonic() + delay >= deadline:
                            raise
                        time.sleep(delay)
                        delay = min(3, delay * 3)

            reader.query = timed_query
            patches.setattr(client, "_handler", reader)
        yield calls


@contextmanager
def _capture_search(handler, entry, target, *, iterator_replies=None, rejection_reason=None, rejection_code=1100):
    # Resolve the active stub after iterator setup and on each retry, since reconnect replaces it.
    if entry == "describe":
        method, rpc = "describe_collection", "DescribeCollection"
    elif entry == "hybrid":
        method, rpc = "_execute_hybrid_search", "HybridSearch"
    else:
        method, rpc = "_execute_search", "Search"
    execute = getattr(handler, method)
    requests_sent = []
    last_status = None
    # Bound retries and iterator pages at the stub so the SDK retry policy stays unchanged.
    deadline = time.monotonic() + 30

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            pytest.fail(f"{rpc} exceeded the search deadline for {target}")
        return left

    @contextmanager
    def transport_guard():
        try:
            yield
        except grpc.RpcError as exc:
            if rejection_reason is None:
                raise
            pytest.fail(f"{rpc} failed before the expected rejection: {exc.code()}")

    async def record_status(call):
        nonlocal last_status
        with transport_guard():
            response = await call
        remaining()
        last_status = response.status
        return response

    with ExitStack() as stack:
        watched = set()

        def observe(*args, **kwargs):
            stub = handler._async_stub if hasattr(handler, "_async_stub") else handler._stub
            if stub not in watched:
                send = getattr(stub, rpc)

                def capture(request, *args, **kwargs):
                    nonlocal last_status
                    db, name = target
                    _check_rpc_database(request, kwargs.get("metadata"), db)
                    assert request.collection_name == name, (rpc, name, request.collection_name)
                    if entry == "hybrid":
                        for branch in request.requests:
                            if (branch.db_name or db) != db or branch.collection_name != name:
                                pytest.fail(f"HybridSearch branch does not target {db}.{name}")
                    if rejection_reason is not None:
                        # A lost reply is not evidence that the server refused the first attempt.
                        if requests_sent and not (
                            last_status is not None
                            and (
                                last_status.code == ErrorCode.RATE_LIMIT
                                or last_status.error_code == common_pb2.RateLimit
                            )
                        ):
                            pytest.fail(
                                f"Unexpected {rpc} retry for {db}.{name} after code={getattr(last_status, 'code', None)}"
                            )
                        last_status = None
                    left = remaining()
                    timeout = kwargs.get("timeout")
                    kwargs["timeout"] = left if timeout is None else min(left, timeout)
                    index = len(requests_sent)
                    requests_sent.append(request)
                    with transport_guard():
                        response = send(request, *args, **kwargs)
                    if hasattr(handler, "_async_stub"):
                        return record_status(response)
                    remaining()
                    if rejection_reason is not None:
                        last_status = response.status
                    if iterator_replies is not None and response is not None:
                        page = response.results.search_iterator_v2_results
                        iterator_replies[index] = (response.session_ts, page.token, page.cursor, page.last_bound)
                    return response

                stack.enter_context(patch.object(stub, rpc, new=capture))
                watched.add(stub)
            return execute(*args, **kwargs)

        with patch.object(handler, method, new=observe):
            yield requests_sent
    assert requests_sent, entry
    if rejection_reason is not None:
        if not (
            last_status is not None
            and last_status.code == rejection_code
            and re.search(rf"(?<!\w){re.escape(rejection_reason)}(?!\w)", last_status.reason)
        ):
            raise AssertionError(("Unexpected search rejection", rejection_code, getattr(last_status, "code", None)))


def _check_rrf(request, *, k=60, strong=False):
    if strong:
        assert not request.use_default_consistency and request.consistency_level == common_pb2.Strong, request
        assert request.guarantee_timestamp == 0, request
    else:
        assert request.use_default_consistency, request
    rank = {pair.key: pair.value for pair in request.rank_params}
    assert len(rank) == len(request.rank_params) and rank["strategy"] == "rrf", rank
    assert rank["limit"] == "1" and rank.get("offset", "0") == "0", rank
    assert rank.get("round_decimal", "-1") == "-1", rank
    params = json.loads(rank["params"])
    assert params == {"k": k} and type(params["k"]) is int, params


def _check_search_input(
    request, name, entry, field, *, topk="1", vector=(1.0, 0.0), extra_vectors=(), output_fields=(), expr="", pks=(7,)
):
    assert request.collection_name == name and not request.partition_names
    assert tuple(request.output_fields) == output_fields and request.dsl == expr, request
    assert request.nq == (len(pks) if entry == "ids" else 1 + len(extra_vectors)), request
    params = {pair.key: pair.value for pair in request.search_params}
    assert len(params) == len(request.search_params), request
    assert params["topk"] == topk and params.get("offset", "0") == "0", params
    assert params.get("anns_field", "") == field, params
    assert params.get("ignore_growing", "False") == "False", params
    assert params.get("iterator", "False") == str(entry == "iterator"), params
    if entry == "iterator":
        assert params["search_iter_v2"] == "True" and params["search_iter_batch_size"] == topk, params
    metric = "L2" if entry in ("iterator", "hybrid", "struct") else ""
    assert params.get("metric_type", "") == metric, params
    assert json.loads(params["params"]) == ({"metric_type": metric} if metric else {}), params
    if entry == "ids":
        assert tuple(request.ids.int_id.data) == pks
    else:
        [probe] = common_pb2.PlaceholderGroup.FromString(request.placeholder_group).placeholders
        assert probe.tag == "$0" and probe.type == common_pb2.PlaceholderType.FloatVector, probe
        assert list(probe.values) == [struct.pack(f"<{len(v)}f", *v) for v in (vector, *extra_vectors)], probe


def _reject_id_search(client, name, pks, field, reason, *, code=1100):
    database = client._generate_call_context().get_db_name() or "default"
    with (
        _capture_search(
            client._get_connection(), "ids", (database, name), rejection_reason=reason, rejection_code=code
        ) as calls,
        pytest.raises(MilvusException) as rejected,
    ):
        client.search(name, ids=list(pks), limit=1, **({"anns_field": field} if field else {}))
    if rejected.value.code != code or not re.search(rf"(?<!\w){re.escape(reason)}(?!\w)", rejected.value.message):
        raise AssertionError(("Unexpected SearchByIDs rejection", code, rejected.value.code))
    for rpc in calls:
        _check_search_input(rpc, name, "ids", field, pks=pks)


@contextmanager
def _rejected_search(
    client, handler, name, entry, field="", *, vector=(1.0, 0.0), topk="1", unindexed=False, strong=False
):
    reason = (
        "field index of the field: emb is not loaded"
        if unindexed
        else f"collection {name} has no vector field, search is not supported"
    )
    database = client._generate_call_context().get_db_name() or "default"
    with (
        _capture_search(
            handler,
            entry,
            (database, name),
            rejection_code=2027 if unindexed else 1100,
            rejection_reason=reason,
        ) as requests_sent,
        pytest.raises(MilvusException) as error,
    ):
        yield error
    if unindexed:
        assert _emb_index_not_loaded(error.value), error.value
    else:
        assert_no_vector_error(error.value, name)
    for rpc in requests_sent:
        if entry == "hybrid":
            assert rpc.collection_name == name and not rpc.partition_names and not rpc.output_fields
            _check_rrf(rpc)
            [request] = rpc.requests
        else:
            request = rpc
        _check_search_input(request, name, entry, field, topk=topk, vector=vector)
        if strong:
            assert not rpc.use_default_consistency and rpc.consistency_level == common_pb2.ConsistencyLevel.Strong, rpc
            assert rpc.guarantee_timestamp == 0, rpc


def missing_evidence(reason):
    """An explicitly requested acceptance run must not pass with missing observations."""
    if os.getenv("VECTORLESS_REQUIRE_EVIDENCE") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


@pytest.fixture(scope="module")
def minio_env(request):
    import certifi
    import urllib3
    from minio import Minio

    # Use the shared CI settings, but redact credentials before the first storage call.
    cfg = get_minio_config(
        minio_host=request.config.getoption("--minio_host"), minio_bucket=request.config.getoption("--minio_bucket")
    )
    for key in ("access_key", "secret_key"):
        cfg[key] = _Sensitive(cfg[key])
    # A lost PUT or DELETE reply must not cause a second write behind the ownership checks.
    pool = urllib3.PoolManager(
        retries=False,
        maxsize=10,
        timeout=urllib3.util.Timeout(total=60),
        cert_reqs="CERT_REQUIRED",
        ca_certs=os.getenv("SSL_CERT_FILE") or certifi.where(),
    )
    request.addfinalizer(pool.clear)
    with _StorageOperation("connect"):
        storage = Minio(
            cfg["address"],
            access_key=cfg["access_key"],
            secret_key=cfg["secret_key"],
            secure=cfg["secure"],
            http_client=pool,
        )
        accessible = storage.bucket_exists(cfg["bucket"])
    assert accessible, "MinIO bucket not accessible"
    return storage, cfg


def _validate_diagnostic_url(url):
    endpoint = _split_endpoint(url)
    if (
        endpoint.port == 0
        or endpoint.netloc.endswith(":")
        or endpoint.scheme != "https"
        or not endpoint.hostname
        or endpoint.username is not None
        or endpoint.query
        or endpoint.fragment
        or "\\" in url
    ):
        pytest.fail("Diagnostics require a valid HTTPS endpoint", pytrace=False)


class _DiagnosticCertificateError(requests.exceptions.SSLError):
    """Peer verification failed before the HTTP request could be sent."""


def _certificate_failure(exc):
    # Inspect only the transport's cause, never the surrounding exception context.
    cause = exc.args[0] if exc.args else None
    if isinstance(cause, urllib3.exceptions.MaxRetryError):
        cause = cause.reason
    if isinstance(cause, urllib3.exceptions.SSLError) and cause.args:
        cause = cause.args[0]
    return isinstance(cause, (ssl.SSLCertVerificationError, urllib3.util.ssl_match_hostname.CertificateError))


class _DeadlineAdapter(requests.adapters.HTTPAdapter):
    """One private session per call. Bound status line, headers and body with one deadline."""

    deadline = None
    expired = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.finished = threading.Event()
        self.worker = None

    @staticmethod
    def _resolve(host, port, family, deadline):
        # getaddrinfo ignores socket timeouts. Only isolate hostname lookups, never the HTTP request.
        import subprocess
        import sys
        from ipaddress import ip_address

        try:
            ip_address(host)
        except ValueError:
            pass
        else:
            return socket.getaddrinfo(host, port, family, socket.SOCK_STREAM, 0, socket.AI_NUMERICHOST)

        lookup = """
import json, socket, sys
host, port, family = json.load(sys.stdin)
try:
    print(json.dumps(socket.getaddrinfo(host, port, family, socket.SOCK_STREAM)))
except socket.gaierror as exc:
    print(json.dumps(exc.errno))
"""
        # Do not inherit test credentials. Keep the system resolver's search and retry options.
        env = {key: os.environ[key] for key in ("LOCALDOMAIN", "RES_OPTIONS", "HOSTALIASES") if key in os.environ}
        with subprocess.Popen(
            [sys.executable, "-I", "-S", "-c", lookup],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=env,
        ) as child:
            try:
                output, _ = child.communicate(
                    json.dumps([host, port, family]).encode(), timeout=max(0, deadline - time.monotonic())
                )
            except subprocess.TimeoutExpired:
                raise TimeoutError("DNS deadline expired") from None
            finally:
                if child.returncode is None:
                    child.kill()
        if child.returncode:
            raise socket.gaierror(socket.EAI_FAIL, "Resolver process failed")
        addresses = json.loads(output)
        if isinstance(addresses, int):
            raise socket.gaierror(addresses, "Name resolution failed")
        return [(af, kind, proto, canon, tuple(address)) for af, kind, proto, canon, address in addresses]

    def get_connection_with_tls_context(self, *args, **kwargs):
        pool = super().get_connection_with_tls_context(*args, **kwargs)
        if self.deadline is None:
            return pool
        adapter = self

        class Connection(pool.ConnectionCls):
            def _new_conn(self):
                # urllib3 normally gives every resolved address the full connect timeout.
                # Leave proxy-specific dialers (e.g. SOCKS) in charge of their own resolution.
                import sys

                from urllib3 import exceptions as errors
                from urllib3.connection import HTTPConnection
                from urllib3.util.connection import allowed_gai_family

                if getattr(super()._new_conn, "__func__", None) is not HTTPConnection._new_conn:
                    return super()._new_conn()

                def remaining():
                    left = adapter.deadline - time.monotonic()
                    if left <= 0:
                        raise errors.ConnectTimeoutError(self, "Connection deadline expired")
                    return min(self.timeout, left)

                try:
                    remaining()
                    addresses = adapter._resolve(self._dns_host, self.port, allowed_gai_family(), adapter.deadline)
                    remaining()
                except TimeoutError as exc:
                    raise errors.ConnectTimeoutError(self, "DNS deadline expired") from exc
                except socket.gaierror as exc:
                    if hasattr(errors, "NameResolutionError"):
                        raise errors.NameResolutionError(self.host, self, exc) from exc
                    raise errors.NewConnectionError(self, "Name resolution failed") from exc
                error = None
                for family, kind, proto, _, address in addresses:
                    with ExitStack() as stack:
                        try:
                            sock = stack.enter_context(socket.socket(family, kind, proto))
                            for option in self.socket_options or ():
                                sock.setsockopt(*option)
                            if self.source_address:
                                sock.bind(self.source_address)
                            sock.settimeout(remaining())
                            sock.connect(address)
                            sock.settimeout(remaining())  # TLS handshake
                        except OSError as exc:
                            error = exc
                            continue
                        sys.audit("http.client.connect", self, self.host, self.port)
                        stack.pop_all()
                        return sock
                if isinstance(error, TimeoutError):
                    raise errors.ConnectTimeoutError(self, "Connection timed out") from error
                raise errors.NewConnectionError(self, "Connection failed") from error

            def request(self, *args, **kwargs):
                # DNS and TLS setup can exhaust the budget before the first application byte.
                if self.sock is None:
                    self.connect()
                remaining = adapter.deadline - time.monotonic()
                if remaining <= 0:
                    from urllib3.exceptions import ConnectTimeoutError

                    raise ConnectTimeoutError("Deadline exceeded before dispatch")
                self.timeout = remaining
                self.sock.settimeout(remaining)
                return super().request(*args, **kwargs)

            def getresponse(self):
                sock = self.sock

                def interrupt():
                    if adapter.finished.wait(max(0, adapter.deadline - time.monotonic())):
                        return
                    adapter.expired = True
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

                worker = threading.Thread(target=interrupt, name="nightly-diagnostic-deadline")
                worker.start()
                adapter.worker = worker
                return super().getresponse()

        pool.ConnectionCls = Connection
        return pool

    def close(self):
        self.finished.set()
        if self.worker is not None:
            self.worker.join()
        super().close()


def _diagnostic_request(method, url, **kwargs):
    _validate_diagnostic_url(url)
    adapter = _DeadlineAdapter()
    adapter.deadline = time.monotonic() + kwargs["timeout"]
    try:
        with requests.Session() as session:
            session.trust_env = False
            session.mount("https://", adapter)
            response = session.request(
                method, url, allow_redirects=False, verify=os.getenv("REQUESTS_CA_BUNDLE") or True, **kwargs
            )
            if time.monotonic() >= adapter.deadline:
                raise requests.ReadTimeout("Diagnostic response deadline expired")
    except requests.RequestException as exc:
        # Keep timeout and connection error types for lease cleanup without retaining transport frames.
        error_type = requests.ReadTimeout if adapter.expired else type(exc)
        if isinstance(exc, requests.exceptions.SSLError) and _certificate_failure(exc):
            error_type = _DiagnosticCertificateError
    else:
        if 300 <= response.status_code < 400:
            pytest.fail("Unexpected diagnostic redirect", pytrace=False)
        if response.status_code >= 400:
            raise requests.HTTPError(f"Diagnostic HTTP status {response.status_code}", response=response)
        return response
    raise error_type("Diagnostic transport failed")


def evidence_setting(key):
    """Ordinary CI has SDK access. Diagnostic runs can require all additional evidence."""
    value = os.getenv(key)
    if os.getenv("VECTORLESS_REQUIRE_EVIDENCE") == "1" and not value:
        pytest.fail(f"Missing required evidence setting: {key}")
    return value


def check_versions(server=None):
    sdk_pin = evidence_setting("VECTORLESS_EXPECTED_SDK_VERSION")
    if sdk_pin is not None:
        assert pymilvus.__version__ == sdk_pin
    if server is not None:
        server_pin = evidence_setting("VECTORLESS_EXPECTED_SERVER_VERSION")
        if server_pin is not None:
            assert server == server_pin


def record_index_baseline(client, record_property):
    server = _bounded_server_version(client, detail=True)
    commit = server["git_commit"]
    record_property("server_commit", commit)


@contextmanager
def _check_query(
    client,
    name,
    expr,
    projection,
    limit=None,
    *,
    ignore_growing=False,
    partitions=(),
    timeout=None,
    statuses=None,
    expect_timeout=False,
):
    projection = list(projection)
    durations = []
    deadline = time.monotonic() + timeout if timeout is not None else None
    with _capture_queries(
        client, rpc_durations=durations if timeout is not None else None, statuses=statuses, deadline=deadline
    ) as calls:
        yield durations
        if deadline is not None and not expect_timeout:
            assert time.monotonic() < deadline, (name, "Query exceeded total timeout", timeout, durations)
    assert calls, expr
    if timeout is not None:
        assert len(durations) == len(calls)
    for rpc, rpc_timeout in calls:
        if timeout is not None:
            assert rpc_timeout == pytest.approx(timeout)
        assert rpc.collection_name == name and tuple(rpc.partition_names) == partitions
        assert rpc.expr == expr and list(rpc.output_fields) == projection, rpc
        assert not rpc.use_default_consistency and rpc.consistency_level == common_pb2.Strong
        assert rpc.guarantee_timestamp == 0
        options = {param.key: param.value for param in rpc.query_params}
        assert len(options) == len(rpc.query_params), rpc
        assert options.get("ignore_growing", "False") == str(ignore_growing), rpc
        assert "iterator" not in options and options.get("offset", "0") == "0", rpc
        assert options.get("limit") == (str(limit) if limit is not None else None), rpc


def _rejected_query(client, name, expr, field, reason, *, limit=None):
    deadline = time.monotonic() + 30
    reader = _bounded_reader(client, name, deadline, "query")
    statuses = []
    with (
        _check_query(reader, name, expr, [field], limit=limit, statuses=statuses),
        pytest.raises(MilvusException) as rejected,
    ):
        options = {} if limit is None else {"limit": limit}
        reader.query(name, filter=expr, output_fields=[field], consistency_level="Strong", **options)
    assert time.monotonic() < deadline and statuses, (name, field, "Missing or late query rejection")
    for prior in statuses[:-1]:
        assert prior.code == ErrorCode.RATE_LIMIT or prior.error_code == common_pb2.RateLimit, prior.code
    status = statuses[-1]
    if status.code != 1100 or not re.search(rf"(?<!\w){re.escape(reason)}(?!\w)", status.reason):
        raise AssertionError((name, field, "Unexpected query rejection", status.code))
    if rejected.value.code != status.code or rejected.value.message != status.reason:
        raise AssertionError((name, field, "SDK query rejection mismatch", rejected.value.code))
    return rejected.value


def _check_dropped_projection(client, name, field):
    _rejected_query(client, name, "id >= 0", field, f"field {field} not exist", limit=1)


def _iterator_rows(client, name, expr, batch_size, max_rows, **options):
    projection = options.get("output_fields", [])
    if "output_fields" in options:
        options["output_fields"] = projection.copy()
    seen = []
    collection = client.describe_collection(name)
    collection_id = str(collection["collection_id"])
    probe_timestamps = []
    timestamps = set()

    def check_iterator(calls, expr, projection, limit, initializing=False):
        for rpc, _ in calls:
            assert rpc.collection_name == name and not rpc.partition_names
            # PyMilvus can delegate iterator consistency to the collection default.
            level = collection["consistency_level"] if rpc.use_default_consistency else rpc.consistency_level
            assert level == common_pb2.Strong, rpc
            assert rpc.expr == expr and list(rpc.output_fields) == projection, rpc
            options = {param.key: param.value for param in rpc.query_params}
            assert len(options) == len(rpc.query_params) and options.get("collection_id") == collection_id, rpc
            assert options.get("ignore_growing") == "False", rpc
            assert options.get("iterator") == "True" and options.get("offset", "0") == "0", rpc
            assert options.get("limit") == str(limit), rpc
            if initializing:
                assert rpc.guarantee_timestamp == 0, rpc
            else:
                timestamps.add(rpc.guarantee_timestamp)
        calls.clear()

    with (
        _capture_queries(client, probe_timestamps=probe_timestamps) as calls,
        closing(
            client.query_iterator(name, filter=expr, batch_size=batch_size, consistency_level="Strong", **options)
        ) as iterator,
    ):
        # PyMilvus opens a snapshot with an empty projection before fetching data pages.
        assert calls and probe_timestamps and probe_timestamps[-1] > 0
        snapshot = probe_timestamps[-1]
        check_iterator(calls, expr, [], 1, initializing=True)
        while True:
            page = iterator.next()
            cursor = expr
            if seen:
                cursor = f"id > {seen[-1]['id']}"
                if expr:
                    cursor += f" and ({expr})"
            check_iterator(calls, cursor, projection, batch_size)
            assert isinstance(page, list), page
            if not page:
                break
            assert len(page) <= batch_size
            assert all(type(row["id"]) is int for row in page), page
            seen.extend(page)
            assert len(seen) <= max_rows
    assert timestamps == {snapshot}, (timestamps, snapshot)
    assert all(left["id"] < right["id"] for left, right in pairwise(seen)), seen
    return seen


def _timed_write(client, operation, name, rows, *, timeout, **options):
    # A cold cache or a 109 can trigger DescribeCollection before the next write.
    # Retain the SDK's schema refresh, but never replay an ambiguous mutation.
    deadline = time.monotonic() + timeout
    database = client._generate_call_context().get_db_name() or "default"
    writer = _bounded_reader(client, name, deadline, "describe_collection", retry_until_deadline=True)
    handler = writer._get_connection()
    method = {"insert": "insert_rows", "upsert": "upsert_rows"}[operation]
    setattr(handler, method, getattr(handler, method).__wrapped__.__get__(handler))
    stub = handler._stub = copy(handler._stub)

    def bounded(send, request, *args, **kwargs):
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name
        with _operation_budget(name, operation, deadline) as remaining:
            kwargs["timeout"] = min(remaining, kwargs["timeout"])
            return send(request, *args, **kwargs)

    for rpc in ("DescribeCollection", operation.capitalize()):
        setattr(stub, rpc, partial(bounded, getattr(stub, rpc)))
    return getattr(writer, operation)(name, rows, timeout=timeout, **options)


def _check_write(ack, operation, expected_ids):
    count = ack[f"{operation}_count"]
    assert type(count) is int and count == len(expected_ids), ack
    ids = ack["ids"]
    assert len(ids) == count, ack
    assert all(type(pk) is int and pk == want for pk, want in zip(ids, expected_ids, strict=True)), ack


def _send_schema_ddl(calls, send, request, *args, database, deadline, submit=None, **kwargs):
    # Only an unsupported Alter can justify a second send through the legacy Add RPC.
    if calls and not (len(calls) == 1 and calls[0][1] and hasattr(request, "schema")):
        pytest.fail(f"Unexpected schema replay for {request.collection_name}")
    _check_rpc_database(request, kwargs.get("metadata"), database)
    if deadline is not None:
        # The SDK forwards the original timeout to the legacy Add after an unsupported Alter.
        left = deadline - time.monotonic()
        assert left > 0, (request.collection_name, "Schema DDL timed out before dispatch")
        kwargs["timeout"] = min(left, kwargs.get("timeout") or left)
    fallback = False
    try:
        dispatch = send if submit is None else submit
        response = dispatch(request, *args, **kwargs)
        if deadline is not None:
            assert time.monotonic() < deadline, (request.collection_name, "Late schema DDL response")
        status = getattr(response, "alter_status", response)
        if hasattr(response, "alter_status"):
            fallback = (
                status.code == 1100 or status.error_code == common_pb2.IllegalArgument
            ) and "alter collection schema operation is not supported for external collection" in status.reason
        return response
    except grpc.RpcError as error:
        fallback = error.code() == grpc.StatusCode.UNIMPLEMENTED
        raise
    finally:
        calls.append((request, fallback and not hasattr(request, "schema")))


def _check_field_add_request(request, name, field, kind, dim):
    assert request.collection_name == name
    if hasattr(request, "schema"):
        spec = schema_pb2.FieldSchema.FromString(request.schema)
    else:
        add = request.action.add_request
        [info] = add.field_infos
        assert not add.func_schema and not info.index_name and not info.extra_params
        spec = info.field_schema
    assert spec.name == field and spec.data_type == kind and spec.nullable, spec
    assert spec.default_value.WhichOneof("data") is None, spec
    params = {pair.key: pair.value for pair in spec.type_params}
    assert len(params) == len(spec.type_params)
    assert params.get("dim") == (str(dim) if dim is not None else None), spec


@contextmanager
def _check_field_add(client, name, field, kind, dim=None, *, local=False, rejection=None, timeout=None):
    calls = []
    statuses = []
    deadline = time.monotonic() + 30 if rejection is not None else None
    if timeout is not None:
        deadline = time.monotonic() + timeout
    database = client._generate_call_context().get_db_name() or "default"

    def observe(send, request, *args, **kwargs):
        response = _send_schema_ddl(calls, send, request, *args, database=database, deadline=deadline, **kwargs)
        if rejection is not None:
            statuses.append(getattr(response, "alter_status", response))
        return response

    with pytest.MonkeyPatch.context() as patches:

        def bind(stub):
            for method in ("AlterCollectionSchema", "AddCollectionField"):
                patches.setattr(stub, method, partial(observe, getattr(stub, method)))

        _watch_stubs(client._get_connection(), patches, bind)
        yield

    if local:
        assert not calls, calls
        return
    assert calls, field
    for request, _ in calls:
        _check_field_add_request(request, name, field, kind, dim)
    if rejection is not None:
        assert time.monotonic() < deadline and statuses and not calls[-1][1], (name, field, "Missing or late rejection")
        status = statuses[-1]
        if status.code != 1100 or not re.search(rf"(?<!\w){rejection}(?!\w)", status.reason):
            raise AssertionError((name, field, "AddField rejection mismatch", status.code))


def _check_scalar_write_request(request, row):
    """Check the submitted row even when a schema conflict prevents readback."""
    assert request.num_rows == 1 and not getattr(request, "partial_update", False)
    fields = {field.field_name: field for field in request.fields_data}
    assert len(fields) == len(request.fields_data)
    assert fields["id"].type == DataType.INT64 and fields["score"].type == DataType.INT32
    assert fields["tag"].type == DataType.VARCHAR
    assert list(fields["id"].scalars.long_data.data) == [row["id"]]
    assert list(fields["score"].valid_data) == [True]
    assert list(fields["score"].scalars.int_data.data) == [row["score"]]
    assert list(fields["tag"].scalars.string_data.data) == [row["tag"]]
    for key in fields.keys() - row.keys():
        assert list(fields[key].valid_data) == [False], key
    return fields


def _check_single_mutation_response(response, target, *, insert_id=None):
    if not (response.status.code or response.status.error_code):
        assert list(response.succ_index) == [0] and not response.err_index, response
        return
    if response.status.code == 109:
        assert response.status.error_code == common_pb2.SchemaMismatch, response
        assert list(response.err_index) == [0], response
        # Only a WAL rejection of Insert retains the prefilled input row and its ID.
        if insert_id is not None and response.insert_cnt == 1:
            assert list(response.succ_index) == [0] and list(response.IDs.int_id.data) == [insert_id], response
            assert not (response.upsert_cnt or response.delete_cnt or response.update_cnt), response
            return
        assert not response.IDs.ByteSize(), response
    elif response.status.code == 1100 and insert_id is None:
        # A dropped-field rejection occurs before Upsert assigns IDs. Do not
        # classify a malformed reply as the known schema-race failure.
        assert response.status.error_code == common_pb2.IllegalArgument, response
        assert list(response.err_index) == [0] and not response.IDs.ByteSize(), response
    if (
        response.insert_cnt
        or response.upsert_cnt
        or response.delete_cnt
        or response.update_cnt
        or response.succ_index
        or response.timestamp
    ):
        pytest.fail(f"Rejected mutation with success evidence for {target}: {response}")


def _check_delete(ack, expected):
    count = ack["delete_count"]
    assert type(count) is int and count == expected, ack


def _assert_count(result, expected):
    assert result == [{"count(*)": expected}] and type(result[0]["count(*)"]) is int, result


async def _await_rpc(operation, *, timeout=30):
    # Keep the outer deadline separate from the SDK timeout, which overrides retry_times=0.
    deadline = time.monotonic() + timeout
    try:
        result = await asyncio.wait_for(operation, timeout=timeout)
    except Exception:
        # A late rejection cannot satisfy a negative test or authorize a read retry.
        if time.monotonic() >= deadline:
            raise TimeoutError("Async RPC failed after its deadline") from None
        raise
    if time.monotonic() >= deadline:
        raise TimeoutError("Async RPC returned after its deadline")
    return result


async def _async_sdk_read(client, target, method, *, deadline=None, **options):
    name, database = target["name"], target["db"]
    metadata_read = method not in ("get", "query")
    limit = time.monotonic() + (10 if metadata_read else 30)
    deadline = limit if deadline is None else min(deadline, limit)

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"Async {method} deadline exceeded for {name}")
        return left

    # wait_for cannot cancel a nested RPC synchronously when the event loop wakes late.
    # Guard the private stub so SDK retries and cold-cache lookups share the same budget.
    def send(rpc, request, *, timeout=None, metadata=None, **kwargs):
        assert (client._generate_call_context().get_db_name() or "default") == database
        _check_rpc_database(request, metadata, database)
        assert request.collection_name == name, (method, name, request.collection_name)
        left = remaining()
        return rpc(request, timeout=left if timeout is None else min(left, timeout), metadata=metadata, **kwargs)

    async def read():
        handler = copy(await client._get_connection())
        stub = handler._async_stub
        handler._async_stub = SimpleNamespace(
            **{
                rpc: partial(send, getattr(stub, rpc))
                for rpc in ("GetLoadState", "GetLoadingProgress", "DescribeIndex", "DescribeCollection", "Query")
                if hasattr(stub, rpc)
            }
        )
        reader = copy(client)
        reader._handler = handler
        # Numeric SDK timeouts override retry_times=0 on get/query. Clamp only their wire calls.
        if metadata_read:
            options["timeout"] = remaining()
        return await getattr(reader, method)(name, **options)

    budget = remaining()
    return await _await_rpc(read(), timeout=budget)


def _bounded_async_read(handler, name, method, deadline):
    read = getattr(handler, method).__wrapped__

    async def progress(*args, timeout=None, **kwargs):
        read_deadline = min(deadline, time.monotonic() + timeout) if timeout is not None else deadline
        for attempt in range(3):
            remaining = read_deadline - time.monotonic()
            assert remaining > 0, (name, method, "Operation timed out")
            try:
                result = await read(handler, *args, timeout=remaining, **kwargs)
            except (grpc.RpcError, MilvusException) as exc:
                transient = (
                    exc.code() == grpc.StatusCode.UNAVAILABLE
                    if isinstance(exc, grpc.RpcError)
                    else exc.code == ErrorCode.RATE_LIMIT or exc.compatible_code == common_pb2.RateLimit
                )
                if not transient or attempt == 2 or time.monotonic() >= read_deadline:
                    raise
                await asyncio.sleep(min(0.1, max(0, read_deadline - time.monotonic())))
            else:
                assert time.monotonic() < read_deadline, (name, method, "Operation timed out")
                return result

    return progress


def _create_index_once(client, name, indexes, *, timeout=180):
    # Keep retries for read-only build polling, but never resubmit an ambiguous CreateIndex.
    deadline = time.monotonic() + timeout
    client = copy(client)
    handler = _bounded_handler(client._get_connection(), name, deadline)
    create = handler.create_index.__wrapped__

    def submit(collection_name, *args, timeout, **kwargs):
        # MilvusClient passes the original timeout to every index in the batch.
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, "Index readiness timed out")
        return create(handler, collection_name, *args, timeout=min(timeout, remaining), **kwargs)

    handler.create_index = submit
    client._handler = handler
    with _operation_budget(name, "create_index", deadline) as remaining:
        client.create_index(name, indexes, timeout=remaining)


def _compact_once(client, name, collection_id, *, is_l0=False, deadline=None, source_ids=()):
    # A numeric timeout enables SDK retries even with retry_times=0. Keep the
    # SDK request construction and legacy lookup, but never retry a lost reply.
    if deadline is None:
        deadline = time.monotonic() + 90
    assert collection_id > 0, collection_id
    database = client._generate_call_context().get_db_name() or "default"
    writer = copy(client)
    handler = copy(client._get_connection())
    # The legacy fallback can issue DescribeCollection and a second request by ID.
    # Neither may start after the original deadline or change the shared stub.
    handler._stub = copy(handler._stub)

    manual = handler._stub.ManualCompaction
    describe = handler._stub.DescribeCollection
    fallback_id = 0

    def bounded(send, request, **kwargs):
        assert (client._generate_call_context().get_db_name() or "default") == database
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name, (name, request.collection_name)
        with _operation_budget(name, "compact", deadline) as left:
            kwargs["timeout"] = left
            return send(request, **kwargs)

    def lookup(request, **kwargs):
        nonlocal fallback_id
        reply = bounded(describe, request, **kwargs)
        if not (reply.status.code or reply.status.error_code):
            assert reply.collectionID == collection_id, (name, collection_id, reply.collectionID)
            assert (reply.db_name or database) == database
            assert (reply.collection_name or name) == (reply.schema.name or name) == name
            fallback_id = collection_id
        return reply

    def submit(request, **kwargs):
        assert request.collectionID == fallback_id, (name, fallback_id, request.collectionID)
        if source_ids:
            request.segment_ids.extend(sorted(source_ids))
        reply = bounded(manual, request, **kwargs)
        if reply.status.error_code == common_pb2.CollectionNameNotFound:
            # Only an unambiguous name lookup failure permits a second submission by ID.
            assert reply.status.code in (0, 100), reply.status.code
            assert reply.compactionID <= 0 and not reply.compactionPlanCount, reply
        if source_ids and reply.status.code:
            assert not reply.compactionID and not reply.compactionPlanCount, reply
        return reply

    handler._stub.ManualCompaction = submit
    handler._stub.DescribeCollection = lookup
    handler.compact = handler.compact.__wrapped__.__get__(handler)
    writer._handler = handler
    with _operation_budget(name, "compact", deadline) as remaining:
        return writer.compact(name, is_l0=is_l0, timeout=remaining)


def _emb_index_not_loaded(error):
    return (
        error.code == 2027
        and re.search(r"(?<!\w)field index of the field: emb is not loaded(?!\w)", error.message) is not None
    )


def _check_index_names(actual, expected):
    assert isinstance(actual, list), actual
    assert sorted(actual) == sorted(expected), (actual, expected)


def _check_index_definition(client, name, field, kind, metric=None):
    deadline = time.monotonic() + 120
    reader = _bounded_reader(client, name, deadline, "describe_index")
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, field, "index wait timed out")
        info = reader.describe_index(name, field, timeout=min(10, remaining))
        assert time.monotonic() < deadline, (name, field, "index wait timed out", info)
        assert info and info["field_name"] == info["index_name"] == field, info
        assert info["index_type"] == kind, info
        if metric is not None:
            assert info["metric_type"] == metric, info
        if kind == "IVF_FLAT":
            assert info["nlist"] == "1", info
        if info["state"] == "Finished":
            return
        assert info["state"] == "InProgress", info
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))


def _metadata_reader(client, name, *methods, timeout=10):
    return _bounded_reader(client, name, time.monotonic() + timeout, *methods, retry_until_deadline=True)


def _read_metadata(operation, name, *args, timeout=10, **kwargs):
    # GetLoadState can issue GetLoadingProgress as part of the same logical read.
    method = operation.__name__
    reads = (method, "get_loading_progress") if method == "get_load_state" else (method,)
    reader = _metadata_reader(operation.__self__, name, *reads, timeout=timeout)
    return getattr(reader, method)(name, *args, timeout=timeout, **kwargs)


def _check_rejection_metadata(client, name, before, *, indexes=()):
    after = _read_metadata(client.describe_collection, name)
    assert after["collection_id"] == before["collection_id"]
    assert after["fields"] == before["fields"]
    assert after.get("functions") == before.get("functions")
    _check_index_names(_read_metadata(client.list_indexes, name), indexes)


def _check_drop_rejection(client, name, field, *, key=None, collection_id=None):
    # A local validation error or a rejection for another field cannot prove this Drop was refused.
    database = client._generate_call_context().get_db_name() or "default"
    writer = copy(client)
    handler = writer._handler = copy(client._get_connection())
    stub = handler._stub = copy(handler._stub)
    index = collection_id is not None
    method = "DropIndex" if index else "AlterCollectionSchema"
    send = getattr(stub, method)
    if index:
        reason = rf"vector index cannot be dropped on loaded collection: {collection_id}"
    else:
        reason = rf'cannot drop {key} key field(?:: {re.escape(field)}| "{re.escape(field)}")'
    replies = []

    def submit(request, *args, **kwargs):
        assert not replies, (method, name, "unexpected replay")
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name
        assert (request.index_name if index else request.action.drop_request.field_name) == field
        response = send(request, *args, **kwargs)
        status = response if index else response.alter_status
        if status.code != 1100 or not re.search(rf"(?<!\w){reason}(?!\w)", status.reason):
            raise AssertionError((method, name, field, "unexpected rejection", status.code))
        replies.append(status)
        return response

    setattr(stub, method, submit)
    with _operation_budget(name, method, time.monotonic() + 30) as remaining:
        with pytest.raises(MilvusException) as rejected:
            if index:
                _submit_once(writer, "drop_index", name, index_name=field, timeout=remaining)
            else:
                handler.alter_collection_schema = handler.alter_collection_schema.__wrapped__.__get__(handler)
                writer.drop_collection_field(name, field_name=field, timeout=remaining)
    assert len(replies) == 1, (method, name, "missing RPC response")
    if rejected.value.code != 1100 or rejected.value.message != replies[0].reason:
        raise AssertionError((method, name, field, "SDK rejection mismatch", rejected.value.code))


def _rejected_submission(client, name, code, reason, *, load_fields=None, indexes=None, timeout=180):
    # The SDK also raises MilvusException while polling. Only the submission may supply this rejection.
    database = client._generate_call_context().get_db_name() or "default"
    writer = copy(client)
    handler = writer._handler = copy(client._get_connection())
    stub = handler._stub = copy(handler._stub)
    method = "LoadCollection" if indexes is None else "CreateIndex"
    send = stub.LoadCollection if indexes is None else stub.CreateIndex.future
    replies = []

    def submit(request, *args, **kwargs):
        assert not replies, (name, method, "unexpected resubmission")
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name, (method, name)
        if indexes is None:
            assert not request.refresh, name
            assert list(request.load_fields) == (load_fields or []), name
        else:
            assert request.field_name == "content", name
            assert [p.value for p in request.extra_params if p.key == "index_type"] == ["INVERTED"], name
        response = send(request, *args, **kwargs)
        status = response if indexes is None else response.result()
        if status.code != code or not re.search(r"(?<!\w)" + re.escape(reason) + r"(?!\w)", status.reason):
            raise AssertionError((name, method, "expected submission rejection", code, status.code, status.error_code))
        replies.append(status)
        return response

    with pytest.raises(MilvusException) as rejected:
        if indexes is None:
            stub.LoadCollection = submit
            options = {} if load_fields is None else {"load_fields": load_fields}
            _load_once(writer, name, timeout=timeout, **options)
        else:
            stub.CreateIndex = SimpleNamespace(future=submit)
            _create_index_once(writer, name, indexes, timeout=timeout)
    assert len(replies) == 1, (name, method, "no submission response")
    error = rejected.value
    if error.code != code or error.message != replies[0].reason:
        raise AssertionError((name, method, "SDK rejection mismatch", code, error.code))
    return error


def _load_once(client, name, *, timeout=180, **options):
    operation = client.load_partitions if "partition_names" in options else client.load_collection
    _wait_for_ready(operation, name, timeout=timeout, **options)


def _release_and_verify(client, name, *, partition=None):
    # A repeated load can succeed even if the original data never left the serving view.
    if partition is None:
        _wait_for_ready(client.release_collection, name, timeout=120)
    else:
        _wait_for_ready(client.release_partitions, name, [partition], timeout=120)
    reader = _bounded_reader(client, name, time.monotonic() + 10, "get_load_state", "get_loading_progress")
    state = reader.get_load_state(name, partition_name=partition)
    assert state["state"] == LoadState.NotLoad, (name, state)


def _wait_for_sealed_ids(client, name, count):
    deadline = time.monotonic() + 120
    expected = list(range(count))
    reader = _bounded_reader(client, name, deadline, "query")
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, "sealed handoff timed out", count)
        with _check_query(reader, name, "id >= 0", ["id"], ignore_growing=True):
            rows = reader.query(
                name,
                filter="id >= 0",
                output_fields=["id"],
                consistency_level="Strong",
                ignore_growing=True,
                timeout=remaining,
            )
        assert all(type(row["id"]) is int for row in rows), rows
        ids = sorted(row["id"] for row in rows)
        assert time.monotonic() < deadline, (name, "sealed handoff timed out", count)
        if ids == expected:
            return
        assert len(ids) == len(set(ids)) and set(ids).issubset(expected), (name, ids)
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))


def _check_total(client, name, expected):
    result = client.query(name, filter="", output_fields=["count(*)"], consistency_level="Strong")
    _assert_count(result, expected)


def _check_json_rows(actual, expected):
    # Python equality treats true, 1 and 1.0 as interchangeable, even inside nested arrays.
    assert actual == expected
    assert json.dumps(actual, sort_keys=True, allow_nan=False) == json.dumps(expected, sort_keys=True, allow_nan=False)


def _check_ledger_rows(actual, expected, context=None):
    assert actual == expected, context
    for row in actual:
        assert type(row["id"]) is int, row
        if row.get("score") is not None:
            assert type(row["score"]) is int, row
        if "bucket" in row:
            assert type(row["bucket"]) is int, row
        if row.get("emb") is not None:
            assert all(isinstance(x, (float, np.float32)) for x in row["emb"]), row


def _get_strong_by_int_ids(client, name, ids, fields, *, strict_float32=False):
    expr = f"id in [{','.join(map(str, ids))}]"
    with _check_query(client, name, expr, fields):
        return client.get(
            name, ids=ids.copy(), output_fields=fields.copy(), consistency_level="Strong", strict_float32=strict_float32
        )


def _check_strong_rows(client, name, expected, expr="id >= 0"):
    fields = list(expected[0])
    with _check_query(client, name, expr, fields):
        actual = read_rows(client, name, fields.copy(), expr, strict_float32="emb" in fields)
    _check_ledger_rows(actual, expected, (name, expr))


def _send_concurrent_query(send, request, *args, **kwargs):
    try:
        return send(request, *args, **kwargs)
    except grpc.RpcError as exc:
        # A retry after transport cancellation cannot establish that the original read survived.
        if exc.code() == grpc.StatusCode.CANCELLED:
            trace = dict(kwargs.get("metadata") or ()).get("client-request-id")
            raise AssertionError((request.collection_name, request.expr, trace, exc.code())) from None
        raise


def _worker_results(futures, *, timeout, error=None):
    """Collect independent worker failures before reporting them on the test thread."""
    done, pending = wait(futures, timeout=timeout)
    errors = [error] if error is not None else []
    if pending:
        errors.append(TimeoutError(f"{len(pending)} worker(s) still running after {timeout}s"))
        # The enclosing executor already joins running workers. Retain their errors
        # without accepting a late result as success.
        finished, _ = wait([future for future in pending if future.running()])
        done.update(finished)
        done.update(future for future in pending if future.done())
    results = []
    for future in futures:
        if future in done:
            try:
                results.append(future.result())
            except BaseException as exc:
                errors.append(exc)
    if errors:
        # A peer that failed before dispatch can break the rendezvous.
        causes = [
            exc
            for exc in errors
            if not isinstance(exc, BrokenBarrierError) and not isinstance(exc.__cause__, BrokenBarrierError)
        ] or errors
        if len(causes) == 1:
            raise causes[0]
        raise BaseExceptionGroup("Concurrent operations failed", causes)
    return results


def _sorted_read_rows(rows, *, check_embedding):
    result = sorted(rows, key=lambda row: row["id"])
    if check_embedding:
        for i, row in enumerate(result):
            vector = row["emb"]
            if vector is not None:
                assert isinstance(vector, np.ndarray) and vector.dtype == np.float32, row
                result[i] = dict(row, emb=vector.tolist())
    return result


class _RpcPair:
    """Observe two outstanding gRPC calls after submission, excluding serialization and interceptor delays."""

    def __init__(self):
        self.lock = Lock()
        self.calls = {}
        self.overlapped = False

    def invoke(self, key, send, request, *args, **kwargs):
        with self.lock:
            prior = self.calls.copy()
        call = send.future(request, *args, **kwargs)
        with self.lock:
            self.calls[key] = call
            # A fast call may already be done if its peer was pending throughout submission.
            # A replacement attempt must establish its own overlap.
            self.overlapped = any(
                other != key and not peer.done() and (prior.get(other) is peer or not call.done())
                for other, peer in self.calls.items()
            )
        return call.result()


class _OutstandingRpcPairs:
    """Record overlapping submitted RPCs, independently of SDK-side waiting."""

    def __init__(self):
        self.lock = Lock()
        self.pending = {}
        self.pairs = set()

    @contextmanager
    def observe(self, kind, key, dispatch, *args, **kwargs):
        slot = (kind, key)
        with self.lock:
            prior = self.pending.copy()
        call = dispatch(*args, **kwargs)
        with self.lock:
            for peer, other in self.pending.items():
                if peer[0] == kind or other.done():
                    continue
                # A fast call can complete during dispatch while its peer stays pending.
                if prior.get(peer) is other or (not call.done() and not other.done()):
                    self.pairs.add(frozenset((slot, peer)))
            self.pending[slot] = call
        try:
            yield call
        finally:
            with self.lock:
                del self.pending[slot]

    def overlapped(self, first, second):
        return frozenset((first, second)) in self.pairs


def _check_insert_during_query(client, name, before, row):
    """Require a single Insert and Strong Query to overlap as outstanding RPCs, then verify the acknowledged row."""
    fields = list(row)
    after = [*before, row]
    database = client._generate_call_context().get_db_name() or "default"
    gate = Barrier(2, timeout=5)
    pair = _RpcPair()
    pending = {"Insert", "Query"}
    deadline = time.monotonic() + 20

    def measure(method, send):
        def checked(request, *args, **kwargs):
            _check_rpc_database(request, kwargs.get("metadata"), database)
            assert request.collection_name == name
            assert method in pending, (method, "unexpected RPC replay")
            pending.remove(method)
            gate.wait()
            # Schema lookup on the writer can hold both RPCs at the barrier.
            with _operation_budget(name, method, deadline) as left:
                kwargs["timeout"] = min(kwargs["timeout"], left)
                return pair.invoke(method, send, request, *args, **kwargs)

        return checked

    def query():
        try:
            return client.query(
                name, filter="id >= 0", output_fields=fields.copy(), consistency_level="Strong", timeout=20
            )
        except BaseException:
            gate.abort()
            raise

    with pytest.MonkeyPatch.context() as patches:

        def bind(stub):
            for method in ("Insert", "Query"):
                patches.setattr(stub, method, measure(method, getattr(stub, method)))

        _watch_stubs(client._get_connection(), patches, bind)
        with _check_query(client, name, "id >= 0", fields), ThreadPoolExecutor(max_workers=1) as pool:
            reader = pool.submit(query)
            try:
                ack = _timed_write(client, "insert", name, [row.copy()], timeout=20)
                _check_write(ack, "insert", [row["id"]])
            except BaseException as exc:
                gate.abort()
                _worker_results([reader], timeout=25, error=exc)
                raise
            [observed] = _worker_results([reader], timeout=25)

    actual = sorted(observed, key=lambda item: item["id"])
    _check_ledger_rows(actual, before if len(actual) == len(before) else after)
    bounded = _bounded_reader(client, name, time.monotonic() + 20, "query")
    _check_strong_rows(bounded, name, after)
    assert pair.overlapped, "Insert and Query RPCs did not overlap"


def _check_concurrent_reads(client, name, fields, ids, expected, record_property=None):
    point_ids = set(ids)
    point_rows = [row for row in expected if row["id"] in point_ids]
    assert 0 < len(point_rows) < len(expected)
    database = client._generate_call_context().get_db_name() or "default"
    handler = client._get_connection()

    def read(operation, trace, **options):
        try:
            deadline = deadlines[trace] = time.monotonic() + 30
            reader = _bounded_reader(client, name, deadline, "describe_collection", "query", retry_until_deadline=True)
            rows = getattr(reader, operation.__name__)(
                name,
                output_fields=fields.copy(),
                consistency_level="Strong",
                timeout=30,
                client_request_id=trace,
                strict_float32="emb" in fields,
                **options,
            )
        except BaseException:
            gate.abort()
            raise
        return _sorted_read_rows(rows, check_embedding="emb" in fields)

    def verify(method, trace, actual, wanted):
        if record_property:
            truth = {row["id"]: row for row in wanted}
            observed = {row["id"]: row for row in actual}
            delta = {
                pk: (truth.get(pk), observed.get(pk))
                for pk in truth.keys() | observed.keys()
                if truth.get(pk) != observed.get(pk)
            }
            record_property("strong_read", repr((method, trace, actual, delta, len(actual) - len(observed))))
        _check_ledger_rows(actual, wanted, (method, trace))

    with pytest.MonkeyPatch.context() as patches, ThreadPoolExecutor(max_workers=2) as pool:

        def bind(stub):
            send = stub.Query

            def checked(request, *args, **kwargs):
                metadata = kwargs.get("metadata") or ()
                # Proxy checks the underscore spelling first. Both keys must identify the same read.
                traces = [(k, v) for k, v in metadata if k in ("client-request-id", "client_request_id")]
                assert len(traces) == len(dict(traces)) and len({v for _, v in traces}) == 1, traces
                trace = traces[0][1]
                assert trace in expressions, trace
                _check_rpc_database(request, metadata, database)
                assert request.collection_name == name and not request.partition_names
                assert request.expr == expressions[trace], (trace, request.expr)
                assert list(request.output_fields) == fields
                assert not request.use_default_consistency and request.consistency_level == common_pb2.Strong
                assert request.guarantee_timestamp == 0
                if trace in pending:
                    pending.remove(trace)
                    gate.wait()
                # The rendezvous also consumes the budget of the waiting reader.
                remaining = deadlines[trace] - time.monotonic()
                assert remaining > 0, (name, trace, "Concurrent read timed out")
                kwargs["timeout"] = min(kwargs["timeout"], remaining)
                return _send_concurrent_query(partial(pair.invoke, trace, send), request, *args, **kwargs)

            patches.setattr(stub, "Query", checked)

        _watch_stubs(handler, patches, bind)
        # A fast read or a retry can finish outside its peer's RPC window.
        for _ in range(3):
            get_trace, query_trace = uuid4().hex, uuid4().hex
            expressions = {get_trace: f"id in [{','.join(map(str, ids))}]", query_trace: "id >= 0"}
            deadlines = {}
            pending = set(expressions)
            pair = _RpcPair()
            gate = Barrier(2, timeout=10)
            point = None
            try:
                point = pool.submit(read, client.get, get_trace, ids=ids)
                query = pool.submit(read, client.query, query_trace, filter="id >= 0")
            except BaseException as exc:
                gate.abort()
                if point is not None:
                    _worker_results([point], timeout=35, error=exc)
                raise
            point_rows_actual, query_rows_actual = _worker_results([point, query], timeout=35)
            assert pair.calls.keys() == expressions.keys()
            verify("get", get_trace, point_rows_actual, point_rows)
            verify("query", query_trace, query_rows_actual, expected)
            if pair.overlapped:
                return
        pytest.fail("Get and Query RPCs did not overlap")


def read_rows(client, name, fields, expr="id >= 0", *, strict_float32=False):
    rows = client.query(
        name, filter=expr, output_fields=fields, consistency_level="Strong", strict_float32=strict_float32
    )
    return _sorted_read_rows(rows, check_embedding=strict_float32 and "emb" in fields)


INDEX_ROWS = max(3000, int(os.environ.get("MILVUS_INDEX_MIN_ROWS", "3000")))


def _config_entry(uri, key):
    response = _diagnostic_request(
        "GET",
        uri.rstrip("/") + "/management/config/get",
        params={"keys": key},
        timeout=10,
        **_management_admin_kwargs(),
    )
    # The management API returns one string value or one error per requested key.
    [entry] = response.json()["configs"]
    assert entry["key"] == key, entry
    if "value" in entry:
        assert isinstance(entry["value"], str) and "error" not in entry, entry
    else:
        assert entry["error"] == f"{key}: key not found", entry
    return entry


def _contract_code(value):
    if isinstance(value, str):
        assert re.fullmatch(r"[1-9][0-9]*", value), value
        value = int(value)
    assert type(value) is int and value > 0, value
    return value


def _config_int64(value):
    # GetAsInt64 uses strconv.ParseInt(value, 10, 64). Invalid input falls back to zero.
    assert re.fullmatch(r"[+-]?[0-9]+", value), value
    number = int(value)
    assert -(1 << 63) <= number < (1 << 63), value
    return number


def _wait_index_trace(coord_log, coord_start, identity, targets, index_type, *, require_view):
    with open(coord_log, encoding="utf-8") as stream:
        stream.seek(coord_start)
        deadline = time.monotonic() + 30
        builds, finished = {}, set()
        view = False
        while not ((view or not require_view) and all(builds.get(seg.segment_id) in finished for seg in targets)):
            for line in stream:
                if "type=CoordViewCreated" in line and f"_{identity}v0," in line:
                    view = True
                if (
                    "meta update: adding segment index success" in line
                    and f"[collectionID={identity}]" in line
                    and f"[indexType={index_type}]" in line
                ):
                    sid = int(re.search(r"segmentID=(\d+)", line)[1])
                    builds[sid] = int(re.search(r"buildID=(\d+)", line)[1])
                if "[state=Finished]" in line and any(
                    event in line for event in ("finish index task success", "update index task state success")
                ):
                    if index_type != "FLAT" and "fake finished index success" in line:
                        continue
                    finished.add(int(re.search(r"buildID=(\d+)", line)[1]))
            assert time.monotonic() < deadline, (identity, view, targets, builds, finished)
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
        return builds, view


def transition_rows(record_property, *, baseline=INDEX_ROWS):
    """Use the larger of the scenario baseline and the live index threshold plus one."""
    uri = evidence_setting("MILVUS_MANAGEMENT_URI")
    if "MILVUS_INDEX_MIN_ROWS" in os.environ:
        configured = int(os.environ["MILVUS_INDEX_MIN_ROWS"])
        assert configured > 0, configured
        baseline = max(baseline, configured + 1)
    if not uri:
        record_property("index_row_baseline", baseline)
        return baseline
    key = "indexCoord.segment.minSegmentNumRowsToEnableIndex"
    threshold = _config_int64(_config_entry(uri, key)["value"])
    assert threshold >= 0
    record_property("index_threshold", threshold)
    return max(baseline, threshold + 1)


_DEFINITIVE_CREATE_REJECTIONS = frozenset(
    {8, 9, 102, 105, 107, 800, 1100, 1101, 1102, 1400, 1401, 1701, 1800, 1801, 1802, 1803, 1806, 1807}
)


def _definitive_create_rejection(exc):
    if isinstance(exc, grpc.RpcError):
        return exc.code() in (
            grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.INVALID_ARGUMENT,
        )
    return isinstance(exc, MilvusException) and (
        _service_busy(exc) or exc.code in _DEFINITIVE_CREATE_REJECTIONS or isinstance(exc, PrimaryKeyException)
    )


def _cleanup_read(read, *, deadline=None):
    # Inventory calls have two 10s slots. Reuse spare time after fast
    # disconnects, reserving a full slot for the last single-shot read.
    started = time.monotonic()
    end = deadline if deadline is not None else started + 20
    retry_limit = min(started + 10, end - 10)
    retried = False
    delay = 0.25
    backoff = 1
    while True:
        try:
            return read()
        except (grpc.RpcError, MilvusException, grpc.FutureTimeoutError, TimeoutError) as exc:
            busy = _service_busy(exc)
            if not busy and not _lost_reply(exc):
                raise
            now = time.monotonic()
            if now >= end:
                raise
            if busy and deadline is not None:
                time.sleep(max(0, min(started + delay, end) - now))
                started = time.monotonic()
                delay = min(3, delay * 2)
                continue
            retry_at = started + (delay if busy and not retried else backoff)
            if retried and max(now, retry_at) > retry_limit:
                raise
            if now < retry_at <= end - 10:
                time.sleep(retry_at - now)
            started = time.monotonic()
            if started >= end or (retried and started > retry_limit):
                raise
            retried = True
            backoff = min(3, backoff * 2)


_pending_owned_drop = pytest.StashKey[dict]()


def _collection_missing(exc, database, name):
    if exc.code != ErrorCode.COLLECTION_NOT_FOUND:
        return False
    if exc.message != f"can't find collection[database={database}][collection={name}]":
        raise AssertionError(("Unconfirmed collection absence", database, name)) from None
    return True


def _describe_cleanup_target(reader, database, name, *, presence_only=False):
    assert (reader._generate_call_context().get_db_name() or "default") == database
    handler = reader._get_connection()
    original = handler._stub
    stub = copy(original)
    statuses = []

    def describe(request, *args, **kwargs):
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name
        response = original.DescribeCollection(request, *args, **kwargs)
        status = response.status
        if not response.HasField("status"):
            raise AssertionError(("Missing DescribeCollection status", database, name))
        if not (status.code or status.error_code):
            if (response.db_name, response.collection_name) != (database, name):
                raise AssertionError(("Unexpected DescribeCollection response target", database, name))
        elif status.code == ErrorCode.COLLECTION_NOT_FOUND and (
            response.db_name not in ("", database) or response.collection_name not in ("", name)
        ):
            raise AssertionError(("Unexpected missing collection response target", database, name))
        statuses.append(status)
        return response

    stub.DescribeCollection = describe
    with patch.object(handler, "_stub", stub):
        if not presence_only:
            return reader.describe_collection(name, timeout=10)
        present = reader.has_collection(name, timeout=10)
    assert statuses, name
    if not present:
        status = statuses[-1]
        if (
            status.code != ErrorCode.COLLECTION_NOT_FOUND
            or status.reason != f"can't find collection[database={database}][collection={name}]"
        ):
            raise AssertionError(("Unconfirmed collection absence", database, name, status.code))
    return present


def _collection_present(reader, name):
    # has_collection can turn a legacy error into False before checking the numeric code.
    database = reader._generate_call_context().get_db_name() or "default"
    return _describe_cleanup_target(reader, database, name, presence_only=True)


def _cleanup_has_collection(client, name):
    # Reserve a second read after a full 10s RPC timeout.
    deadline = time.monotonic() + 20
    reader = _bounded_reader(
        client, name, deadline, "has_collection", before_attempt=_CleanupPoll(deadline).record_send
    )
    return _cleanup_read(partial(_collection_present, reader, name), deadline=deadline)


def _describe_owned_collection(client, target, *, cleanup=False):
    assert (client._generate_call_context().get_db_name() or "default") == target["db"]
    if cleanup:
        info = _describe_cleanup_target(client, target["db"], target["name"])
    else:
        info = client.describe_collection(target["name"], timeout=10)
    _check_collection_owner(target, info)
    return info


def _check_collection_owner(target, info):
    if not (info["collection_name"] == target["name"] and info["description"] == target["owner"]):
        raise AssertionError("Ownership mismatch for %s" % target["name"])
    cid = info["collection_id"]
    assert type(cid) is int and cid > 0, cid
    expected = target.setdefault("id", cid)
    assert cid == expected, (target, cid)


def _drop_denial(exc, *, include_invalid_argument=True):
    code = exc.code if isinstance(exc, MilvusException) else exc.code() if isinstance(exc, grpc.RpcError) else None
    if include_invalid_argument and code in (1100, grpc.StatusCode.INVALID_ARGUMENT):
        return code
    return code if code in (9, 1401, grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED) else None


def _busy_or_rate_limited(exc):
    return _service_busy(exc) or (isinstance(exc, MilvusException) and exc.code == ErrorCode.RATE_LIMIT)


def _drop_owned_collection_once(client, database, name, timeout):
    context = client._generate_call_context()
    assert (context.get_db_name() or "default") == database
    handler = copy(client._get_connection())
    original = handler._stub
    stub = handler._stub = copy(original)

    def drop(request, *args, **kwargs):
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name, (database, name, "Unexpected DropCollection target")
        return original.DropCollection(request, *args, **kwargs)

    stub.DropCollection = drop
    handler.drop_collection.__wrapped__(handler, name, timeout=timeout, context=context)


def _cleanup_owned_collection(client, target):
    if not target:
        return
    name = target["name"]
    # The first Drop may commit while its retry is being throttled.
    lost_reply = False
    for attempt in range(2):
        deadline = time.monotonic() + 30
        if "id" not in target and not target.get("rejected"):
            # An early transport failure can leave Create running within its original budget.
            deadline = max(deadline, target.get("create_deadline", deadline))
        poll = _CleanupPoll(deadline)
        reader = _bounded_reader(client, name, deadline, "describe_collection", before_attempt=poll.record_send)
        while True:
            try:
                _cleanup_read(partial(_describe_owned_collection, reader, target, cleanup=True), deadline=deadline)
                assert time.monotonic() < deadline, (name, "Ownership check timed out")
                break
            except MilvusException as exc:
                if not _collection_missing(exc, target["db"], name):
                    raise
                if "id" in target or target.get("rejected"):
                    target.clear()
                    return
                if time.monotonic() >= deadline:
                    raise
                poll.wait(0.25)
        if "drop_denied" in target:
            pytest.fail(f"Previous DropCollection denied for {name}: {target['drop_denied']}")
        late = False
        try:
            started = time.monotonic()
            drop_deadline = started + 30
            _drop_owned_collection_once(client, target["db"], name, 30)
        except (grpc.RpcError, MilvusException, grpc.FutureTimeoutError, TimeoutError) as exc:
            if (denied := _drop_denial(exc)) is not None:
                target["drop_denied"] = denied
                raise
            if _busy_or_rate_limited(exc) or (
                isinstance(exc, MilvusException) and exc.compatible_code == common_pb2.RateLimit
            ):
                if not attempt:
                    time.sleep(max(0, started + 2 - time.monotonic()))
                    continue
                if not lost_reply:
                    raise
            elif not _lost_reply(exc):
                # A fixture rerun must not replay a definitively rejected Drop.
                target["drop_denied"] = (
                    exc.code() if isinstance(exc, grpc.RpcError) else getattr(exc, "code", type(exc).__name__)
                )
                raise
            if not attempt:
                lost_reply = True
                time.sleep(max(0, started + 2 - time.monotonic()))
                continue
        else:
            late = time.monotonic() >= drop_deadline
        if target.get("verify_schema_absence"):
            end = time.monotonic() + 30
            reader = _bounded_reader(
                client, name, end, "describe_collection", before_attempt=_CleanupPoll(end).record_send
            )
            with pytest.raises(MilvusException) as absent:
                _cleanup_read(partial(_describe_owned_collection, reader, target, cleanup=True), deadline=end)
            assert _collection_missing(absent.value, target["db"], name)
        else:
            assert not _cleanup_has_collection(client, name), name
        target.clear()
        assert not late, (name, "Drop acknowledgement timed out")
        return


def _cleanup_inventory(client, method, *args):
    # The caller retries lost replies. A numeric SDK timeout otherwise enables
    # another retry loop that gives each RPC the full timeout again.
    handler = client._get_connection()
    read = getattr(handler, method).__wrapped__
    deadline = time.monotonic() + 10
    result = read(handler, *args, timeout=10, context=client._generate_call_context())
    if time.monotonic() >= deadline:
        raise TimeoutError(method, "Inventory read timed out")
    return result


def _drop_and_verify(drop, exists, resource, *, prior_reply_lost=False, verify_owner=None):
    """Confirm absence and return whether the ACK was late so dependent cleanup can finish."""

    def read_once():
        deadline = time.monotonic() + 10
        present = exists()
        if time.monotonic() >= deadline:
            raise TimeoutError(resource, "Absence check timed out")
        return present

    def verify():
        # Validate each read separately so a lost reply cannot invalidate its retry.
        return _cleanup_read(read_once)

    started = time.monotonic()
    deadline = started + 30
    try:
        late = drop() if verify_owner is None else drop(30)
    except (grpc.RpcError, MilvusException, grpc.FutureTimeoutError, TimeoutError) as exc:
        lost = _lost_reply(exc)
        busy = _busy_or_rate_limited(exc)
        if (lost or (prior_reply_lost and busy)) and not verify():
            return False
        # Only callers able to recheck ownership can opt into a single resend.
        if verify_owner is None:
            raise
        if lost:
            deadline = time.monotonic() + 30
        elif not busy or time.monotonic() >= deadline:
            raise
        # Pace writes before rechecking identity, never after it.
        time.sleep(max(0, started + 2 - time.monotonic()))
        if not verify_owner(deadline):
            # The first Drop may commit between the inventory and ownership reads.
            if lost and not verify():
                return False
            raise AssertionError(f"Drop ownership unconfirmed for {resource}")
        remaining = deadline - time.monotonic()
        assert remaining > 0, (resource, "Drop retry expired")

        def resend():
            drop(remaining)
            return time.monotonic() >= deadline

        return _drop_and_verify(resend, exists, resource, prior_reply_lost=lost)
    late = late or time.monotonic() >= deadline
    assert not verify(), f"Cleanup left {resource} present"
    return late


_pending_test_collections = pytest.StashKey[dict]()
_pending_readonly_targets = pytest.StashKey[dict]()


class VectorlessTestBase(_ScopedClient, TestMilvusClientV2Base):
    """Mutable collections use per-test teardown. Only immutable baselines may be shared."""

    def _dedicated_client(self, database=""):
        # Register cleanup before the first version probe, which can fail independently of connection setup.
        uri, token = self._connection_params()
        return _credential_call(MilvusClient, uri=uri, token=token, db_name=database, dedicated=True)

    @pytest.fixture
    def readonly_table(self, request):
        reruns = request.config.getoption("reruns", default=0)
        if reruns is None:
            reruns = int(request.config.getini("reruns") or 0)
        # A retry of any sibling can discard class finalizers in pytest-rerunfailures 14.
        if reruns > 0 or any(
            item.parent is request.node.parent and item.get_closest_marker("flaky") is not None
            for item in request.session.items
        ):
            yield from self._readonly_tables(request)
        else:
            shared = request.getfixturevalue("_shared_readonly_table")
            yield partial(shared, creator=request.node.originalname)

    @pytest.fixture(scope="class")
    def _shared_readonly_table(self, request):
        yield from self._readonly_tables(request)

    def _readonly_tables(self, request):
        """Share immutable rows within the fixture scope and use a fresh client for cleanup."""
        pending = request.node.stash.setdefault(_pending_readonly_targets, {})

        def drop(name):
            if name not in pending:
                return
            with closing(self._dedicated_client()) as fresh:
                _cleanup_owned_collection(fresh, pending[name])
            del pending[name]

        with ExitStack() as cleanup:
            for previous in pending:
                cleanup.callback(drop, previous)

        with ExitStack() as cleanup:
            tables = {}

            def get(rows, *, with_insert_ts=False, creator=None):
                client = self._client()
                key = tuple((row["id"], row["score"], row["tag"]) for row in rows)
                if key not in tables:
                    tables[key] = self._create_readonly_target(
                        client, rows, pending, cleanup, drop, creator or request.node.originalname
                    )
                target = tables[key]
                _describe_owned_collection(_metadata_reader(client, target["name"], "describe_collection"), target)
                if with_insert_ts:
                    return client, target["name"], target["insert_ts"]
                return client, target["name"]

            yield get

    @staticmethod
    def _create_readonly_target(client, rows, pending, cleanup, drop, creator):
        name = f"vectorless_read_{creator}_{uuid4().hex}"
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        target = dict(
            name=name, owner=schema.description, db=client._generate_call_context().get_db_name() or "default"
        )
        pending[name] = target
        cleanup.callback(drop, name)
        try:
            _create_collection_once(client, name, schema, consistency_level="Strong")
        except (MilvusException, grpc.RpcError) as exc:
            target["rejected"] = _definitive_create_rejection(exc)
            raise
        _describe_owned_collection(_metadata_reader(client, target["name"], "describe_collection"), target)
        if rows:
            # MilvusClient.insert omits the server timestamp. Keep an oracle independent of the SDK cache.
            with pytest.MonkeyPatch.context() as patches:

                def bind(stub):
                    send = stub.Insert

                    def capture(request, *args, **kwargs):
                        reply = send(request, *args, **kwargs)
                        if request.collection_name == name:
                            target["insert_ts"] = reply.timestamp
                        return reply

                    patches.setattr(stub, "Insert", capture)

                _watch_stubs(client._get_connection(), patches, bind)
                _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [row["id"] for row in rows])
            _flush_once(client, name)
        _load_once(client, name)
        _check_total(client, name, len(rows))
        return target

    @staticmethod
    def _create_owned(client, name, schema, target, *, return_description=False, create_timeout=120, **options):
        assert not target and schema.description and options.get("timeout") is None
        database = client._generate_call_context().get_db_name() or "default"

        # Inline Create, index builds and Load share the original operation budget.
        deadline = time.monotonic() + create_timeout
        handler = _bounded_handler(client._get_connection(), name, deadline)
        reader = _bounded_reader(client, name, deadline, "describe_collection")

        def single_send(method):
            operation = getattr(handler, method).__wrapped__

            def checked(collection_name, *args, timeout, **kwargs):
                assert collection_name == name
                if method != "create_collection":
                    _describe_owned_collection(reader, target)
                remaining = deadline - time.monotonic()
                assert remaining > 0, (name, method, "Creation timed out")
                if method == "create_collection":
                    # Before this point even an expired budget leaves no collection to reconcile.
                    target.update(name=name, db=database, owner=schema.description, create_deadline=deadline)
                    if return_description:
                        target["verify_schema_absence"] = True
                result = operation(handler, collection_name, *args, timeout=min(timeout, remaining), **kwargs)
                assert time.monotonic() < deadline, (name, method, "Creation timed out")
                return result

            return checked

        # A numeric timeout overrides retry_times. Limit each write to one RPC without
        # changing the pooled handler used by other clients.
        once = SimpleNamespace(
            create_collection=single_send("create_collection"),
            create_index=single_send("create_index"),
            load_collection=single_send("load_collection"),
            describe_collection=reader._get_connection().describe_collection,
        )
        try:
            with patch.object(client, "_get_connection", return_value=once):
                result = client.create_collection(name, schema=schema, timeout=create_timeout, **options)
        except (MilvusException, grpc.RpcError) as exc:
            if target:
                target["rejected"] = _definitive_create_rejection(exc)
            raise
        if return_description:
            # Pin the original schema and identity in the same read, before building any index.
            end = time.monotonic() + 30
            reader = _bounded_reader(
                client, name, end, "describe_collection", before_attempt=_CleanupPoll(end).record_send
            )
            return _cleanup_read(partial(_describe_owned_collection, reader, target), deadline=end)
        _describe_owned_collection(reader, target)
        return result

    @pytest.fixture
    def owned_collections(self, request):
        pending = request.node.stash.setdefault(_pending_test_collections, {})

        def drop(name):
            with closing(self._dedicated_client()) as fresh:
                _cleanup_owned_collection(fresh, pending[name])
            del pending[name]

        # Reconcile a previous attempt once, before creating either sibling table.
        with ExitStack() as cleanup:
            for name in pending:
                cleanup.callback(drop, name)

        def register(name):
            assert name not in pending
            pending[name] = {}
            request.addfinalizer(lambda: drop(name))
            return pending[name]

        return register

    def _create_for_test(self, client, name, *, owned, **options):
        return self._create_owned(client, name, target=owned(name), **options)

    def _create(self, client, name, *, dynamic=False, indexed=False, **options):
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=dynamic)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        indexes = None
        if indexed:
            indexes = client.prepare_index_params()
            indexes.add_index("score", index_type="INVERTED")
        self._create_for_test(client, name, schema=schema, index_params=indexes, consistency_level="Strong", **options)

    def _check_sealed_index(self, client, name, field, total):
        segments = _stable_flushed_segments(client, name, total, timeout=180, indexes=(field,))
        assert segments and all(seg.num_rows >= INDEX_ROWS for seg in segments), segments


class TestVectorlessLifecycle(VectorlessTestBase):
    @staticmethod
    def _baseline_rows():
        return [{"id": i, "score": 100 + (3 * i) % 10, "tag": f"row_{i}"} for i in range(10)]

    @staticmethod
    def _assert_baseline_rows(actual, expected):
        for row in actual:
            assert type(row["id"]) is int and type(row["score"]) is int, row
        assert sorted(actual, key=lambda row: row["id"]) == expected

    @pytest.mark.tags(CaseLabel.L0)
    def test_mixed_segments_delete_and_reload(self, record_property, owned_collections):
        """F01. Read every scalar value across two write batches, mutations and reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, owned=owned_collections)
        description = client.describe_collection(name)
        record_property("initial_schema", repr(description))
        fields = description["fields"]
        assert len(fields) == 3, fields
        assert {f["name"]: DataType(f["type"]) for f in fields} == {
            "id": DataType.INT64,
            "score": DataType.INT32,
            "tag": DataType.VARCHAR,
        }
        assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]
        assert _read_metadata(client.list_indexes, name) == []
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        rows = [{"id": i, "score": i % 11, "tag": f"tag_{i}"} for i in range(3000)]
        fields = ["id", "score", "tag"]
        _check_write(client.insert(name, deepcopy(rows[:2400]), retry_times=0), "insert", range(2400))
        _flush_once(client, name)
        _check_write(client.insert(name, deepcopy(rows[2400:]), retry_times=0), "insert", range(2400, 3000))
        _load_once(client, name)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _wait_for_sealed_ids(client, name, 2400)
        _check_total(client, name, 3000)
        with _rejected_search(client, client._get_connection(), name, "vector"):
            client.search(name, data=[[1.0, 0.0]], limit=1)

        with _check_query(client, name, "score == 3", fields):
            matching = read_rows(client, name, fields, "score == 3")
        self._assert_baseline_rows(matching, [r for r in rows if r["score"] == 3])
        with _check_query(client, name, "id in [2399,2400]", fields):
            selected = client.get(name, ids=[2399, 2400], output_fields=fields, consistency_level="Strong")
        self._assert_baseline_rows(selected, rows[2399:2401])
        seen = _iterator_rows(client, name, "", batch_size=127, max_rows=len(rows), output_fields=fields)
        self._assert_baseline_rows(seen, rows)
        rows[999] = {"id": 999, "score": -1, "tag": "updated"}
        _check_write(client.upsert(name, deepcopy(rows[999:1000]), retry_times=0), "upsert", [999])
        _check_delete(client.delete(name, filter="id < 200", retry_times=0), 200)
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
                _load_once(client, name)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            with _check_query(client, name, "id < 200", fields):
                assert not read_rows(client, name, fields, "id < 200")
            _check_total(client, name, 2800)
            with _check_query(client, name, "id >= 0", fields):
                self._assert_baseline_rows(read_rows(client, name, fields), rows[200:])

    @pytest.mark.tags(CaseLabel.L1)
    def test_concurrent_strong_get_and_query_after_delete(self, request, monkeypatch, owned_collections):
        """
        target: Strong reads after a delete across sealed and growing data
        method: overlap Get and Query, then overlap a single Insert with a Strong Query
        expected: each snapshot is complete and the final read includes the acknowledged insert
        """
        client = self._dedicated_client()
        request.addfinalizer(client.close)
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, owned=owned_collections, shards_num=1)
        # Numeric timeouts override retry_times. Never replay a Delete after a lost reply.
        handler = client._get_connection()
        monkeypatch.setattr(handler, "delete", handler.delete.__wrapped__.__get__(handler))
        rows = [{"id": i, "score": i % 3, "tag": f"tag_{i}"} for i in range(20)]
        fields = ["id", "score", "tag"]
        _check_write(_timed_write(client, "insert", name, deepcopy(rows[:12]), timeout=20), "insert", range(12))
        _flush_once(client, name, timeout=30)
        _load_once(client, name, timeout=30)
        _wait_for_sealed_ids(client, name, 12)
        _check_total(client, name, 12)
        _check_write(_timed_write(client, "insert", name, deepcopy(rows[12:]), timeout=20), "insert", range(12, 20))
        _check_total(client, name, len(rows))
        # A Strong read sees all 20 rows. Excluding growing data must expose only the flushed 12.
        _wait_for_sealed_ids(client, name, 12)
        ids = [0, 1, 10, 11, 12, 15, 16, 19]
        _check_concurrent_reads(client, name, fields, ids, rows)
        _check_delete(client.delete(name, filter="id < 16 and id % 2 == 0", timeout=20), 8)
        expected = [row for row in rows if row["id"] >= 16 or row["id"] % 2]
        _check_total(client, name, len(expected))
        _check_concurrent_reads(client, name, fields, ids, expected)
        _check_insert_during_query(client, name, expected, {"id": 20, "score": 120, "tag": "concurrent"})

    @staticmethod
    def _priority_request(client, name, entry, malformed=False):
        data = [[7.0, 0.0]]
        limit = -1 if malformed else 1
        if entry == "iterator":
            with closing(
                client.search_iterator(name, data=data, batch_size=limit, search_params={"metric_type": "L2"})
            ) as iterator:
                iterator.next()
        elif entry == "hybrid":
            req = AnnSearchRequest(data, "", {"metric_type": "L2", "params": {}}, 1)
            client.hybrid_search(name, [req], RRFRanker(), limit=limit)
        else:
            client.search(name, limit=limit, **({"ids": [7]} if entry == "ids" else {"data": data}))

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.xdist_group("vectorless_readonly")
    def test_search_error_priority(self, readonly_table, record_property):
        """F02. Reject malformed arguments locally and unknown collections before the scalar schema gate."""
        client, name = readonly_table(self._baseline_rows())
        absent = f"absent_{uuid4().hex}"

        def unexpected_search(*args, **kwargs):
            pytest.fail("Malformed search reached the search RPC")

        database = client._generate_call_context().get_db_name() or "default"
        target = f"[database={database}][collection={absent}]"
        missing_collection = f"collection not found{target}"
        for entry in ("search", "ids", "hybrid", "iterator"):
            # A local ParamError must not hide an earlier search on the wire.
            with pytest.MonkeyPatch.context() as patches:

                def bind(stub):
                    patches.setattr(stub, "Search", unexpected_search)
                    patches.setattr(stub, "HybridSearch", unexpected_search)

                _watch_stubs(client._get_connection(), patches, bind)
                with pytest.raises(ParamError) as invalid:
                    self._priority_request(client, name, entry, malformed=True)
            assert invalid.value.code == 1
            assert ("batch size" if entry == "iterator" else "limit") in invalid.value.message.lower()
            # Iterator construction resolves the collection before it can issue a search.
            operation = "describe" if entry == "iterator" else entry
            reason = f"can't find collection{target}" if operation == "describe" else missing_collection
            with (
                _capture_search(
                    client._get_connection(), operation, (database, absent), rejection_code=100, rejection_reason=reason
                ) as calls,
                pytest.raises(MilvusException) as missing,
            ):
                self._priority_request(client, absent, entry)
            if missing.value.code != 100 or reason not in missing.value.message:
                raise AssertionError(("Unexpected missing collection rejection", entry, missing.value.code))
            for rpc in calls:
                if operation == "describe":
                    continue
                if operation == "hybrid":
                    assert not rpc.partition_names and not rpc.output_fields, rpc
                    _check_rrf(rpc)
                    [search] = rpc.requests
                else:
                    search = rpc
                _check_search_input(search, absent, entry, "", vector=(7.0, 0.0))
            record_property("search_priority", repr((entry, invalid.value.code, missing.value.code)))
        _reject_id_search(client, absent, (7, 7), "", missing_collection, code=100)
        _reject_id_search(client, name, (7, 7), "", "duplicate IDs found in search request")
        self._assert_baseline_rows(read_rows(client, name, ["id", "score", "tag"]), self._baseline_rows())

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("populated", [False, True], ids=["empty", "nonempty"])
    @pytest.mark.xdist_group("vectorless_readonly")
    def test_search_entry_points(self, populated, readonly_table):
        """
        target: reject vector search on empty and populated scalar collections
        method: send vector, iterator, implicit-field ID and hybrid search requests
        expected: each request returns the no-vector-field error
        """
        client, name = readonly_table(self._baseline_rows() if populated else [])
        handler = client._get_connection()
        with _rejected_search(client, handler, name, "ids"):
            client.search(name, ids=[7], limit=1)
        for options in ({}, {"anns_field": "emb"}):
            field = options.get("anns_field", "")
            with _rejected_search(client, handler, name, "vector", field):
                client.search(name, data=[[1.0, 0.0]], limit=1, **options)
            with ExitStack() as cleanup, _rejected_search(client, handler, name, "iterator", field):
                iterator = client.search_iterator(
                    name, data=[[1.0, 0.0]], batch_size=1, search_params={"metric_type": "L2"}, **options
                )
                cleanup.callback(iterator.close)
            req = AnnSearchRequest([[1.0, 0.0]], field, {"metric_type": "L2", "params": {}}, 1)
            with _rejected_search(client, handler, name, "hybrid", field):
                client.hybrid_search(name, [req], RRFRanker(), limit=1)
        with _check_query(client, name, "id >= 0", ["id", "score", "tag"]):
            self._assert_baseline_rows(
                read_rows(client, name, ["id", "score", "tag"]), (self._baseline_rows() if populated else [])
            )

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("populated", [False, True], ids=["empty", "nonempty"])
    @pytest.mark.xdist_group("vectorless_readonly")
    def test_search_by_id_with_unknown_ann_field(self, populated, readonly_table):
        """An explicit field must not bypass the scalar schema gate (Milvus #56187)."""
        client, name = readonly_table(self._baseline_rows() if populated else [])
        with _rejected_search(client, client._get_connection(), name, "ids", "emb"):
            client.search(name, ids=[7], anns_field="emb", limit=1)

    @pytest.mark.tags(CaseLabel.L1)
    def test_scalar_sort_aggregate_null(self, owned_collections):
        """F03. Use the same NULL, ordering and grouping oracle on both load paths."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("grp", DataType.VARCHAR, max_length=32)
        self._create_for_test(
            client, name, owned=owned_collections, schema=schema, num_shards=1, consistency_level="Strong"
        )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        assert _read_metadata(client.list_indexes, name) == []
        rows = [
            {"id": i, "score": s, "grp": t}
            for i, s, t in [(3, 20, "A"), (2, 20, "A"), (1, 10, "A"), (4, 100, "B"), (5, None, "B"), (6, 0, "B")]
        ]
        rows.extend({"id": i, "score": -1, "grp": "padding"} for i in range(7, INDEX_ROWS + 2))
        expected_ids = [row["id"] for row in rows]
        _check_write(client.insert(name, [row.copy() for row in rows], retry_times=0), "insert", expected_ids)
        _flush_once(client, name)
        segments = _stable_flushed_segments(client, name, len(rows), timeout=120)
        assert any(seg.num_rows >= INDEX_ROWS for seg in segments), segments
        for indexed in (False, True):
            if indexed:
                _release_and_verify(client, name)
                indexes = client.prepare_index_params()
                indexes.add_index("score", index_type="INVERTED")
                _create_index_once(client, name, indexes)
                self._check_sealed_index(client, name, "score", len(rows))
                index = _wait_for_index_ready(client, name, "score", timeout=120)
                assert index["field_name"] == "score" and index["state"] == "Finished", index
                assert index["index_type"] == "INVERTED", index
            _load_once(client, name)
            for reload in (False, True):
                if reload:
                    _release_and_verify(client, name)
                    _load_once(client, name)
                assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
                actual = read_rows(client, name, ["id", "score", "grp"])
                assert actual == sorted(rows, key=lambda row: row["id"])
                assert all(
                    type(row["id"]) is int and (row["score"] is None or type(row["score"]) is int) for row in actual
                )
                for expr, expected in [
                    ("score is null", [5]),
                    ("score is not null", [1, 2, 3, 4, 6]),
                    ("score == 0", [6]),
                ]:
                    actual = read_rows(client, name, ["id"], f"id <= 6 and ({expr})")
                    assert actual == [{"id": i} for i in expected] and all(type(row["id"]) is int for row in actual)
                # A fixed primary-key tie break must not pass when the secondary direction changes.
                for direction, expected_ids in (("asc", [2, 3]), ("desc", [3, 2])):
                    result = client.query(
                        name,
                        filter='grp == "A"',
                        output_fields=["id", "score"],
                        order_by=["score:desc", f"id:{direction}"],
                        limit=2,
                        consistency_level="Strong",
                    )
                    assert all(type(row["id"]) is int and type(row["score"]) is int for row in result), result
                    assert result == [{"id": pk, "score": 20} for pk in expected_ids], (direction, result)
                result = client.query(
                    name,
                    filter="id <= 6",
                    group_by_fields=["grp"],
                    consistency_level="Strong",
                    output_fields=["grp", "sum(score)", "count(*)", "count(score)"],
                )
                for row in result:
                    assert all(type(row[key]) is int for key in ("sum(score)", "count(*)", "count(score)")), row
                assert sorted(result, key=lambda row: row["grp"]) == [
                    {"grp": "A", "sum(score)": 50, "count(*)": 3, "count(score)": 3},
                    {"grp": "B", "sum(score)": 100, "count(*)": 3, "count(score)": 2},
                ]
            result = client.query(
                name,
                filter='grp == "A"',
                group_by_fields=["grp"],
                consistency_level="Strong",
                output_fields=["grp", "sum(score)", "count(*)"],
            )
            assert result == [{"grp": "A", "sum(score)": 50, "count(*)": 3}]
            assert type(result[0]["sum(score)"]) is int and type(result[0]["count(*)"]) is int, result
            _assert_count(
                client.query(name, filter='grp == "A"', output_fields=["count(*)"], consistency_level="Strong"), 3
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_int64_filter_before_and_after_index(self, owned_collections):
        """F03. Distinguish NULL from zero before indexing, after indexing and after reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("value", DataType.INT64, nullable=True)
        self._create_for_test(client, name, owned=owned_collections, schema=schema, consistency_level="Strong")
        rows = [{"id": i, "value": value} for i, value in enumerate([None, 0, 7], 1)]
        padding = [{"id": i, "value": -1} for i in range(4, INDEX_ROWS + 1)]
        _check_write(client.insert(name, deepcopy(rows) + padding, retry_times=0), "insert", range(1, INDEX_ROWS + 1))
        _flush_once(client, name)
        _load_once(client, name)

        def verify():
            for expr, expected in [
                ("value is null", rows[:1]),
                ("value is not null", rows[1:]),
                ("value == 0", rows[1:2]),
            ]:
                actual = read_rows(client, name, ["id", "value"], f"id <= 3 and ({expr})")
                assert actual == expected, (expr, actual)
                for row in actual:
                    assert type(row["id"]) is int and (row["value"] is None or type(row["value"]) is int), row

        assert _read_metadata(client.list_indexes, name) == []
        verify()
        _release_and_verify(client, name)
        indexes = client.prepare_index_params()
        indexes.add_index("value", index_type="INVERTED")
        _create_index_once(client, name, indexes)
        self._check_sealed_index(client, name, "value", INDEX_ROWS)
        _wait_for_index_ready(client, name, "value", timeout=120)
        _load_once(client, name)
        verify()
        _release_and_verify(client, name)
        _load_once(client, name)
        verify()

    @pytest.mark.tags(CaseLabel.L1)
    def test_json_key_null_and_array_index(self, record_property, owned_collections):
        """F03/F04. Compare exact projections before indexing, after indexing and after reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("payload", DataType.JSON)
        self._create_for_test(
            client, name, owned=owned_collections, schema=schema, num_shards=1, consistency_level="Strong"
        )
        values = [
            {},
            {"arr": None},
            {"arr": []},
            {"arr": [None, None]},
            {"arr": [7, 8], "literals": ["on", "1", '"abc"', "abc"], "enabled": True, "number": 1},
            {"arr": [7, 9]},
            {"arr": [8, 7]},
            {"arr": [9, 9], "note": '"quoted" \\u00e9 \u00e9'},
        ]
        rows = [{"id": i, "payload": value} for i, value in enumerate(values, 1)]
        padding = [{"id": i, "payload": {"arr": [0]}} for i in range(len(rows) + 1, INDEX_ROWS + 1)]
        _check_write(client.insert(name, deepcopy(rows) + padding, retry_times=0), "insert", range(1, INDEX_ROWS + 1))
        _flush_once(client, name)
        _load_once(client, name)
        # Json::exist excludes recursively empty values. Nested IS NULL is NOT EXISTS.
        predicates = {
            'exists payload["arr"]': [5, 6, 7, 8],
            'payload["arr"] is null': [1, 2, 3, 4],
            'payload["arr"] is not null': [5, 6, 7, 8],
            'payload["arr"][0] == 7': [5, 6],
            'json_contains(payload["arr"], 8)': [5, 7],
        }
        for stage in ("raw", "indexed", "reloaded"):
            if stage == "raw":
                assert _read_metadata(client.list_indexes, name) == []
            else:
                _release_and_verify(client, name)
                if stage == "indexed":
                    idx = client.prepare_index_params()
                    idx.add_index(
                        "payload",
                        index_name="arr_idx",
                        index_type="INVERTED",
                        params={"json_cast_type": "ARRAY_DOUBLE", "json_path": "payload['arr']"},
                    )
                    _create_index_once(client, name, idx)
                    info = _wait_for_index_rows(client, name, "arr_idx", INDEX_ROWS, timeout=180, rpc_timeout=180)
                else:
                    # Reload must preserve the index on the first successful read.
                    reader = _bounded_reader(client, name, time.monotonic() + 180, "describe_index")
                    info = reader.describe_index(name, "arr_idx")
                assert info["index_type"] == "INVERTED" and info["state"] == "Finished", info
                assert info["field_name"] == "payload" and info["index_name"] == "arr_idx", info
                assert info["json_path"] in ("payload['arr']", 'payload["arr"]'), info
                assert info["json_cast_type"] == "ARRAY_DOUBLE", info
                assert info["indexed_rows"] == info["total_rows"] == INDEX_ROWS, info
                assert info["pending_index_rows"] == 0, info
                record_property(stage, repr(info))
                _load_once(client, name)
            actual = read_rows(client, name, ["id", "payload"], f"id <= {len(rows)}")
            _check_json_rows(actual, rows)
            for expr, ids in predicates.items():
                actual = read_rows(client, name, ["id", "payload"], f"id <= {len(rows)} and ({expr})")
                _check_json_rows(actual, [rows[pk - 1] for pk in ids])

    @pytest.mark.tags(CaseLabel.L1)
    def test_dynamic_array_is_scalar(self, owned_collections):
        """F04. Insert and replace an undeclared vector-shaped JSON array."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, owned=owned_collections, dynamic=True)
        _load_once(client, name)
        for operation, write, score, array in [
            ("insert", client.insert, 7, [0.1, 0.2]),
            ("upsert", client.upsert, 8, [0.3, 0.4]),
        ]:
            row = {"id": 1, "score": score, "tag": "A", "emb": array}
            _check_write(write(name, [deepcopy(row)], retry_times=0), operation, [1])
            _check_total(client, name, 1)
            self._assert_baseline_rows(read_rows(client, name, list(row)), [row])
        fields = client.describe_collection(name)["fields"]
        types = {f["name"]: f["type"] for f in fields}
        assert len(fields) == len(types), fields
        # Some descriptions include the internal dynamic JSON field.
        if "$meta" in types:
            assert types.pop("$meta") == DataType.JSON
        assert types == {"id": DataType.INT64, "score": DataType.INT32, "tag": DataType.VARCHAR}, fields
        with _rejected_search(client, client._get_connection(), name, "vector", "emb"):
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=1)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.xdist_group("vectorless_readonly")
    def test_stable_consistency_levels(self, readonly_table):
        """Read the same flushed rows through all four explicit consistency levels."""
        rows = self._baseline_rows()
        client, name, insert_ts = readonly_table(rows, with_insert_ts=True)
        assert insert_ts > 2, insert_ts
        # Flushed rows alone cannot distinguish an explicit level from the collection default.
        for level in ("Strong", "Bounded", "Session", "Eventually"):
            with _capture_queries(client) as calls:
                result = client.query(name, filter="id >= 0", output_fields=list(rows[0]), consistency_level=level)
            assert calls, level
            for rpc, _ in calls:
                assert rpc.collection_name == name and not rpc.partition_names
                assert rpc.expr == "id >= 0" and list(rpc.output_fields) == list(rows[0]), level
                assert not rpc.use_default_consistency, level
                assert rpc.consistency_level == common_pb2.ConsistencyLevel.Value(level), level
                if level == "Strong":
                    # A positive timestamp selects the legacy compatibility path even with Strong (enum 0).
                    assert rpc.guarantee_timestamp == 0
                elif level == "Session":
                    assert rpc.guarantee_timestamp == insert_ts, (rpc.guarantee_timestamp, insert_ts)
            self._assert_baseline_rows(result, rows)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.xdist_group("vectorless_readonly")
    def test_sdk_readonly_baseline(self, readonly_table):
        """C02. Check exact IDs, projections, count and iterator completeness on shared scalar data."""
        rows = self._baseline_rows()
        client, name = readonly_table(rows)
        fields = list(rows[0])
        matching = [row for row in rows if row["score"] >= 105]

        with _check_query(client, name, "score >= 105", fields):
            result = read_rows(client, name, fields, "score >= 105")
        self._assert_baseline_rows(result, matching)
        with _check_query(client, name, "id in [0,7,9]", fields):
            selected = client.get(name, ids=[0, 7, 9], output_fields=fields, consistency_level="Strong")
        self._assert_baseline_rows(selected, [rows[i] for i in (0, 7, 9)])
        with _check_query(client, name, "score >= 105", ["count(*)"]):
            count = client.query(name, filter="score >= 105", output_fields=["count(*)"], consistency_level="Strong")
        _assert_count(count, len(matching))
        seen = _iterator_rows(client, name, "id >= 0", batch_size=3, max_rows=len(rows), output_fields=fields)
        self._assert_baseline_rows(seen, rows)

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_json_and_query_limits(self, owned_collections):
        """Check NULL decoding, empty projections and pagination at either side of limit."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("payload", DataType.JSON, nullable=True)
        self._create_for_test(client, name, owned=owned_collections, schema=schema, consistency_level="Strong")
        rows = [{"id": i, "payload": value} for i, value in enumerate([None, {}, {"key": 7}, {"key": 8}])]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", range(4))
        _flush_once(client, name)
        _load_once(client, name)
        fields = ["id", "payload"]
        with _check_query(client, name, "id in [0,1,2,3]", fields):
            result = client.get(name, ids=list(range(4)), output_fields=fields, consistency_level="Strong")
        _check_json_rows(sorted(result, key=lambda row: row["id"]), rows)
        for count in (0, 2, 3, 4):
            for projection in [None, fields] if count == 0 else [fields]:
                expr = f"id < {count}"
                options = {"output_fields": projection} if projection else {}
                with _check_query(client, name, expr, projection or ["*"], limit=3):
                    result = client.query(name, filter=expr, limit=3, consistency_level="Strong", **options)
                seen = _iterator_rows(client, name, expr, batch_size=2, max_rows=3, limit=3, **options)
                _check_json_rows(seen, rows[: min(count, 3)])
                assert all(type(row["id"]) is int for row in result)
                assert len(result) == len({row["id"] for row in result}) == min(count, 3)
                assert all(0 <= row["id"] < count for row in result), result
                _check_json_rows(list(result), [rows[row["id"]] for row in result])

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_collection_names(self, record_property):
        """Isolate the full collection inventory and distinguish SDK and Proxy rejections."""
        admin = self._client()
        database = "vl_invalid_" + uuid4().hex
        owner = uuid4().hex
        created = False
        uncertain = False
        safe_to_drop = True

        def drop_owned(client, resource, name, exists, verify_owner):
            def drop_once(timeout):
                handler = client._get_connection()
                if resource == "collection":
                    _drop_owned_collection_once(client, database, name, timeout)
                else:
                    handler.drop_database.__wrapped__(
                        handler, name, timeout=timeout, context=client._generate_call_context()
                    )

            return _drop_and_verify(drop_once, exists, name, verify_owner=verify_owner)

        def owns_database(deadline=None, before_attempt=None):
            end = time.monotonic() + 20
            if deadline is not None:
                end = min(end, deadline)
            reader = _bounded_reader(
                admin,
                database,
                end,
                "describe_database",
                before_attempt=before_attempt or _CleanupPoll(end).record_send,
            )
            try:
                info = _cleanup_read(lambda: reader.describe_database(database, timeout=10), deadline=end)
            except MilvusException as exc:
                if exc.code == 800:  # DatabaseNotFound
                    assert time.monotonic() < end, (database, "Database absence check timed out")
                    return False
                raise
            return info["name"] == database and info.get("test_owner") == owner

        try:
            try:
                # A numeric timeout enables SDK transport retries even with retry_times=0.
                handler = admin._get_connection()
                handler.create_database.__wrapped__(
                    handler,
                    database,
                    properties={"test_owner": owner},
                    timeout=30,
                    context=admin._generate_call_context(),
                )
            except (grpc.RpcError, grpc.FutureTimeoutError, MilvusException, TimeoutError) as exc:
                uncertain = _lost_reply(exc)
                raise
            created = True
            assert owns_database(), database
            with ExitStack() as cleanup:
                client = cleanup.enter_context(closing(self._dedicated_client(database)))
                assert client._generate_call_context().get_db_name() == database
                invalid = cf.gen_unique_str("bad-name")

                def remove_unexpected_collection():
                    nonlocal safe_to_drop
                    safe_to_drop = False
                    assert owns_database() and client._generate_call_context().get_db_name() == database
                    remaining = set(_cleanup_read(partial(_cleanup_inventory, client, "list_collections")))
                    if not remaining:
                        safe_to_drop = True
                        return
                    assert remaining == {invalid}, remaining

                    def describe_invalid(end=None):
                        deadline = time.monotonic() + 20
                        if end is not None:
                            deadline = min(deadline, end)
                        reader = _bounded_reader(
                            client,
                            invalid,
                            deadline,
                            "describe_collection",
                            before_attempt=_CleanupPoll(deadline).record_send,
                        )
                        return _cleanup_read(
                            partial(_describe_cleanup_target, reader, database, invalid), deadline=deadline
                        )

                    info = describe_invalid()
                    if not (info["collection_name"] == invalid and info["description"] == owner):
                        raise AssertionError("Ownership mismatch for %s" % invalid)
                    collection_id = info["collection_id"]

                    def verify_owner(deadline):
                        assert owns_database(deadline) and client._generate_call_context().get_db_name() == database
                        try:
                            current = describe_invalid(deadline)
                        except MilvusException as exc:
                            if _collection_missing(exc, database, invalid):
                                return False
                            raise
                        return (current["collection_name"], current["description"], current["collection_id"]) == (
                            invalid,
                            owner,
                            collection_id,
                        )

                    assert owns_database() and client._generate_call_context().get_db_name() == database
                    late = drop_owned(
                        client,
                        "collection",
                        invalid,
                        lambda: invalid in _cleanup_inventory(client, "list_collections"),
                        verify_owner,
                    )
                    safe_to_drop = True
                    assert not late, (invalid, "Drop acknowledgement timed out")

                cleanup.callback(remove_unexpected_collection)
                schema = client.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
                schema.add_field("id", DataType.INT64, is_primary=True)
                schema.add_field("score", DataType.INT64)
                before = set(client.list_collections())
                assert not before
                for name in ("", invalid):
                    assert owns_database()
                    fields = [("id", DataType.INT64, True), ("score", DataType.INT64, False)]
                    with _capture_create(client, database, name, single_attempt=True, expected_fields=fields) as (
                        calls,
                        replies,
                    ):
                        with pytest.raises(MilvusException) as failed:
                            client.create_collection(name, schema=schema, timeout=30)
                    after = set(client.list_collections())
                    record_property("invalid_name", repr((name, failed.value.code, calls, before, after)))
                    assert after == before
                    if name:
                        reason = f"Invalid collection name: {name}. collection name can only contain numbers, letters and underscores"
                        _check_create_refusal(replies, failed.value, reason)
                    else:
                        assert isinstance(failed.value, ParamError) and failed.value.code == 1 and not calls
                        assert "`collection_name` value  is illegal" in failed.value.message
        finally:
            if uncertain:
                deadline = time.monotonic() + 30
                poll = _CleanupPoll(deadline)
                while True:
                    if owns_database(deadline, poll.record_send):
                        break
                    if time.monotonic() >= deadline:
                        pytest.fail(f"Unresolved CreateDatabase for {database}")
                    poll.wait(0.25)
            owned = safe_to_drop and owns_database()
            if safe_to_drop and created:
                assert owned, database
            if owned:
                late = drop_owned(
                    admin,
                    "database",
                    database,
                    lambda: database in _cleanup_inventory(admin, "list_database"),
                    owns_database,
                )
                assert not late, (database, "Drop acknowledgement timed out")


class TestVectorlessSchemaConversion(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    def test_bm25_generated_vector(self, record_property, owned_collections):
        """
        target: classify a generated vector at collection creation without historical backfill
        method: try Load before indexing, then search two equal-length documents before and after reload
        expected: missing index returns 700 and BM25 ranks higher term frequency first
        """
        dtype = DataType.SPARSE_FLOAT_VECTOR
        function_type = FunctionType.BM25
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        owner = uuid4().hex
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False, description=owner)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("doc", DataType.VARCHAR, max_length=512, enable_analyzer=True)
        schema.add_field("generated", dtype)
        schema.add_function(
            Function(
                name="embed",
                function_type=function_type,
                input_field_names=["doc"],
                output_field_names=["generated"],
                params={},
            )
        )
        initial = self._create_for_test(
            client,
            name,
            owned=owned_collections,
            schema=schema,
            consistency_level="Strong",
            return_description=True,
            create_timeout=30,
        )
        identity = initial["collection_id"]
        mutation_options = {"retry_times": 0}
        assert _read_metadata(client.list_indexes, name) == []

        missing = _rejected_submission(client, name, 700, f"index not found[collection={name}]")
        assert _read_metadata(client.get_load_state, name)["state"].name == "NotLoad"
        record_property("function_missing_index", repr(("bm25", _rpc_diagnostic(missing))))
        _check_rejection_metadata(client, name, initial)
        index = client.prepare_index_params()
        index.add_index("generated", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        assert len(index) == 1
        _wait_for_ready(client.create_index, name, index, timeout=180)
        rows = [
            {"id": 1, "doc": "snowy mountain summit summit"},
            {"id": 2, "doc": "software database engineering summit"},
        ]
        reply = client.insert(name, [row.copy() for row in rows], **mutation_options)
        _check_write(reply, "insert", [1, 2])
        _flush_once(client, name)
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
            _load_once(client, name)
            assert _read_metadata(client.get_load_state, name)["state"].name == "Loaded"
            description = client.describe_collection(name)
            if not ((description["collection_name"], description["description"]) == (name, owner)):
                raise AssertionError("Ownership mismatch for %s" % name)
            assert description["collection_id"] == identity
            [bound] = description["functions"]
            assert bound["name"] == "embed" and bound["type"] == function_type
            assert list(bound["input_field_names"]) == ["doc"]
            assert list(bound["output_field_names"]) == ["generated"]
            fields = {f["name"]: f for f in description["fields"]}
            assert set(fields) == {"id", "doc", "generated"}
            field = fields["generated"]
            assert list(bound["input_field_ids"]) == [fields["doc"]["field_id"]]
            assert list(bound["output_field_ids"]) == [field["field_id"]]
            spec = _wait_for_index_rows(client, name, "generated", len(rows), timeout=180, reject_extra=True)
            assert spec["field_name"] == "generated" and spec["metric_type"] == "BM25", spec
            assert spec["index_type"] == "SPARSE_INVERTED_INDEX", spec
            assert field["type"] == dtype and field["is_function_output"]
            result = client.query(name, filter="id >= 0", output_fields=["id", "doc"], consistency_level="Strong")
            assert all(type(row["id"]) is int for row in result), result
            assert sorted(result, key=lambda item: item["id"]) == rows
            probes = rows if reload else rows[::-1]
            assert len(description["fields"]) == len(initial["fields"]) == 3
            assert fields == {f["name"]: f for f in initial["fields"]}
            assert len({f["field_id"] for f in fields.values()}) == 3, fields
            assert fields["id"]["type"] == DataType.INT64 and fields["doc"]["type"] == DataType.VARCHAR
            assert type(description["collection_id"]) is int
            assert initial["auto_id"] is False and initial["enable_dynamic_field"] is False
            assert description["auto_id"] is False and description["enable_dynamic_field"] is False
            assert type(bound["id"]) is int and bound["id"] > 0, bound
            for key, item in fields.items():
                assert type(item["field_id"]) is int and item["field_id"] > 0, item
                assert item.get("is_primary", False) is (key == "id"), item
                if key != "generated":
                    assert item.get("nullable", False) is False, item
                assert item.get("is_function_output", False) is (key == "generated"), item
            params = fields["doc"]["params"]
            assert type(params["max_length"]) is int and params["max_length"] == 512, params
            assert isinstance(params["enable_analyzer"], str) and params["enable_analyzer"].lower() == "true", params
            assert initial["functions"] == description["functions"], bound
            _check_total(client, name, len(rows))
            hits = client.search(
                name,
                data=[row["doc"] for row in probes],
                anns_field="generated",
                search_params={"metric_type": "BM25"},
                limit=1,
                output_fields=["doc"],
                consistency_level="Strong",
            )
            assert len(hits) == len(rows)
            for row, group in zip(probes, hits):
                [hit] = group
                assert hit["id"] == row["id"] and hit["entity"] == {"doc": row["doc"]}
                assert type(hit["id"]) is int, hit
                score = hit["distance"]
                assert type(score) in (int, float) and math.isfinite(score) and score > 0, hit
            [ranked] = client.search(
                name,
                data=["summit"],
                anns_field="generated",
                search_params={"metric_type": "BM25"},
                limit=2,
                output_fields=["doc"],
                consistency_level="Strong",
            )
            assert len(ranked) == len(rows)
            for hit, row in zip(ranked, rows):
                assert type(hit["id"]) is int and hit["id"] == row["id"]
                assert hit["entity"] == {"doc": row["doc"]}
                assert type(hit["distance"]) in (int, float) and math.isfinite(hit["distance"])
            assert ranked[0]["distance"] > ranked[1]["distance"] > 0, ranked
            record_property("embedding_control", repr((reload, [group[0]["id"] for group in hits])))

    @pytest.mark.tags(CaseLabel.L1)
    def test_loaded_round_trip(self, owned_collections):
        """F05/F06. Keep a scalar ledger through add, index, vector search and last-field drop."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        # Step 1: Prepare a loaded scalar collection with historical data.
        self._create(client, name, owned=owned_collections, indexed=True)
        old = {"id": 1, "score": 10, "tag": "before"}
        new = [{"id": i, "score": 20, "tag": "after"} for i in range(2, 2 + INDEX_ROWS)]
        _check_write(client.insert(name, [old.copy()], retry_times=0), "insert", [1])
        _flush_once(client, name)
        _check_total(client, name, 1)
        # Step 2: Add the first vector field and verify the pre-index read/write window.
        client.add_collection_field(
            name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=2, nullable=True
        )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _check_ledger_rows(read_rows(client, name, ["id", "emb"]), [{"id": 1, "emb": None}])
        batch = [dict(row, emb=[float(row["id"] - 1), 0.0]) for row in new]
        _check_write(client.insert(name, deepcopy(batch), retry_times=0), "insert", range(2, 2 + INDEX_ROWS))
        _flush_once(client, name)
        with _rejected_search(client, client._get_connection(), name, "vector", "emb", topk="2", unindexed=True):
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=2)

        _check_total(client, name, 1 + len(new))
        victim = {"id": INDEX_ROWS + 2, "score": 0, "tag": "delete-in-2027"}
        _check_write(client.insert(name, [dict(victim, emb=None)], retry_times=0), "insert", [victim["id"]])
        _check_total(client, name, 2 + len(new))
        _check_ledger_rows(list(_get_strong_by_int_ids(client, name, [victim["id"]], list(victim))), [victim])
        old = dict(old, score=1999)
        _check_write(client.upsert(name, [dict(old, emb=None)], retry_times=0), "upsert", [1])
        _check_total(client, name, 2 + len(new))
        _check_delete(client.delete(name, ids=[victim["id"]], retry_times=0), 1)
        expected = [old] + new
        _check_total(client, name, len(expected))
        _check_concurrent_reads(client, name, list(old), [old["id"], 2, new[-1]["id"], victim["id"]], expected)
        _check_ledger_rows(
            list(_get_strong_by_int_ids(client, name, [old["id"]], ["emb"])),
            [{"id": old["id"], "emb": None}],
        )
        with _rejected_search(client, client._get_connection(), name, "vector", "emb", unindexed=True):
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=1)

        # Top-k cannot detect corruption in the rest of the batch.
        vector_rows = [dict(old, emb=None), *batch]
        _check_strong_rows(client, name, vector_rows)
        # Step 3: Check the missing-index load error, then build the index and search.
        before_load = _read_metadata(client.describe_collection, name)
        _wait_for_ready(client.release_collection, name, timeout=120)
        _rejected_submission(
            client, name, 1100, "there is no vector index on field: [emb], please create index firstly"
        )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        _check_rejection_metadata(client, name, before_load, indexes=["score"])
        indexes = client.prepare_index_params()
        indexes.add_index("emb", index_type="FLAT", metric_type="L2")
        _create_index_once(client, name, indexes)
        _check_index_definition(client, name, "emb", "FLAT", "L2")
        _load_once(client, name)
        _check_strong_rows(client, name, vector_rows)
        hits = client.search(name, data=[[2.25, 0.0]], anns_field="emb", limit=3)
        assert len(hits) == 1, hits
        assert all(type(hit["id"]) is int and type(hit["distance"]) is float for hit in hits[0]), hits
        assert [hit["id"] for hit in hits[0]] == [3, 4, 2]
        assert [hit["distance"] for hit in hits[0]] == [0.0625, 0.5625, 1.5625]
        # Step 4: Drop the last vector field and reconcile the scalar ledger.
        client.drop_collection_field(name, retry_times=0, field_name="emb")
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        fields = client.describe_collection(name)["fields"]
        assert len(fields) == len(old), fields
        assert {f["name"]: f["type"] for f in fields} == {
            "id": DataType.INT64,
            "score": DataType.INT32,
            "tag": DataType.VARCHAR,
        }
        assert _read_metadata(client.list_indexes, name) == ["score"]
        with _rejected_search(client, client._get_connection(), name, "vector"):
            client.search(name, data=[[1.0, 0.0]], limit=1)

        _check_ledger_rows(read_rows(client, name, list(old)), expected)
        _check_dropped_projection(client, name, "emb")
        _release_and_verify(client, name)
        _load_once(client, name)
        _check_ledger_rows(read_rows(client, name, list(old)), expected)
        _check_dropped_projection(client, name, "emb")

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("index_type", ["FLAT", "IVF_FLAT"])
    def test_online_vector_round_trip(self, index_type, record_property, monkeypatch, owned_collections):
        """TC-L0-03. Exactly one load, no release during either transition."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        total = transition_rows(record_property)
        coord_log = evidence_setting("VECTORLESS_COORD_TRACE_FILE")
        access_log = evidence_setting("VECTORLESS_PROXY_ACCESS_LOG")
        record_property("transition_log_sources", repr((bool(coord_log), bool(access_log))))
        traces = {}
        if coord_log:
            with open(coord_log, encoding="utf-8") as stream:
                stream.seek(0, 2)
                coord_start = stream.tell()
        if access_log:
            with open(access_log, encoding="utf-8") as stream:
                stream.seek(0, 2)
                access_start = stream.tell()
        stage = "scalar"
        lifecycle = []
        searches = set()

        def observe(method, original):
            def invoke(request, *args, **kwargs):
                if request.collection_name != name:
                    return original(request, *args, **kwargs)
                if method in ("LoadCollection", "ReleaseCollection"):
                    lifecycle.append(method)
                trace = uuid4().hex
                metadata = [
                    (k, v)
                    for k, v in kwargs.get("metadata") or ()
                    if k not in ("client-request-id", "client_request_id")
                ]
                kwargs["metadata"] = [*metadata, ("client-request-id", trace)]
                record_property("transition_request", repr((stage, method, name, trace, time.time_ns())))
                response = original(request, *args, **kwargs)
                status = getattr(response, "status", response)
                traces[trace] = (stage, method, status.code)
                record_property(
                    "transition_response",
                    repr((stage, method, trace, status.code, bool(status.reason), status.error_code)),
                )
                if method == "Search":
                    searches.add(stage)
                return response

            return invoke

        def bind(stub):
            for method in ("LoadCollection", "ReleaseCollection", "Search", "Query"):
                monkeypatch.setattr(stub, method, observe(method, getattr(stub, method)))

        _watch_stubs(client._get_connection(), monkeypatch, bind)
        # Step 1: Load once and establish the scalar baseline.
        self._create(client, name, owned=owned_collections, num_shards=1)
        _load_once(client, name)
        initial = client.describe_collection(name)
        identity = initial["collection_id"]
        assert type(identity) is int and identity > 0
        scalar_fields = {field["name"]: field for field in initial["fields"]}
        assert len(initial["fields"]) == len(scalar_fields), initial["fields"]
        assert {key: field["type"] for key, field in scalar_fields.items()} == {
            "id": DataType.INT64,
            "score": DataType.INT32,
            "tag": DataType.VARCHAR,
        }
        vector_field = None
        base = {"id": 0, "score": 7, "tag": "old"}
        _check_write(client.insert(name, [base.copy()], retry_times=0), "insert", [0])
        _flush_once(client, name)
        history = _stable_flushed_segments(client, name, 1, timeout=120, l1_only=True)
        assert all(segment.collection_id == identity for segment in history), history
        probe = [1.25, 0.0, 0.0, 0.0]

        def check_stage(expected_fields, expected_rows):
            nonlocal vector_field
            info = client.describe_collection(name)
            state = _read_metadata(client.get_load_state, name)
            indexes = _read_metadata(client.list_indexes, name)
            record_property("transition_schema", repr((stage, info, state, indexes)))
            assert state["state"] == LoadState.Loaded
            assert indexes == (["emb"] if stage == "searchable" else [])
            assert info["num_shards"] == 1 and len(client.list_partitions(name)) == 1
            assert info["collection_id"] == identity
            fields = {field["name"]: field for field in info["fields"]}
            assert fields.keys() == expected_fields and len(info["fields"]) == len(fields)
            assert len({field["field_id"] for field in info["fields"]}) == len(fields)
            assert {key: fields[key] for key in base} == scalar_fields
            if "emb" in expected_fields:
                emb = fields["emb"]
                assert emb["type"] == DataType.FLOAT_VECTOR and emb["nullable"] is True
                assert type(emb["params"]["dim"]) is int and emb["params"]["dim"] == 4
                if stage == "unindexed":
                    vector_field = emb
                else:
                    assert emb == vector_field
            _check_total(client, name, len(expected_rows))
            actual = read_rows(client, name, list(base))
            record_property("transition_read", repr((stage, len(actual), actual[:1], actual[-1:])))
            _check_ledger_rows(actual, expected_rows, stage)

        check_stage(set(base), [base])
        with _rejected_search(client, client._get_connection(), name, "vector", vector=tuple(probe)):
            client.search(name, data=[probe], limit=1)

        # Step 2: Add the first vector field online and check the historical NULL.
        stage = "unindexed"
        client.add_collection_field(
            name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
        )
        check_stage(set(base) | {"emb"}, [base])
        historical = _get_strong_by_int_ids(client, name, [0], ["id", "emb"])
        record_property("historical_vector", repr(historical))
        _check_ledger_rows(list(historical), [{"id": 0, "emb": None}])
        with _rejected_search(
            client, client._get_connection(), name, "vector", "emb", vector=tuple(probe), unindexed=True
        ):
            client.search(name, data=[probe], anns_field="emb", limit=1)

        # Step 3: Build the index and verify search and scalar readback.
        rows = [{"id": i, "score": 100_000 + i, "tag": "new"} for i in range(1, total + 1)]
        batch = [dict(row, emb=[float(row["id"]), 0.0, 0.0, 0.0]) for row in rows]
        _check_write(client.insert(name, batch, retry_times=0), "insert", range(1, total + 1))
        _flush_once(client, name)
        idx = client.prepare_index_params()
        idx.add_index(
            "emb", index_type=index_type, metric_type="L2", params={"nlist": 1} if index_type == "IVF_FLAT" else {}
        )
        stage = "searchable"
        started = time.monotonic()
        try:
            _create_index_once(client, name, idx)
            _check_index_definition(client, name, "emb", index_type, "L2")
            segments = _stable_flushed_segments(client, name, total + 1, timeout=180, indexes=("emb",), l1_only=True)
            assert all(segment.collection_id == identity for segment in segments), segments
            # Sort can replace the one-row scalar segment while the index is built.
            # A merged segment containing new vectors must still prove index readiness.
            [original] = history
            targets = []
            for seg in segments:
                assert (seg.partition_id, seg.insert_channel) == (original.partition_id, original.insert_channel), seg
                if seg.segment_id == original.segment_id:
                    assert seg.num_rows == 1, seg
                elif list(seg.compaction_from) == [original.segment_id]:
                    assert seg.is_sorted and seg.num_rows == 1, seg
                else:
                    targets.append(seg)
            record_property("indexed_segments", repr([(s.segment_id, s.num_rows, s.state_name) for s in targets]))
            assert targets and all(seg.num_rows >= total for seg in targets), segments
            if index_type == "IVF_FLAT":
                [target] = targets
                record_property(
                    "vectorless_index",
                    f"VECTORLESS_INDEX collectionID={identity} indexID=0 rows={total + 1} segmentID={target.segment_id}",
                )
            if coord_log:
                builds, view = _wait_index_trace(
                    coord_log, coord_start, identity, targets, index_type, require_view=True
                )
                record_property("query_view_index_finished", repr((identity, view, builds, index_type)))
            elif index_type == "IVF_FLAT":
                record_property("physical_index_build", "unverified: no coordinator trace")
            deadline = time.monotonic() + 120
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, "Search was not ready within 120 seconds of index readiness"
                try:
                    reader = _bounded_reader(client, name, deadline, "search")
                    result = reader.search(name, data=[probe], anns_field="emb", limit=1, timeout=min(10, remaining))
                    record_property("first_search_seconds", time.monotonic() - started)
                    assert time.monotonic() <= deadline, "First search finished after the readiness deadline"
                    break
                except MilvusException as exc:
                    if not _emb_index_not_loaded(exc):
                        raise
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
        except (MilvusException, AssertionError, TimeoutError) as failure:
            record_property("search_failure", repr(_rpc_diagnostic(failure)))
            for label, methods, inspect_state in (
                ("load", ("get_load_state", "get_loading_progress"), lambda reader: reader.get_load_state(name)),
                ("index", ("describe_index",), lambda reader: reader.describe_index(name, "emb")),
                ("segments", ("get_persistent_segment_infos",), lambda reader: reader.list_persistent_segments(name)),
            ):
                try:
                    reader = _bounded_reader(client, name, time.monotonic() + 5, *methods)
                    record_property(f"{label}_at_failure", repr(inspect_state(reader)))
                except (MilvusException, grpc.RpcError, AssertionError, TimeoutError, grpc.FutureTimeoutError) as exc:
                    record_property(f"{label}_observation_error", repr(_rpc_diagnostic(exc)))
            raise
        record_property("transition_top1", repr((probe, result)))
        assert len(result) == 1, result
        assert all(type(hit["id"]) is int and type(hit["distance"]) is float for hit in result[0]), result
        assert [hit["id"] for hit in result[0]] == [1]
        assert [hit["distance"] for hit in result[0]] == [0.0625]
        null_hits = client.search(
            name, data=[probe], anns_field="emb", filter="id == 0", limit=1, consistency_level="Strong"
        )
        assert len(null_hits) == 1 and not null_hits[0], null_hits
        vectors = read_rows(client, name, ["id", "emb"], strict_float32=True)
        expected_vectors = [{"id": 0, "emb": None}] + [
            {"id": i, "emb": [float(i), 0.0, 0.0, 0.0]} for i in range(1, total + 1)
        ]
        _check_ledger_rows(vectors, expected_vectors, stage)
        check_stage(set(base) | {"emb"}, [base] + rows)

        # Step 4: Drop the last vector field online and verify the final scalar state.
        stage = "dropped"
        client.drop_collection_field(name, retry_times=0, field_name="emb")
        check_stage(set(base), [base] + rows)
        _check_dropped_projection(client, name, "emb")
        assert _read_metadata(client.list_indexes, name) == []
        with _rejected_search(client, client._get_connection(), name, "vector", vector=tuple(probe)):
            client.search(name, data=[probe], limit=1)

        record_property("transition_lifecycle", repr(lifecycle))
        assert searches == {"scalar", "unindexed", "searchable", "dropped"}, searches
        assert lifecycle == ["LoadCollection"], lifecycle
        if access_log:
            with open(access_log, encoding="utf-8") as stream:
                stream.seek(access_start)
                deadline = time.monotonic() + 30
                pending = dict(traces)
                while pending:
                    for line in stream:
                        match = re.search(r"\[traceID: ([a-f0-9]{32})\]", line)
                        if not match or match[1] not in pending:
                            continue
                        phase, entry, code = pending[match[1]]
                        assert "[ACCESS]" in line and f" {entry} [status:" in line and f"[code: {code}]" in line
                        record_property("transition_proxy", repr((phase, entry, code, match[1])))
                        del pending[match[1]]
                    assert time.monotonic() < deadline, pending
                    if pending:
                        time.sleep(min(0.1, max(0, deadline - time.monotonic())))


def _config_bool(value):
    # Match strconv.ParseBool without treating malformed evidence as a disabled flag.
    if value in ("1", "t", "T", "true", "True", "TRUE"):
        return True
    assert value in ("0", "f", "F", "false", "False", "FALSE"), value
    return False


def _stable_flushed_segments(
    client,
    name,
    total,
    *,
    timeout,
    indexes=(),
    minimum=1,
    l1_only=False,
    mix_input=False,
    pk_window=20,
    serving_timeout=0,
    observation=None,
):
    """Wait for stable inputs. DataCoord can admit unsorted L1 via a private PK lookup index.
    Only the resulting plan proves Mix admission.
    """
    deadline = time.monotonic() + timeout
    reader = _bounded_reader(client, name, deadline, "describe_collection")
    collection_id = reader.describe_collection(name, timeout=min(10, timeout))["collection_id"]
    assert collection_id > 0, collection_id
    if mix_input:
        serving = _bounded_reader(client, name, deadline, "get_query_segment_info")
    previous = None
    stable_since = 0.0
    pk_budgeted = False
    while True:
        segments = _handoff_segments(client, name, deadline)
        assert all(seg.collection_id == collection_id and seg.segment_id > 0 for seg in segments), segments
        snapshot = {
            seg.segment_id: (seg.partition_id, seg.num_rows, seg.storage_version, seg.level_name, seg.is_sorted)
            for seg in segments
        }
        assert len(snapshot) == len(segments), segments
        rows = sum(seg.num_rows for seg in segments)
        ready = (
            len(segments) >= minimum
            and (not indexes or rows > 0)
            and all(
                seg.state_name == "Flushed" and (seg.level_name == "L1" or (not l1_only and seg.level_name == "L2"))
                for seg in segments
            )
            and (total is None or rows == total)
        )
        now = time.monotonic()
        assert now < deadline, (name, total, segments)
        # Credit elapsed time only for the same flushed inputs across an L0 rewrite.
        # Still require fresh matching snapshots, index checks and serving IDs on each Mix.
        if observation is not None and (not ready or observation.get("inputs") != (collection_id, snapshot)):
            observation.clear()
        stable = ready and snapshot == previous
        if stable and mix_input and pk_window and not all(s.is_sorted for s in segments):
            # The private PK index can lag publication. Only the plan proves admission.
            # Reserve the window only once. A replacement resets stability, not the budget.
            if not pk_budgeted:
                deadline += pk_window
                pk_budgeted = True
                serving = _bounded_reader(client, name, deadline, "get_query_segment_info")
            since = observation["since"] if observation else stable_since
            stable_left = since + pk_window - now
            if stable_left > 0:
                time.sleep(min(1, stable_left, deadline - now))
                continue
        if ready and mix_input:
            # Sort may replace a candidate while QueryNode is still serving its predecessor.
            loaded = {
                (s.collection_id, s.partition_id, s.segment_id)
                for s in serving.list_loaded_segments(name)
                if s.state_name == "Sealed"
            }
            assert time.monotonic() < deadline, (name, snapshot, loaded)
            ready = loaded == {(collection_id, s.partition_id, s.segment_id) for s in segments}
            if not ready and serving_timeout:
                # Preserve the transition's separate serving allowance once, even on reselection.
                deadline += serving_timeout
                serving_timeout = 0
                serving = _bounded_reader(client, name, deadline, "get_query_segment_info")
        if observation is not None:
            if not ready:
                observation.clear()
            elif not observation:
                observation.update(inputs=(collection_id, snapshot), since=time.monotonic())
        if stable and ready:
            return segments
        stable_since = time.monotonic()
        previous = snapshot if ready else None
        if ready:
            for index in indexes:
                info = _wait_for_index_rows(client, name, index, rows, timeout=deadline - time.monotonic())
                assert info["field_name"] == index, info
        # Index polling counts toward the minimum interval between snapshots.
        delay = min(deadline, stable_since + 0.15) - time.monotonic()
        if delay > 0:
            time.sleep(delay)


def _handoff_segments(client, name, deadline, minimum_l1=0):
    # A merge can retire a source between the proxy's ID lookup and segment detail read.
    reader = _bounded_reader(client, name, deadline, "get_persistent_segment_infos")
    options = {}
    for attempt in range(3):
        try:
            segments = reader.list_persistent_segments(name, **options)
            assert len({s.segment_id for s in segments}) == len(segments), segments
            # Sort can retire an ID during DataCoord's healthy-segment filter. In that
            # case the RPC succeeds with a short list, even before auto Mix is enabled.
            if not minimum_l1 or sum(s.level_name == "L1" for s in segments) >= minimum_l1:
                return segments
            assert attempt < 2 and deadline - time.monotonic() > 0.1, (name, minimum_l1, segments)
        except MilvusException as exc:
            if not is_segment_not_found(exc) or attempt == 2 or deadline - time.monotonic() <= 0.1:
                raise
        time.sleep(0.1)
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, "segment read deadline exceeded")
        options["timeout"] = min(10, remaining)


def _mix_outputs(targets, segments):
    """Match a possible one-to-one Sort replacement. The task history must still prove the edge."""
    outputs = {}
    seen = set()
    for segment in segments:
        sid = segment.segment_id
        assert sid > 0 and sid not in seen, segment
        seen.add(sid)
        if sid not in targets:
            if not segment.is_sorted or len(segment.compaction_from) != 1:
                return None
            [sid] = segment.compaction_from
        if sid not in targets or sid in outputs:
            return None
        outputs[sid] = segment
    return outputs if outputs.keys() == set(targets) else None


class TestVectorlessCompaction(VectorlessTestBase):
    def _compaction_setting(self, uri, key, *, default=None):
        if not uri:
            pytest.fail("Compaction settings require an HTTPS MILVUS_MANAGEMENT_URI", pytrace=False)
        entry = _config_entry(uri, key)
        if default is not None and "value" not in entry:
            return default
        parse = _config_bool if type(default) is bool else _config_int64
        return parse(entry["value"])

    @staticmethod
    def _live_rows(client, name, rows):
        _check_total(client, name, len(rows))
        for offset in range(0, len(rows), 3000):
            batch = rows[offset : offset + 3000]
            expr = f"id >= {batch[0]['id']} and id <= {batch[-1]['id']}"
            with _check_query(client, name, expr, list(batch[0])):
                actual = read_rows(client, name, list(batch[0]), expr, strict_float32="emb" in batch[0])
            _check_ledger_rows(actual, batch, (name, offset))

    @staticmethod
    def _completed_plans(client, job, *, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + 30
        reader = _bounded_reader(client, job, deadline, "get_compaction_plans")
        result = reader.get_compaction_plans(job)
        assert result.state.name == "Completed", (job, result.state)
        plans = result.plans
        assert plans and len({plan.plan_id for plan in plans}) == len(plans), plans
        for plan in plans:
            assert plan.plan_id > 0, plan
            # The legacy target mirrors the first output, or -1 for in-place L0 deletes.
            if plan.compaction_type.name == "Level0DeleteCompaction":
                assert not plan.targets and plan.target == -1, plan
            else:
                assert plan.targets and plan.target == plan.targets[0], plan
        return plans

    @staticmethod
    def _check_plan_segments(plan):
        # Cleaned retains the original failure reason even after a failed task leaves the queue.
        assert not plan.failure_reason and plan.state.name not in {"Failed", "Timeout"}, (plan, plan.failure_reason)
        for ids in (plan.sources, plan.targets):
            assert len(set(ids)) == len(ids) and all(type(sid) is int and sid > 0 for sid in ids), plan

    @staticmethod
    def _merge_source_identity(client, name, sources, snapshot=None):
        cid = client.describe_collection(name)["collection_id"]
        # These single-partition cases need the SDK snapshot. Check partition IDs against the current serving inputs.
        if snapshot is None:
            snapshot = client.list_persistent_segments(name)
        segments = [seg for seg in snapshot if seg.segment_id in sources]
        assert segments and len(segments) == len(sources) and {seg.segment_id for seg in segments} == sources, segments
        assert all(seg.collection_id == cid for seg in segments), segments
        partition = segments[0].partition_id
        assert partition > 0 and all(seg.partition_id == partition for seg in segments), segments
        return cid, partition

    @staticmethod
    def _serving_ids(observed, identity, segments):
        sealed = [s for s in observed if s.state_name == "Sealed"]
        physical = {s.segment_id: s for s in segments if s.state_name == "Flushed"}
        for segment in sealed:
            assert (segment.collection_id, segment.partition_id) == identity, (segment, identity)
            if segment.segment_id in physical:
                source = physical[segment.segment_id]
                assert (segment.num_rows, segment.is_sorted) == (source.num_rows, source.is_sorted), segment
        return {s.segment_id for s in sealed}

    @staticmethod
    def _wait_mix_view(client, name, identity, expected, rows, *, timeout=120):
        expected_ids = expected.keys()
        # Sort may replace an output before the first serving snapshot or during reload.
        deadline = time.monotonic() + timeout
        reader = _bounded_reader(client, name, deadline, "get_query_segment_info", "query")
        while True:
            active = _handoff_segments(client, name, deadline)
            serving = TestVectorlessCompaction._serving_ids(reader.list_loaded_segments(name), identity, active)
            persisted = {s.segment_id for s in active if s.level_name == "L1" and s.state_name == "Flushed"}
            assert time.monotonic() < deadline, (expected_ids, persisted, serving)
            outputs = _mix_outputs(expected_ids, active) if persisted == serving else None
            if outputs is not None:
                for sid, seg in outputs.items():
                    original = expected[sid]
                    assert seg.level_name == "L1" and seg.state_name == "Flushed", seg
                    assert (seg.insert_channel, seg.num_rows) == (original.insert_channel, original.num_rows), seg
                    if seg.segment_id == sid:
                        assert sorted(seg.compaction_from) == sorted(original.compaction_from), seg
                        assert seg.is_sorted == original.is_sorted, seg
                    else:
                        assert not original.is_sorted, original
                changed = persisted - expected_ids
                if changed:
                    plans = (
                        _bounded_reader(client, name, deadline, "get_compaction_tasks")
                        .list_compaction_tasks(name)
                        .plans
                    )
                    [channel] = {s.insert_channel for s in expected.values()}
                    sorts = TestVectorlessCompaction._completed_rewrites(plans, identity, channel, "SortCompaction")
                    if not changed <= sorts.keys():
                        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
                        continue
                    current = {s.segment_id: s for s in active}
                    for sid in changed:
                        TestVectorlessCompaction._check_merge_targets(sorts[sid], current, identity, serving=serving)
                # These snapshots follow a full flush and merge, with no intervening writes.
                assert len(active) == len(expected_ids), (expected_ids, active)
                assert all(type(s.num_rows) is int and s.num_rows > 0 for s in active), active
                assert sum(s.num_rows for s in active) == len(rows), (len(rows), active)
                break
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        assert all((s.collection_id, s.partition_id) == identity for s in active), active
        TestVectorlessCompaction._live_rows(reader, name, rows)
        return outputs

    @staticmethod
    def _check_merge_targets(plan, persisted, identity, *, serving=None, successors=None, manual=None):
        history = None
        end = time.monotonic() + 10
        assert (plan.collection_id, plan.partition_id) == identity, (plan, identity)
        for sid in plan.targets:
            direct = successors.get(sid, plan) if successors else plan
            if direct is not plan:
                sid = direct.target
            assert sid in persisted, (plan, persisted)
            target = persisted[sid]
            original = target.segment_id == sid and sorted(target.compaction_from) == sorted(plan.sources)
            if manual and original:
                client, name, inputs = manual
                # mergeSplit cannot mark an unsorted input sorted without a separate Sort.
                if any(not seg.is_sorted and seg.segment_id in plan.sources for seg in inputs):
                    assert not target.is_sorted, target
                if history is None:
                    history = (
                        _bounded_reader(client, name, end, "get_compaction_tasks").list_compaction_tasks(name).plans
                    )
                assert not any(p.compaction_type.name == "SortCompaction" and sid in p.targets for p in history), target
            if manual and direct.compaction_type.name == "MixCompaction" and not original:
                [parent] = target.compaction_from
                assert parent > 0 and parent not in plan.sources, (plan, target)
                if target.segment_id != sid:
                    assert parent == sid, (plan, target)
                    sid = target.segment_id
                else:
                    assert parent not in persisted and (serving is None or parent not in serving), (plan, target)
                client, name, _ = manual
                while True:
                    if history is None:
                        remaining = end - time.monotonic()
                        assert remaining > 0, (plan, sid)
                        history = (
                            _bounded_reader(client, name, end, "get_compaction_tasks")
                            .list_compaction_tasks(name, timeout=remaining)
                            .plans
                        )
                        assert time.monotonic() < end, (plan, sid)
                    sorts = [p for p in history if p.compaction_type.name == "SortCompaction" and sid in p.targets]
                    if sorts:
                        [direct] = sorts
                        if direct.state.name != "MetaSaved" or direct.failure_reason:
                            break
                    history = None
                    time.sleep(min(0.2, max(0, end - time.monotonic())))
                assert direct.state.name in {"Completed", "Cleaned"} and not direct.failure_reason, direct
                assert (
                    direct.plan_id > 0
                    and direct.trigger_id > 0
                    and direct.target == sid
                    and list(direct.targets) == [sid]
                ), direct
                assert (direct.collection_id, direct.partition_id) == identity and direct.channel == plan.channel, (
                    direct
                )
            if manual:
                owners = dict.fromkeys(plan.sources, plan.plan_id)
                for other in history:
                    if other.state.name in {"Completed", "Cleaned"} and not other.failure_reason and other.targets:
                        for source in set(other.sources) - set(other.targets):
                            assert owners.setdefault(source, other.plan_id) == other.plan_id, other
            if direct.compaction_type.name == "SortCompaction":
                assert target.is_sorted, target
            assert (target.collection_id, target.partition_id) == identity, (plan, target, identity)
            assert target.insert_channel and target.insert_channel == plan.channel, (plan, target)
            # The segment records its immediate inputs even when Mix publishes a sorted successor.
            assert direct.sources and sorted(target.compaction_from) == sorted(direct.sources), (direct, target)
            if serving is not None:
                assert sid in serving and target.state_name == "Flushed" and target.level_name == "L1", target
                assert type(target.is_sorted) is bool, target

    @staticmethod
    def _pending_score_rows(client, name, deadline=None, *, minimum=1):
        end = time.monotonic() + 30
        deadline = min(deadline, end) if deadline is not None else end
        reader = _bounded_reader(client, name, deadline, "describe_index")
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (name, "score index wait timed out")
            info = reader.describe_index(name, "score", timeout=min(10, remaining))
            assert time.monotonic() < deadline, (name, "score index wait timed out", info)
            assert info and info["field_name"] == info["index_name"] == "score", info
            assert info["index_type"] == "INVERTED" and info["state"] in {"Finished", "InProgress"}, info
            pending = info["pending_index_rows"]
            assert type(pending) is int and pending >= 0, info
            if pending or (
                info["state"] == "Finished" and (not minimum or info["indexed_rows"] == info["total_rows"] >= minimum)
            ):
                return pending
            time.sleep(min(0.2, max(0, deadline - time.monotonic())))

    @staticmethod
    def _completed_rewrites(plans, identity, channel, kind):
        assert len({p.plan_id for p in plans}) == len(plans), plans
        rewrites = {}
        retired = set()
        for plan in plans:
            if plan.compaction_type.name != kind or plan.state.name not in {"Completed", "Cleaned"}:
                continue
            if plan.failure_reason:
                continue
            assert (plan.collection_id, plan.partition_id) == identity and plan.channel == channel, plan
            assert plan.plan_id > 0 and plan.trigger_id > 0, plan
            assert len(plan.sources) == len(plan.targets) == 1 and plan.target == plan.targets[0] > 0, plan
            assert plan.sources[0] > 0, plan
            if kind == "BumpSchemaVersionCompaction" and plan.sources[0] == plan.target:
                # In-place bumps keep the same segment and add no lineage edge.
                continue
            assert plan.sources[0] != plan.target and plan.target not in rewrites, plan
            assert plan.sources[0] not in retired, plan
            retired.add(plan.sources[0])
            rewrites[plan.target] = plan
        return rewrites

    @staticmethod
    def _observe_auto_plans(plans, identities, terminal):
        # Inputs are fixed at submission. Outputs become stable only on success.
        assert len({item.plan_id for item in plans}) == len(plans), plans
        for item in plans:
            signature = (
                item.collection_id,
                item.partition_id,
                item.channel,
                item.trigger_id,
                item.compaction_type.name,
                tuple(sorted(item.sources)),
            )
            assert identities.setdefault(item.plan_id, signature) == signature, item
            if item.plan_id not in terminal and (
                item.state.name not in {"Completed", "Cleaned"} or item.failure_reason
            ):
                continue
            signature = (
                item.target,
                tuple(sorted(item.targets)),
            )
            if item.plan_id in terminal:
                prior, state, _ = terminal[item.plan_id]
                assert prior == signature and not item.failure_reason, item
                assert item.state.name in {state, "Cleaned"}, item
            terminal[item.plan_id] = (signature, item.state.name, item)
        # A successful plan can expire before the replacement is served.
        visible = {item.plan_id for item in plans}
        return [*plans, *(item for pid, (_, _, item) in terminal.items() if pid not in visible)]

    def _sorted_inputs(self, client, name, inputs, segments, deadline):
        # A schema rewrite and a Sort may both finish between two observations.
        [(cid, partition, channel)] = {(s.collection_id, s.partition_id, s.insert_channel) for s in inputs.values()}
        assert cid > 0 and partition > 0 and channel
        identities, terminal = {}, {}
        reader = _bounded_reader(client, name, deadline, "get_compaction_tasks")
        while True:
            current = {s.segment_id: s for s in segments if s.level_name == "L1"}
            assert len(current) == len(inputs), (inputs, current)
            assert all(
                (s.collection_id, s.partition_id, s.insert_channel) == (cid, partition, channel)
                and s.state_name == "Flushed"
                for s in current.values()
            ), current
            changed = current.keys() - inputs.keys()
            origins = {sid: sid for sid in inputs}
            ordering = {sid: seg.is_sorted for sid, seg in inputs.items()}
            if changed or terminal:
                plans = self._observe_auto_plans(reader.list_compaction_tasks(name).plans, identities, terminal)
                sorts = self._completed_rewrites(plans, (cid, partition), channel, "SortCompaction")
                bumps = self._completed_rewrites(plans, (cid, partition), channel, "BumpSchemaVersionCompaction")
                assert sorts.keys().isdisjoint(bumps), plans
                rewrites = sorts | bumps
                retired = [plan.sources[0] for plan in rewrites.values()]
                assert len(retired) == len(set(retired)), rewrites
                for plan in plans:
                    if plan.compaction_type.name == "MixCompaction":
                        assert not (inputs.keys() | current.keys()).intersection(plan.sources), plan
                for sid in changed:
                    chain = []
                    parent = sid
                    while parent not in inputs and parent in rewrites:
                        assert parent not in chain, rewrites
                        chain.append(parent)
                        parent = rewrites[parent].sources[0]
                    if parent not in inputs:
                        break
                    sorted_input = inputs[parent].is_sorted
                    for target in reversed(chain):
                        if target in sorts:
                            assert not sorted_input, sorts[target]
                            sorted_input = True
                    origins[sid] = parent
                    ordering[sid] = sorted_input
                    self._check_merge_targets(rewrites[sid], current, (cid, partition))
                if not current.keys().isdisjoint(retired) or not changed <= origins.keys():
                    time.sleep(min(0.5, max(0, deadline - time.monotonic())))
                    assert time.monotonic() < deadline, (name, changed)
                    if not current.keys().isdisjoint(retired):
                        segments = _stable_flushed_segments(
                            client,
                            name,
                            sum(s.num_rows for s in inputs.values()),
                            minimum=len(inputs),
                            mix_input=True,
                            pk_window=0,
                            timeout=deadline - time.monotonic(),
                            l1_only=True,
                        )
                    continue
            assert time.monotonic() < deadline, (name, changed)
            assert {origins[sid] for sid in current} == inputs.keys(), (inputs, current)
            for sid, seg in current.items():
                original = inputs[origins[sid]]
                assert seg.is_sorted == ordering[sid], seg
                if sid in inputs:
                    assert sorted(seg.compaction_from) == sorted(original.compaction_from), seg
                assert seg.num_rows == original.num_rows, seg
            return current

    @staticmethod
    def _check_manual_plans(plans, job, identity, inputs, *, l0=False):
        # A task and its output can agree on the same wrong channel. Anchor both to the original inputs.
        channels = {seg.segment_id: seg.insert_channel for seg in inputs}
        sources, targets = set(), set()
        for plan in plans:
            TestVectorlessCompaction._check_plan_segments(plan)
            assert plan.trigger_id == job and plan.state.name in {"Completed", "Cleaned"}, plan
            assert plan.compaction_type.name == ("Level0DeleteCompaction" if l0 else "MixCompaction"), plan
            assert (plan.collection_id, plan.partition_id) == identity, plan
            assert plan.sources and sources.isdisjoint(plan.sources), plans
            assert plan.channel and all(channels.get(sid) == plan.channel for sid in plan.sources), plan
            sources.update(plan.sources)
            if not l0:
                assert plan.targets and targets.isdisjoint(plan.targets), plans
                targets.update(plan.targets)
        assert sources.isdisjoint(targets), plans
        return sources, targets

    def _submit_manual_mix(self, client, name, identity, sources, deadline):
        if all(s.is_sorted for s in sources.values()):
            return _compact_once(client, name, identity[0], deadline=deadline), sources

        retry_delay = 1
        while True:
            try:
                job = _compact_once(client, name, identity[0], deadline=deadline, source_ids=sources.keys())
                return job, sources
            except MilvusException as exc:
                # Only this candidate mismatch is rejected before any plan is created.
                if (
                    exc.code != 5
                    or exc.message != "not all segment ids provided could be compacted: service internal error"
                ):
                    raise
            with _operation_budget(name, "Mix admission", deadline) as left:
                time.sleep(min(retry_delay, left))
            retry_delay = min(5, retry_delay * 2)
            current = _stable_flushed_segments(
                client,
                name,
                sum(s.num_rows for s in sources.values()),
                minimum=len(sources),
                mix_input=True,
                pk_window=0,
                timeout=deadline - time.monotonic(),
                l1_only=True,
            )
            sources = self._sorted_inputs(client, name, sources, current, deadline)

    @pytest.mark.parametrize(
        "indexed,scenario",
        [
            pytest.param(False, "smoke", id="ordinary_smoke", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param(True, "small", id="below_index_threshold", marks=pytest.mark.tags(CaseLabel.L1)),
        ],
    )
    def test_mix_compaction_serving_segments(self, indexed, scenario, record_property, owned_collections):
        """
        target: manual compaction of flushed segments with auto compaction disabled
        method: trace source and target IDs through the plan and serving view
        expected: multiple sources merge and the target serves the exact live rows
        """
        small = scenario == "small"
        fragments = 2 if scenario == "smoke" else 3
        chunk = INDEX_ROWS
        if small:
            uri = evidence_setting("MILVUS_MANAGEMENT_URI")
            if not uri:
                missing_evidence("F09 needs the index threshold from HTTPS management")
            coord_log = evidence_setting("VECTORLESS_COORD_TRACE_FILE")
            key = "indexCoord.segment.minSegmentNumRowsToEnableIndex"
            threshold = self._compaction_setting(uri, key)
            if threshold <= 3:
                missing_evidence("F09 needs three nonempty inputs with a combined size below the threshold")
            chunk = min(INDEX_ROWS, (threshold - 1) // 3)
            record_property("small_index_threshold", threshold)
        else:
            chunk = transition_rows(record_property, baseline=1536)
            record_property("manual_mix_rows_per_segment", chunk)
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(
            client,
            name,
            owned=owned_collections,
            num_shards=1,
            properties={"collection.autocompaction.enabled": "false"},
        )
        assert not _config_bool(client.describe_collection(name)["properties"]["collection.autocompaction.enabled"])
        if indexed:
            # Inline index_params would load before the explicit single-replica request.
            indexes = client.prepare_index_params()
            indexes.add_index("score", index_type="INVERTED")
            _create_index_once(client, name, indexes)
        rows = [{"id": i, "score": i % 13, "tag": f"r{i}"} for i in range(fragments * chunk)]
        for start in range(0, len(rows), chunk):
            batch = rows[start : start + chunk]
            _check_write(
                client.insert(name, [row.copy() for row in batch], retry_times=0), "insert", range(start, start + chunk)
            )
            _flush_once(client, name)
        _load_once(client, name, replica_number=1)
        replicas = client.describe_replica(name)
        record_property("handoff_replicas", repr(replicas))
        assert len(replicas) == 1, replicas
        before = _stable_flushed_segments(
            client,
            name,
            len(rows),
            minimum=fragments,
            mix_input=True,
            indexes=("score",) if indexed and not small else (),
            timeout=180,
            l1_only=True,
        )

        def check_rows(deadline=None):
            reader = _bounded_reader(client, name, deadline, "query") if deadline is not None else client
            _check_strong_rows(reader, name, rows)

        sources_before = {s.segment_id for s in before}
        _check_total(client, name, len(rows))
        assert all(type(seg.num_rows) is int for seg in before), before
        # Sort can retire an input during the count. Bind the verified snapshot to the first pinned request.
        pin_inputs = not all(s.is_sorted for s in before)
        identity = self._merge_source_identity(client, name, sources_before, before if pin_inputs else None)
        check_rows()
        assert _read_metadata(client.list_indexes, name) == (["score"] if indexed else [])

        def pending(deadline=None):
            if not indexed:
                return 0
            return self._pending_score_rows(client, name, deadline, minimum=0 if small else len(rows))

        if not small:
            assert pending() == 0
        observed = []
        deadline = time.monotonic() + 180

        def sample():
            segments = _handoff_segments(client, name, deadline)
            persisted = {s.segment_id for s in segments}
            before_pending = pending(deadline)
            reader = _bounded_reader(client, name, deadline, "get_query_segment_info")
            loaded = self._serving_ids(reader.list_loaded_segments(name), identity, segments)
            overlap = min(before_pending, pending(deadline))
            observed.append((persisted, loaded, overlap))
            return loaded, segments

        job, selected = self._submit_manual_mix(client, name, identity, {s.segment_id: s for s in before}, deadline)
        before = list(selected.values())
        sources_before = set(selected)
        assert type(job) is int and job > 0, job
        handler = client._get_connection()
        context = client._generate_call_context()
        while True:
            sample()
            check_rows(deadline)
            remaining = deadline - time.monotonic()
            assert remaining > 0, job
            info = get_compaction_state_info(handler, job, timeout=min(10, remaining), context=context)
            assert time.monotonic() < deadline, (job, info, observed[-1])
            assert info.failed_plan_no == info.timeout_plan_no == 0, (job, info)
            if info.state == "Completed":
                assert info.executing_plan_no == 0, (job, info)
                break
            time.sleep(min(0.2, max(0, deadline - time.monotonic())))
        plans = TestVectorlessCompaction._completed_plans(client, job, deadline=deadline)
        assert info.completed_plan_no == len(plans), (job, info, plans)
        sources, targets = self._check_manual_plans(plans, job, identity, before)
        assert any(len(plan.sources) >= 2 for plan in plans), (job, plans)
        assert sources <= sources_before and targets.isdisjoint(sources_before), (before, plans)
        if pin_inputs:
            assert sources == sources_before, (before, plans)
        deadline = time.monotonic() + 120
        while True:
            serving, snapshot = sample()
            check_rows(deadline)
            assert time.monotonic() < deadline, (job, plans, serving)
            unchanged = sources_before - sources
            if serving == observed[-1][0] and unchanged <= serving and sources.isdisjoint(serving):
                final = _mix_outputs(targets, (s for s in snapshot if s.segment_id not in unchanged))
                if final is not None:
                    break
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        for plan in plans:
            self._check_merge_targets(plan, final, identity, serving=serving, manual=(client, name, before))
        assert all(type(final[sid].num_rows) is int for sid in targets), final
        assert sum(final[target].num_rows for target in targets) == sum(
            segment.num_rows for segment in before if segment.segment_id in sources
        )
        if not small:
            assert pending() == 0
        _check_total(client, name, len(rows))
        targets = {seg.segment_id for seg in final.values()}
        record_property("compaction_plan", repr(plans))
        _release_and_verify(client, name)
        _load_once(client, name, replica_number=1)
        replicas = client.describe_replica(name)
        record_property("handoff_replicas", repr(replicas))
        assert len(replicas) == 1, replicas
        reloaded = self._wait_mix_view(client, name, identity, {s.segment_id: s for s in snapshot}, rows)
        if small:
            targets = {reloaded[sid].segment_id for sid in targets}
            final = {seg.segment_id: seg for seg in reloaded.values()}
            assert targets and all(0 < final[sid].num_rows < threshold for sid in targets)
            loaded = {seg.segment_id: seg for seg in client.list_loaded_segments(name)}
            assert targets <= loaded.keys()
            for sid in targets:
                segment = loaded[sid]
                assert segment.state_name == "Sealed", segment
                assert (segment.collection_id, segment.partition_id) == identity, (segment, identity)
            if coord_log:
                # A logical index ID can exist even when DataCoord skips the physical build.
                skipped = {}
                finished = set()
                deadline = time.monotonic() + 30
                with open(coord_log, encoding="utf-8") as stream:
                    while not all(skipped.get(sid) in finished for sid in targets):
                        for line in stream:
                            if "segment does not need index really" in line and "[indexType=INVERTED]" in line:
                                sid = int(re.search(r"segmentID=(\d+)", line)[1])
                                if sid in targets:
                                    assert "[rowCountBelowThreshold=true]" in line
                                    assert f"[minRowsToBuildIndex={threshold}]" in line
                                    assert f"[numRows={final[sid].num_rows}]" in line
                                    skipped[sid] = int(re.search(r"taskID=(\d+)", line)[1])
                            if "fake finished index success" in line and "[state=Finished]" in line:
                                finished.add(int(re.search(r"buildID=(\d+)", line)[1]))
                        assert time.monotonic() < deadline, (targets, skipped, finished)
                        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                record_property("small_index_exemptions", repr(skipped))
            assert _read_metadata(client.list_indexes, name) == ["score"]
            record_property("small_serving_targets", repr([loaded[sid] for sid in targets]))


class TestVectorlessSDK(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("method", ["insert", "upsert"])
    def test_schema_retry_wire_contract(self, method, record_property, request, owned_collections):
        """
        target: schema retry with a stale writer cache
        method: inject DDL after serialization without evicting the cached schema
        expected: refresh only the writer's schema and expose a second 109 on exhaustion
        """
        client = self._dedicated_client()
        request.addfinalizer(client.close)
        server = _bounded_server_version(client)
        check_versions(server)
        record_property("retry_versions", repr((pymilvus.__version__, server)))
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, owned=owned_collections)
        _load_once(client, name)
        ledger = []
        added = 0
        for changes in (0, 1, 2):
            record_property("retry_stage", repr((method, changes)))
            ledger = self._check_retry_stage(client, name, method, changes, ledger, added, record_property)
            added += changes

    def _check_retry_stage(self, client, name, method, changes, prior, offset, record_property):
        # Disjoint keys expose partial writes even when the exhausted operation is an Insert.
        first = 1 + 3 * changes
        baseline = {"id": first, "score": 101, "tag": "baseline"}
        update = dict(baseline, id=first + 1 if method == "insert" else first, score=102)
        handler = client._get_connection()
        attempts, published, refreshes = [], [], []
        cache = GlobalCache.schema
        database = client._generate_call_context().get_db_name() or "default"
        key = (handler.server_address, database, name)
        in_ddl = False

        def add_field(field, *, timeout=20):
            # Keep the SDK's legacy fallback, but never replay an ambiguous schema change.
            once = handler.add_collection_field.__wrapped__.__get__(handler)
            with (
                patch.object(handler, "add_collection_field", once),
                _check_field_add(client, name, field, DataType.INT64, timeout=timeout),
            ):
                try:
                    client.add_collection_field(
                        name, field_name=field, data_type=DataType.INT64, nullable=True, timeout=timeout
                    )
                except (grpc.RpcError, MilvusException) as exc:
                    pytest.fail(f"Unconfirmed AddField for {name}.{field}: {exc}")

        versions = {}

        def check_writer_schema(cached):
            added, reference = versions[cached["update_timestamp"]]
            assert cached["collection_id"] == reference["collection_id"] == warm["collection_id"]
            expected = {"id": DataType.INT64, "score": DataType.INT32, "tag": DataType.VARCHAR, "seed": DataType.INT64}
            for index in range(offset + added):
                expected[f"new_{index}"] = DataType.INT64
            fields = _checked_fields(cached["fields"], expected)
            ids = {field["name"]: field["field_id"] for field in reference["fields"]}
            assert {key: field["field_id"] for key, field in fields.items()} == ids
            for field in expected.keys() - baseline.keys():
                assert fields[field]["nullable"] is True, fields[field]
                assert fields[field].get("default_value") is None, fields[field]
            return expected

        def check_rows(rows):
            # Even after retry exhaustion, all published columns must read back as NULL.
            nulls = {"seed": None, **{f"new_{i}": None for i in range(offset + changes)}}
            _check_strong_rows(client, name, [{**row, **nulls} for row in rows])

        def write(operation, row, *, probe=False):
            rpc = operation.capitalize()
            history = attempts if probe else []
            throttled = False
            timeout = 60 if probe else 30
            deadline = time.monotonic() + timeout

            def remaining(limit):
                left = deadline - time.monotonic()
                assert left > 0, (name, rpc, "Schema retry timed out")
                return min(limit, left)

            def bind(stub):
                send = getattr(stub, rpc)
                patches.setattr(stub, rpc, lambda request, *args, **kwargs: intercept(send, request, *args, **kwargs))

            def intercept(send, request, *args, **kwargs):
                nonlocal in_ddl, throttled
                _check_rpc_database(request, kwargs.get("metadata"), database)
                assert (handler.server_address, database, request.collection_name) == key
                fields = _check_scalar_write_request(request, row)
                if versions:
                    cached = cache.get(*key)
                    assert cached and cached["update_timestamp"] == request.schema_timestamp
                    expected = check_writer_schema(cached)
                    assert {k: v.type for k, v in fields.items()} == expected, request
                if history and (len(history) != 1 or history[0][1] != 109):
                    pytest.fail(f"Unexpected {rpc} replay for {name}: {history}")
                if probe and len(history) < changes:
                    in_ddl = True
                    try:
                        add_field(f"new_{offset + len(history)}", timeout=remaining(20))
                    finally:
                        in_ddl = False
                    try:
                        description = _read_metadata(client.describe_collection, name, timeout=remaining(20))
                        timestamp = description["update_timestamp"]
                        assert type(timestamp) is int, timestamp
                        published.append(timestamp)
                        versions[published[-1]] = (len(published), deepcopy(description))
                    except (grpc.RpcError, MilvusException) as exc:
                        pytest.fail(f"Unconfirmed schema after adding a field to {name}: {exc}")
                    assert request.schema_timestamp < published[-1]
                # A transport failure followed by a retry must not disappear from the attempt count.
                history.append((request.schema_timestamp, None, "no response"))
                kwargs["timeout"] = remaining(kwargs["timeout"])
                response = send(request, *args, **kwargs)
                _check_single_mutation_response(response, name, insert_id=row["id"] if operation == "insert" else None)
                # The Proxy rejects rate-limited setup and control writes before dispatch.
                if not probe and (
                    response.status.code == ErrorCode.RATE_LIMIT or response.status.error_code == common_pb2.RateLimit
                ):
                    throttled = True
                    history.pop()
                    return response
                history[-1] = (request.schema_timestamp, response.status.code, response.status.reason)
                if probe and response.status.code == 109:
                    stale = cache.get(*key)
                    assert stale and stale["update_timestamp"] == request.schema_timestamp
                return response

            # Keep the SDK schema retry. Only retry a confirmed pre-dispatch rate limit
            # on control writes, without sleeping past the last possible attempt.
            writer = _bounded_reader(client, name, deadline, "describe_collection", retry_until_deadline=True)
            with pytest.MonkeyPatch.context() as patches, _operation_budget(name, rpc, deadline):
                _watch_stubs(writer._get_connection(), patches, bind)
                delay = 0.01
                while True:
                    throttled = False
                    try:
                        ack = getattr(writer, operation)(
                            name, [row.copy()], timeout=remaining(timeout), retry_on_rate_limit=False
                        )
                        break
                    except MilvusException:
                        if not throttled or time.monotonic() + delay >= deadline:
                            raise
                        time.sleep(delay)
                        delay = min(3, delay * 3)
                _check_write(ack, operation, [row["id"]])

        write("insert", baseline)
        # Seed a nonzero schema timestamp before warming the client's cache.
        if changes == 0:
            add_field("seed")
        write("upsert", baseline)
        warm = deepcopy(cache.get(*key))
        assert warm and warm["update_timestamp"] > 0
        versions[warm["update_timestamp"]] = (0, warm)
        invalidate = handler._invalidate_schema

        def observe_invalidation(collection_name, db_name=""):
            actual = (handler.server_address, db_name or "default", collection_name)
            if actual == key and in_ddl:
                # Keep the writer stale only for our injected DDL, never for the seed or retry.
                return
            if collection_name == name:
                refreshes.append((len(attempts), actual))
            invalidate(collection_name, db_name=db_name)

        # Vary one cache key component at a time, without creating server resources.
        sentinel = f"vl_control_{uuid4().hex}"
        controls = {
            (handler.server_address, sentinel, name): deepcopy(warm),
            (handler.server_address, database, sentinel): deepcopy(warm),
            (sentinel, database, name): deepcopy(warm),
        }

        def check_controls():
            for control_key, control in controls.items():
                assert cache.get(*control_key) is control and control == warm, control_key

        failure = None
        with ExitStack() as cleanup:
            for control_key, control in controls.items():
                cleanup.callback(cache.invalidate, *control_key)
                cache.set(*control_key, control)
            try:
                with patch.object(handler, "_invalidate_schema", side_effect=observe_invalidation):
                    write(method, update, probe=True)
            except MilvusException as exc:
                if exc.code != 109 or len(attempts) != 2:
                    raise
                failure = exc
            record_property("write_attempts", repr((method, attempts, published)))
            record_property("schema_invalidations", repr(refreshes))
            check_controls()
            current = cache.get(*key)
            assert current and current["update_timestamp"] == (published[0] if changes else warm["update_timestamp"])
            check_writer_schema(current)
            assert [code for _, code, _ in attempts] == ([0] if changes == 0 else [109, 109 if changes == 2 else 0]), (
                attempts
            )
            assert attempts[0][0] == warm["update_timestamp"]
            if changes:
                assert refreshes == [(1, key)] and attempts[1][0] == published[0], (refreshes, attempts, published)
            else:
                assert not refreshes
            expected = [baseline] if changes == 2 else ([baseline, update] if method == "insert" else [update])
            expected = prior + expected
            check_rows(expected)
            fresh = dict(baseline, id=first + 2, score=103)
            _check_total(client, name, len(expected))
            write(method, fresh)
            check_controls()
            current = cache.get(*key)
            assert current and current["update_timestamp"] == (published[-1] if changes else warm["update_timestamp"])
            check_writer_schema(current)
        _check_total(client, name, len(expected) + 1)
        check_rows(expected + [fresh])
        if changes == 2:
            assert failure is not None and failure.code == 109, failure
            assert failure.message == attempts[-1][2] and failure.message, failure
        else:
            assert failure is None, failure
        return expected + [fresh]

    @classmethod
    async def _create_async(cls, client, name, schema, uri, token, request):
        pending = request.node.stash.setdefault(_pending_owned_drop, {})

        def cleanup():
            if not pending:
                return
            # The event loop or async channel may already be closed after cancellation.
            with closing(
                _credential_call(MilvusClient, uri=uri, token=token, db_name=pending["db"], dedicated=True)
            ) as cleanup_client:
                _cleanup_owned_collection(cleanup_client, pending)

        if pending:
            cleanup()
        database = client._generate_call_context().get_db_name() or "default"

        def track_create():
            # A failed lazy connection cannot have created a collection.
            pending.update(name=name, owner=schema.description, db=database)
            request.addfinalizer(cleanup)

        try:
            await cls._submit_async_once(
                client,
                "create_collection",
                name,
                schema=schema,
                consistency_level="Strong",
                timeout=30,
                before_submit=track_create,
            )
        except (MilvusException, grpc.RpcError) as exc:
            if pending:
                pending["rejected"] = _definitive_create_rejection(exc)
            raise
        assert (client._generate_call_context().get_db_name() or "default") == database
        _check_collection_owner(pending, await _async_sdk_read(client, pending, "describe_collection"))
        return pending

    @staticmethod
    async def _submit_async_once(client, method, name, *args, timeout=180, before_submit=None, **kwargs):
        # Only the submission is single-shot. Progress polling can retry a transient read failure.
        deadline = time.monotonic() + timeout
        # AsyncMilvusClient connects lazily on the first submission.
        handler = copy(await _await_rpc(client._get_connection(), timeout=timeout))
        if method == "flush" and (delay := _flush_delay(client, name, deadline)):
            await asyncio.sleep(delay)
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, method, "Operation timed out before submission")
        if method == "flush":
            flush_state = _bounded_async_read(handler, name, "get_flush_state", deadline)

            async def flush_progress(segment_ids, collection_name, flush_ts, timeout, **kwargs):
                return await flush_state(segment_ids, collection_name, flush_ts, **kwargs)

            handler.get_flush_state = flush_progress
            client._vectorless_flush_slot = (name, time.monotonic() + 1)
            await handler.flush.__wrapped__(handler, [name], timeout=remaining, context=client._generate_call_context())
        else:
            # Let only the bounded progress reads retry, not the entire SDK wait loop.
            for wait_method in ("wait_for_loading_collection", "wait_for_creating_index"):
                setattr(handler, wait_method, getattr(handler, wait_method).__wrapped__.__get__(handler))
            handler.get_loading_progress = _bounded_async_read(handler, name, "get_loading_progress", deadline)
            handler.alloc_timestamp = _bounded_async_read(handler, name, "alloc_timestamp", deadline)
            handler.get_index_state = _bounded_async_read(handler, name, "get_index_state", deadline)
            setattr(handler, method, getattr(handler, method).__wrapped__.__get__(handler))
            client = copy(client)
            client._handler = handler
            if before_submit is not None:
                before_submit()
            await getattr(client, method)(name, *args, timeout=remaining, **kwargs)
        assert time.monotonic() < deadline, (name, method, "Operation timed out")

    async def _release_async_once(self, client, name):
        await self._submit_async_once(client, "release_collection", name, timeout=120)
        deadline = time.monotonic() + 10
        handler = await client._get_connection()
        read = _bounded_async_read(handler, name, "get_load_state", deadline)
        state = await read(name, context=client._generate_call_context())
        assert state == LoadState.NotLoad, (name, state)

    @staticmethod
    async def _read_async(client, target, *, deadline=None, **options):
        assert "timeout" not in options  # A numeric SDK timeout overrides retry_times.
        method = "get" if "ids" in options else "query"
        limit = time.monotonic() + 30
        deadline = limit if deadline is None else min(deadline, limit)

        def remaining():
            budget = deadline - time.monotonic()
            if budget <= 0:
                raise TimeoutError("Async read deadline exceeded")
            return budget

        for attempt in range(2):
            assert (client._generate_call_context().get_db_name() or "default") == target["db"]
            if attempt:
                info = await _async_sdk_read(client, target, "describe_collection", deadline=deadline)
                _check_collection_owner(target, info)
                assert (client._generate_call_context().get_db_name() or "default") == target["db"]
            try:
                return await _async_sdk_read(
                    client, target, method, deadline=deadline, consistency_level="Strong", retry_times=0, **options
                )
            except MilvusException as exc:
                # The SDK drops the legacy rate-limit code when wrapping an exhausted retry.
                legacy_limit = (
                    exc.code == 0
                    and isinstance(exc.__context__, MilvusException)
                    and exc.__context__.compatible_code == common_pb2.RateLimit
                )
                if attempt or (exc.code != ErrorCode.RATE_LIMIT and not legacy_limit):
                    raise
                await asyncio.sleep(min(0.1, remaining()))

    async def _read_scalar_rows(self, client, target, **options):
        rows = await self._read_async(client, target, output_fields=["id", "score"], **options)
        assert isinstance(rows, list), rows
        for row in rows:
            assert type(row["id"]) is int and (row["score"] is None or type(row["score"]) is int), row
        return rows

    @pytest.mark.asyncio
    @pytest.mark.tags(CaseLabel.L1)
    async def test_async_search_by_id_with_unknown_ann_field(self, request):
        """Isolate #56187 from async mutation and reload coverage on a populated scalar table."""
        name = cf.gen_collection_name_by_testcase_name()
        uri, token = self._connection_params()
        client = _credential_call(AsyncMilvusClient, uri=uri, token=token)
        try:
            schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("score", DataType.INT32)
            target = await self._create_async(client, name, schema, uri, token, request)
            await self._submit_async_once(client, "load_collection", name)
            assert (await _async_sdk_read(client, target, "get_load_state"))["state"] == LoadState.Loaded
            rows = [{"id": 7, "score": 107}]
            _check_write(await _await_rpc(client.insert(name, deepcopy(rows), retry_times=0)), "insert", [7])
            result = await self._read_scalar_rows(client, target, ids=[7])
            assert result == rows
            with _rejected_search(client, await client._get_connection(), name, "ids", "emb"):
                await _await_rpc(client.search(name, ids=[7], anns_field="emb", limit=1))
        finally:
            await client.close()

    @pytest.mark.asyncio
    @pytest.mark.tags(CaseLabel.L1)
    async def test_async_scalar_query_and_rejection(self, request):
        """C02. Async create, load, query and search use the same scalar schema contract."""
        name = cf.gen_collection_name_by_testcase_name()
        uri, token = self._connection_params()
        client = _credential_call(AsyncMilvusClient, uri=uri, token=token)
        try:
            schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("score", DataType.INT32, nullable=True)
            target = await self._create_async(client, name, schema, uri, token, request)
            rows = [{"id": i, "score": 9 - i} for i in range(10)]
            await self._submit_async_once(client, "load_collection", name)

            async def check_rejection():
                handler = await client._get_connection()
                for options in ({}, {"anns_field": "emb"}):
                    field = options.get("anns_field", "")
                    with _rejected_search(client, handler, name, "vector", field):
                        await _await_rpc(client.search(name, data=[[1.0, 0.0]], limit=1, **options))
                    if not field:
                        with _rejected_search(client, handler, name, "ids"):
                            await _await_rpc(client.search(name, ids=[7], limit=1))
                    req = AnnSearchRequest([[1.0, 0.0]], field, {"metric_type": "L2"}, 1)
                    with _rejected_search(client, handler, name, "hybrid", field):
                        await _await_rpc(client.hybrid_search(name, [req], RRFRanker(), limit=1))

            async def verify_rows(expected):
                result = await self._read_scalar_rows(client, target, filter="score >= 5")
                assert sorted(result, key=lambda row: row["id"]) == [
                    row for row in expected if row["score"] is not None and row["score"] >= 5
                ]
                count = await self._read_async(client, target, output_fields=["count(*)"])
                _assert_count(count, len(expected))
                got = await self._read_scalar_rows(client, target, ids=list(range(11)))
                assert sorted(got, key=lambda row: row["id"]) == expected
                if expected:
                    subset = [10, 7, 2, 99]
                    selected = await self._read_scalar_rows(client, target, ids=subset)
                    assert sorted(selected, key=lambda row: row["id"]) == [
                        row for row in expected if row["id"] in subset
                    ]
                nulls = await self._read_scalar_rows(client, target, filter="score IS NULL")
                assert sorted(nulls, key=lambda row: row["id"]) == [row for row in expected if row["score"] is None]
                # AsyncMilvusClient has no query_iterator in the reference SDK.
                for direction, ordered in (("asc", expected), ("desc", expected[::-1])):
                    for offset in range(0, len(expected) + 3, 3):
                        page = await self._read_scalar_rows(
                            client,
                            target,
                            filter="id >= 0",
                            offset=offset,
                            limit=3,
                            order_by_fields=[f"id:{direction}"],
                        )
                        assert page == ordered[offset : offset + 3]

            async def verify_score_index():
                deadline = time.monotonic() + 120
                reader = copy(client)
                reader._handler = copy(await client._get_connection())
                reader._handler.describe_index = _bounded_async_read(reader._handler, name, "describe_index", deadline)
                while True:
                    remaining = deadline - time.monotonic()
                    assert remaining > 0, (name, "score index wait timed out")
                    info = await reader.describe_index(name, "score", timeout=min(10, remaining))
                    assert time.monotonic() < deadline, (name, "score index wait timed out", info)
                    assert info and info["index_name"] == info["field_name"] == "score", info
                    assert info["index_type"] == "INVERTED" and info["state"] in {"InProgress", "Finished"}, info
                    # Flushed versions of an upsert may still contribute to physical row counts.
                    if (
                        info["state"] == "Finished"
                        and info["pending_index_rows"] == 0
                        and info["indexed_rows"] == info["total_rows"] >= len(rows)
                    ):
                        return
                    await asyncio.sleep(min(0.5, max(0, deadline - time.monotonic())))

            async def verify_stage(score):
                assert (await _async_sdk_read(client, target, "get_load_state"))["state"] == LoadState.Loaded
                await verify_rows(rows)
                await check_rejection()
                await verify_rows(rows)
                updated = {"id": 7, "score": score}
                _check_write(await _await_rpc(client.upsert(name, [updated.copy()], retry_times=0)), "upsert", [7])
                rows[7] = updated
                await verify_rows(rows)

            await verify_rows([])
            await check_rejection()
            await verify_rows([])
            _check_write(await _await_rpc(client.insert(name, deepcopy(rows), retry_times=0)), "insert", range(10))
            await verify_rows(rows)
            sentinel = {"id": 10, "score": None}
            _check_write(await _await_rpc(client.insert(name, [sentinel.copy()], retry_times=0)), "insert", [10])
            rows.append(sentinel)

            async def sealed_rows(*, deadline=None):
                result = await self._read_scalar_rows(
                    client,
                    target,
                    deadline=deadline,
                    filter="id >= 0",
                    ignore_growing=True,
                )
                return sorted(result, key=lambda row: row["id"])

            assert await _async_sdk_read(client, target, "list_indexes") == []
            assert await sealed_rows() == []
            written_versions = {(row["id"], row["score"]) for row in rows}
            await verify_stage(42)
            written_versions.update((row["id"], row["score"]) for row in rows)
            await self._submit_async_once(client, "flush", name, timeout=180)
            deadline = time.monotonic() + 120
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (name, "sealed handoff timed out")
                sealed = await asyncio.wait_for(sealed_rows(deadline=deadline), timeout=remaining)
                assert time.monotonic() < deadline, ("Incomplete sealed handoff", sealed, rows)
                if sealed == rows:
                    break
                # A partial handoff may expose an earlier version, never duplicate keys or unwritten values.
                assert len({row["id"] for row in sealed}) == len(sealed), (name, sealed)
                assert all((row["id"], row["score"]) in written_versions for row in sealed), (name, sealed)
                await asyncio.sleep(min(0.5, max(0, deadline - time.monotonic())))
            await verify_stage(43)
            for indexed in (False, True):
                await self._submit_async_once(client, "flush", name, timeout=180)
                await self._release_async_once(client, name)
                if indexed:
                    idx = client.prepare_index_params()
                    idx.add_index("score", index_type="INVERTED")
                    await self._submit_async_once(client, "create_index", name, idx)
                await self._submit_async_once(client, "load_collection", name)
                assert await _async_sdk_read(client, target, "list_indexes") == (["score"] if indexed else [])
                if indexed:
                    await verify_score_index()
                await verify_stage(45 if indexed else 44)
            deleted = await _await_rpc(client.delete(name, ids=[7]))
            _check_delete(deleted, 1)
            await verify_rows(rows[:7] + rows[8:])
            null_row = {"id": 7, "score": None}
            _check_write(await _await_rpc(client.insert(name, [null_row.copy()], retry_times=0)), "insert", [7])
            rows[7] = null_row
            await verify_rows(rows)
            await self._submit_async_once(client, "flush", name, timeout=180)
            await self._release_async_once(client, name)
            await self._submit_async_once(client, "load_collection", name)
            assert (await _async_sdk_read(client, target, "get_load_state"))["state"] == LoadState.Loaded
            await verify_score_index()
            await verify_rows(rows)

        finally:
            await client.close()


def _submit_once(client, method, *args, timeout=120, **kwargs):
    # A numeric timeout alone enables transport retries even for non-idempotent submissions.
    deadline = time.monotonic() + timeout
    writer = copy(client)
    handler = copy(client._get_connection())
    setattr(handler, method, getattr(handler, method).__wrapped__.__get__(handler))
    writer._handler = handler
    result = getattr(writer, method)(*args, timeout=timeout, **kwargs)
    assert time.monotonic() < deadline, (method, "Late submission reply")
    return result


_pending_snapshot_cleanup = pytest.StashKey()


class TestVectorlessSnapshot(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("indexed", [False, True])
    def test_snapshot_point_in_time(self, indexed, request, record_property):
        """
        target: restore the snapshot independently of the source's latest flush
        method: snapshot sealed and growing rows, then update, delete, insert and flush
        expected: both tables retain their distinct keys, values and NULLs across reload
        """
        client = self._client()
        pending = request.node.stash.get(_pending_snapshot_cleanup, None)
        if pending is not None:
            pending(client)

        name = cf.gen_collection_name_by_testcase_name()
        dest = cf.gen_unique_str("vectorless_restore")
        snap = cf.gen_unique_str("vectorless_snapshot")
        database = client._generate_call_context().get_db_name() or "default"
        owner = uuid4().hex
        identities = {}

        def owned(collection, *, reader=None, cleanup=False):
            assert (client._generate_call_context().get_db_name() or "default") == database
            if cleanup:
                info = _describe_cleanup_target(reader, database, collection)
            else:
                info = (
                    reader.describe_collection(collection, timeout=10)
                    if reader is not None
                    else _read_metadata(client.describe_collection, collection)
                )
            if not (info["collection_name"] == collection and info["description"] == owner):
                raise AssertionError("Ownership mismatch for %s" % collection)
            cid = info["collection_id"]
            assert type(cid) is int and cid > 0, cid
            if collection == dest:
                assert cid != identities[name], (name, dest, cid)
            expected = identities.setdefault(collection, cid)
            assert cid == expected, identities
            return info

        denied_drops = {}

        def verify_no_snapshots(collection, end=None):
            deadline = time.monotonic() + 20
            if end is not None:
                deadline = min(deadline, end)
            reader = _bounded_reader(
                client, collection, deadline, "list_snapshots", before_attempt=_CleanupPoll(deadline).record_send
            )
            remaining = _cleanup_read(
                lambda: reader.list_snapshots(collection_name=collection, timeout=10), deadline=deadline
            )
            assert not remaining, (collection, remaining)

        def cleanup_collection(collection):
            lost_reply = False
            for attempt in range(2):
                deadline = time.monotonic() + 30
                poll = _CleanupPoll(deadline)
                reader = _bounded_reader(
                    client, collection, deadline, "describe_collection", before_attempt=poll.record_send
                )
                while True:
                    try:
                        _cleanup_read(partial(owned, collection, reader=reader, cleanup=True), deadline=deadline)
                        assert time.monotonic() < deadline, (collection, "Ownership check timed out")
                        break
                    except MilvusException as exc:
                        if not _collection_missing(exc, database, collection):
                            raise
                        # A restore must pin the snapshot before creating its target. It has been dropped.
                        if collection == dest or collection in identities or (collection == name and source_settled):
                            return
                        if time.monotonic() >= deadline:
                            raise
                        poll.wait(0.25)
                if collection in denied_drops:
                    pytest.fail(f"Previous DropCollection denied for {collection}: {denied_drops[collection]}")
                try:
                    # Drop cascades to snapshots. Recheck the list before each ownership RPC, including retries.
                    guard_poll = _CleanupPoll(deadline)

                    def guard(end):
                        guard_poll.record_send(end)
                        verify_no_snapshots(collection, end)
                        guard_poll.sent = time.monotonic()

                    reader = _bounded_reader(
                        client,
                        collection,
                        deadline,
                        "describe_collection",
                        before_attempt=guard,
                    )
                    _cleanup_read(partial(owned, collection, reader=reader, cleanup=True), deadline=deadline)
                    assert time.monotonic() < deadline, (collection, "Ownership check timed out")
                except MilvusException as exc:
                    # A previous Drop can commit during either read.
                    if _collection_missing(exc, database, collection) and not _cleanup_has_collection(
                        client, collection
                    ):
                        return
                    raise
                late = False
                try:
                    started = time.monotonic()
                    drop_deadline = started + 30
                    _drop_owned_collection_once(client, database, collection, 30)
                except (grpc.RpcError, MilvusException, grpc.FutureTimeoutError, TimeoutError) as exc:
                    if (denied := _drop_denial(exc)) is not None:
                        denied_drops[collection] = denied
                        raise
                    if _busy_or_rate_limited(exc):
                        if not attempt:
                            time.sleep(max(0, started + 2 - time.monotonic()))
                            continue
                        if not lost_reply:
                            raise
                    elif not _lost_reply(exc):
                        raise
                    if not attempt:
                        lost_reply = True
                        time.sleep(max(0, started + 2 - time.monotonic()))
                        continue
                else:
                    late = time.monotonic() >= drop_deadline
                assert not _cleanup_has_collection(client, collection), collection
                return late

        # Restore clones the source schema, including its unique description, before returning a job ID.
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False, description=owner)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        source_started = True
        source_settled = False
        snapshot_started = False
        restore_started = False
        restore_completed = False
        snapshot_pinned = False
        snapshot_drop_denied = None
        snapshot_drop_pending = False

        def finalize(active_client):
            nonlocal client, source_started, snapshot_started, restore_started
            client = active_client
            late_drops = []
            try:
                if snapshot_started:
                    late = cleanup_snapshot()
                    snapshot_started = False
                    assert not late, (snap, "Late DropSnapshot acknowledgement")
            finally:
                # While Restore is unresolved, only a confirmed snapshot removal rules out a live pin.
                if not snapshot_started or (not snapshot_pinned and (not restore_started or restore_completed)):
                    try:
                        if restore_started:
                            if cleanup_collection(dest):
                                late_drops.append(dest)
                            restore_started = False
                    finally:
                        if source_started and not snapshot_started:
                            # Source deletion cascades to every snapshot. Never bypass a failed check.
                            if cleanup_collection(name):
                                late_drops.append(name)
                            source_started = snapshot_started = False
                        if not source_started and not restore_started:
                            del request.node.stash[_pending_snapshot_cleanup]
            assert not late_drops, (late_drops, "Drop acknowledgement timed out")

        request.node.stash[_pending_snapshot_cleanup] = finalize
        request.addfinalizer(lambda: finalize(client))
        try:
            _create_collection_once(client, name, schema, consistency_level="Strong", num_shards=1)
        except (MilvusException, grpc.RpcError) as exc:
            source_settled = _definitive_create_rejection(exc)
            raise
        owned(name)
        if indexed:
            # Inline index_params also loads the collection, without forwarding retry_times.
            indexes = client.prepare_index_params()
            indexes.add_index("score", index_type="INVERTED")
            _create_index_once(client, name, indexes)
        _load_once(client, name)

        def check_rows(collection, expected):
            _check_total(client, collection, len(expected))
            with _check_query(client, collection, "id >= 0", ["id", "score", "tag"]):
                actual = read_rows(client, collection, ["id", "score", "tag"])
            _check_ledger_rows(actual, expected, (collection, actual, expected))
            return actual

        def schema_identity(collection):
            info = owned(collection)
            assert info["auto_id"] is False and info["enable_dynamic_field"] is False
            return info["collection_id"], sorted(info["fields"], key=lambda field: field["name"])

        source_id, snapshot_fields = schema_identity(name)
        fields = {f["name"]: f for f in snapshot_fields}
        assert len(snapshot_fields) == len({f["field_id"] for f in snapshot_fields}) == 3
        assert {k: f["type"] for k, f in fields.items()} == {
            "id": DataType.INT64,
            "score": DataType.INT32,
            "tag": DataType.VARCHAR,
        }
        assert {k for k, f in fields.items() if f.get("is_primary")} == {"id"}
        assert {k for k, f in fields.items() if f.get("nullable")} == {"score"}
        assert fields["tag"]["params"]["max_length"] == 32

        rows = [{"id": i, "score": 100 + i, "tag": "old"} for i in (1, 2, 3)]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [1, 2, 3])
        check_rows(name, rows)
        rows[1].update(score=None, tag="updated")
        _check_write(client.upsert(name, [rows[1].copy()], retry_times=0), "upsert", [2])
        check_rows(name, rows)
        _check_delete(client.delete(name, ids=[3], retry_times=0), 1)
        _flush_once(client, name)
        check_rows(name, rows[:2])

        snapshot_seen = False

        def check_source():
            assert schema_identity(name) == (source_id, snapshot_fields)

        def check_snapshot(*, reader=None):
            nonlocal snapshot_seen
            if reader is None:
                check_source()
            info = (
                reader.describe_snapshot(snap, name, timeout=10)
                if reader is not None
                else _read_metadata(client.describe_snapshot, snap, name)
            )
            if not ((info.name, info.collection_name, info.description) == (snap, name, owner)):
                raise AssertionError("Ownership mismatch for %s" % snap)
            snapshot_seen = True

        def cleanup_snapshot():
            nonlocal snapshot_pinned, snapshot_drop_denied, snapshot_drop_pending
            snapshot_pinned = False
            # A lost RestoreSnapshot reply leaves no job ID. The source pin survives until the job terminates.
            deadline = time.monotonic() + (180 if restore_started else 30)
            late = False
            # Pace the next cycle before either identity check, never between a check and Drop.
            next_cycle = time.monotonic()

            def record_attempt(_end):
                nonlocal next_cycle
                next_cycle = time.monotonic() + _CleanupPoll._min_interval

            reader = _bounded_reader(
                client, name, deadline, "describe_collection", "describe_snapshot", before_attempt=record_attempt
            )
            final_poll = False
            retried_operations = set()
            while time.monotonic() < deadline:
                if (pause := min(next_cycle, deadline) - time.monotonic()) > 0:
                    time.sleep(pause)
                    if time.monotonic() >= deadline:
                        continue
                try:
                    # Retry each RPC independently, but recheck both identities before every Drop.
                    started = time.monotonic()
                    operation = "describe_collection"
                    owned(name, reader=reader, cleanup=True)
                    started = time.monotonic()
                    operation = "describe_snapshot"
                    check_snapshot(reader=reader)
                    if snapshot_drop_denied is not None:
                        pytest.fail(f"Previous DropSnapshot denied for {snap}: {snapshot_drop_denied}")
                    if snapshot_drop_pending:
                        # A lost Drop reply may precede publication. Only observe absence, even on rerun.
                        time.sleep(min(1, max(0, deadline - time.monotonic())))
                        continue
                    handler = client._get_connection()
                    # Restore can still hold the shared snapshot lock before the pin check.
                    started = time.monotonic()
                    drop_deadline = (
                        deadline if restore_started and not restore_completed else min(deadline, started + 10)
                    )
                    assert started < drop_deadline, (snap, "DropSnapshot deadline exceeded")
                    operation = "drop_snapshot"
                    next_cycle = started + _CleanupPoll._min_interval
                    handler.drop_snapshot.__wrapped__(
                        handler, snap, name, timeout=drop_deadline - started, context=client._generate_call_context()
                    )
                    late = late or time.monotonic() >= drop_deadline
                    break
                except (grpc.RpcError, MilvusException, grpc.FutureTimeoutError, TimeoutError) as exc:
                    dropping = operation == "drop_snapshot"
                    if dropping and (denied := _drop_denial(exc)) is not None:
                        snapshot_drop_denied = denied
                        raise
                    code = exc.code if isinstance(exc, MilvusException) else None
                    if code == 2600:  # A lost Create may publish after an initial miss.
                        if dropping:
                            late = late or time.monotonic() >= drop_deadline
                        if snapshot_seen:
                            break
                    elif code == 2601:  # SnapshotPinned
                        snapshot_pinned = True
                    elif not _service_busy(exc):
                        lost = _lost_reply(exc)
                        if not (code == ErrorCode.RATE_LIMIT or lost):
                            raise
                        if dropping and lost:
                            snapshot_drop_pending = True
                        elif operation in retried_operations:
                            raise
                        retried_operations.add(operation)
                        # Count RPC time toward backoff so slow reads leave time for Drop.
                        interval = 2 if dropping else 1
                        retry_at = started + min(interval, (deadline - started) * 2 / 3)
                        time.sleep(max(0, retry_at - time.monotonic()))
                        continue
                    # Keep one final poll for a pin or busy response near expiry.
                    remaining = max(0, deadline - time.monotonic())
                    if started + 1 >= deadline and not final_poll:
                        final_poll = True
                        remaining *= 2 / 3
                    time.sleep(min(max(0, started + 1 - time.monotonic()), remaining))
            else:
                if (snapshot_seen or restore_started) and not snapshot_drop_pending:
                    pytest.fail(f"Unresolved snapshot {snap} during cleanup of {dest}")
            # Absence verification has its own short deadline even if the observation window expired.
            verify_no_snapshots(name)
            return late

        growing = {"id": 4, "score": 104, "tag": "growing"}
        _check_write(client.insert(name, [growing.copy()], retry_times=0), "insert", [4])
        captured = rows[:2] + [growing]
        check_rows(name, captured)
        with _check_query(client, name, "id == 4", ["id"], ignore_growing=True):
            assert (
                client.query(
                    name, filter="id == 4", output_fields=["id"], ignore_growing=True, consistency_level="Strong"
                )
                == []
            )
        record_property("snapshot", repr((snap, captured)))
        check_source()
        snapshot_started = True
        _submit_once(client, "create_snapshot", snap, name, description=owner)
        catalog = _bounded_reader(client, name, time.monotonic() + 10, "list_snapshots")
        assert snap in catalog.list_snapshots(collection_name=name, timeout=10)
        check_snapshot()
        changed = {"id": 1, "score": None, "tag": "changed"}
        later = {"id": 5, "score": 105, "tag": "later"}
        _check_write(client.upsert(name, [changed.copy()], retry_times=0), "upsert", [1])
        check_rows(name, [changed, rows[1], growing])
        _check_delete(client.delete(name, ids=[2], retry_times=0), 1)
        check_rows(name, [changed, growing])
        _check_write(client.insert(name, [later.copy()], retry_times=0), "insert", [5])
        _flush_once(client, name)
        latest = [changed, growing, later]
        check_rows(name, latest)
        _release_and_verify(client, name)
        _load_once(client, name)
        check_rows(name, latest)
        record_property("snapshot_later", repr((name, snap, latest)))
        check_snapshot()
        restore_started = True
        job = _submit_once(client, "restore_snapshot", snap, name, dest)
        assert type(job) is int and job > 0, job
        deadline = time.monotonic() + 180
        reader = _bounded_reader(client, name, deadline, "get_restore_snapshot_state")
        while (remaining := deadline - time.monotonic()) > 0:
            state = reader.get_restore_snapshot_state(job, timeout=min(10, remaining))
            assert time.monotonic() < deadline, (job, "Restore exceeded the 180-second deadline")
            assert type(state.job_id) is int and (state.job_id, state.snapshot_name) == (job, snap), (
                job,
                "Restore identity mismatch",
            )
            # Proxy resolves the destination name on a best-effort basis.
            assert (state.db_name, state.collection_name) in (("", ""), (database, dest)), (
                job,
                "Restore destination mismatch",
            )
            if state.state == "RestoreSnapshotCompleted":
                break
            assert state.state != "RestoreSnapshotFailed", (job, state.state)
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        else:
            pytest.fail(f"Restore job {job} did not complete within 180 seconds")
        restore_completed = True
        record_property("restore_job", repr((job, state.state)))
        dest_id, restored_fields = schema_identity(dest)
        assert dest_id != source_id and restored_fields == snapshot_fields
        assert _read_metadata(client.list_indexes, dest) == (["score"] if indexed else [])
        for reload in (False, True):
            if reload:
                _release_and_verify(client, dest)
                _release_and_verify(client, name)
                _load_once(client, name)
            _load_once(client, dest)
            for collection, cid in ((name, source_id), (dest, dest_id)):
                assert schema_identity(collection) == (cid, snapshot_fields)
                assert _read_metadata(client.get_load_state, collection)["state"] == LoadState.Loaded
                assert _read_metadata(client.list_indexes, collection) == (["score"] if indexed else [])
                if indexed:
                    _check_index_definition(client, collection, "score", "INVERTED")
            restored = check_rows(dest, captured)
            source = check_rows(name, latest)
            record_property("snapshot_ledgers", repr((snap, job, reload, name, source, dest, restored)))
            with _rejected_search(client, client._get_connection(), dest, "vector"):
                client.search(dest, data=[[1.0, 0.0]], limit=1)


class TestVectorlessScalarTypes(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("match", [False, True], ids=["plain", "match"])
    def test_text_payload_and_match(self, match, record_property, owned_collections):
        """TC-L1-14. StorageV3 TEXT preserves original payloads across reload."""
        record_property("text_sdk", pymilvus.__version__)
        check_versions()
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("content", DataType.TEXT, nullable=True, enable_analyzer=match, enable_match=match)
        self._create_for_test(
            client, name, owned=owned_collections, schema=schema, num_shards=1, consistency_level="Strong"
        )
        initial = _read_metadata(client.describe_collection, name)
        fields = initial["fields"]
        assert len(fields) == 2, fields
        assert {f["name"]: DataType(f["type"]) for f in fields} == {"id": DataType.INT64, "content": DataType.TEXT}
        content = next(f for f in fields if f["name"] == "content")
        assert content["nullable"] is True
        for option in ("enable_match", "enable_analyzer"):
            flag = content["params"].get(option, False)
            assert flag is match or (type(flag) is str and flag.lower() == str(match).lower()), content
        record_property("text_fields", repr(fields))
        rows = [{"id": i, "content": "ordinary"} for i in range(INDEX_ROWS + 2)]
        rows[0]["content"] = "original"
        rows[1]["content"] = ""
        rows[2]["content"] = None
        rows[3]["content"] = '"secondneedle" \\u00e9 \u00e9'
        _check_write(client.insert(name, [row.copy() for row in rows], retry_times=0), "insert", range(len(rows)))
        _flush_once(client, name)
        segments = _stable_flushed_segments(client, name, len(rows), timeout=180)
        assert all(segment.storage_version == 3 for segment in segments), segments
        record_property("storage_v3_segments", repr([seg.segment_id for seg in segments]))
        rows[0]["content"] = "long " * 4096 + "uniqueneedle"
        _check_write(client.upsert(name, [rows[0].copy()], retry_times=0), "upsert", [0])
        _flush_once(client, name)
        idx = client.prepare_index_params()
        existing = _read_metadata(client.list_indexes, name)
        idx.add_index("content", index_type="INVERTED")
        rejection = _rejected_submission(client, name, 1100, "TEXT fields require an explicit NGRAM index", indexes=idx)
        record_property("text_index_rejection", repr(_rpc_diagnostic(rejection)))
        _check_rejection_metadata(client, name, initial, indexes=existing)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
            _load_once(client, name)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            record_property("text_indexes", repr(_read_metadata(client.list_indexes, name)))
            actual = read_rows(client, name, ["id", "content"])
            record_property("text_readback", repr((reload, actual)))
            assert actual == rows and all(type(row["id"]) is int for row in actual)
            if match:
                for token, ids in (("uniqueneedle", [0]), ("secondneedle", [3]), ("original", [])):
                    expr = f'TEXT_MATCH(content, "{token}")'
                    with _check_query(client, name, expr, ["id"]):
                        hits = read_rows(client, name, ["id"], expr)
                    record_property("text_match", repr((reload, expr, hits)))
                    assert hits == [{"id": pk} for pk in ids] and all(type(hit["id"]) is int for hit in hits), expr
        comparison = _rejected_query(
            client, name, 'content == "ordinary"', "id", "filter on text field (content) is not supported"
        )
        record_property("text_comparison_rejection", repr(_rpc_diagnostic(comparison)))
        with _rejected_search(client, client._get_connection(), name, "vector") as exc:
            client.search(name, data=[[1.0, 0.0]], limit=1)
        record_property("text_search_rejection", repr(_rpc_diagnostic(exc.value)))

    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector_control"])
    @pytest.mark.parametrize(
        "kind",
        [
            pytest.param("point", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("ts", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("both", marks=pytest.mark.tags(CaseLabel.L1)),
        ],
    )
    def test_new_scalar_types(self, vector, kind, record_property, owned_collections):
        """Compare GEOMETRY and TIMESTAMPTZ round trips on the same build."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        kinds = {"point": DataType.GEOMETRY, "ts": DataType.TIMESTAMPTZ}
        values = {"point": "POINT (1 2)", "ts": "2025-01-02T08:00:00.123456+08:00"}
        selected = [kind] if kind != "both" else list(kinds)
        for field in selected:
            schema.add_field(field, kinds[field], nullable=True)
        rows = [
            {"id": 1, **{field: values[field] for field in selected}},
            {"id": 2, **dict.fromkeys(selected)},
        ]
        idx = None
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
            idx = client.prepare_index_params()
            idx.add_index("emb", index_type="FLAT", metric_type="L2")
            for row in rows:
                row["emb"] = [1.0, 0.0]
        self._create_for_test(
            client, name, owned=owned_collections, schema=schema, index_params=idx, consistency_level="Strong"
        )
        _check_write(client.insert(name, rows, retry_times=0), "insert", [1, 2])
        _flush_once(client, name)
        if not vector:
            _load_once(client, name)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        fields = client.describe_collection(name)["fields"]
        types = {field["name"]: field["type"] for field in fields}
        assert len(fields) == len(types), fields
        assert types == {field["name"]: field["type"] for field in schema.to_dict()["fields"]}
        actual = read_rows(client, name, ["id", *selected])
        record_property("scalar_roundtrip", repr((types, actual)))
        assert [v["id"] for v in actual] == [1, 2] and all(type(v["id"]) is int for v in actual)
        assert set(actual[0]) == {"id", *selected}, actual
        if "point" in selected:
            point = actual[0]["point"]
            assert isinstance(point, str), point
            number = r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?"
            match = re.fullmatch(rf"\s*POINT\s*\(\s*({number})\s+({number})\s*\)\s*", point, re.ASCII | re.IGNORECASE)
            assert match and tuple(map(float, match.groups())) == (1.0, 2.0), point
        if "ts" in selected:
            ts = actual[0]["ts"]
            assert type(ts) is str, ts
            assert re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
                ts,
                re.ASCII,
            ), repr(ts)
            assert datetime.fromisoformat(ts.replace("Z", "+00:00")) == datetime.fromisoformat(values["ts"])
        assert actual[1] == {"id": 2, **dict.fromkeys(selected)}
        if vector:
            _check_strong_rows(client, name, [{"id": pk, "emb": [1.0, 0.0]} for pk in (1, 2)])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("role", ["primary", "partition", "clustering"])
    def test_text_key_admission(self, role):
        """TC-L1-14. Unsupported TEXT key roles must leave no collection behind."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        if role != "primary":
            schema.add_field("id", DataType.INT64, is_primary=True)
        key_flag = {"primary": "is_primary", "partition": "is_partition_key", "clustering": "is_clustering_key"}[role]
        error_type, prefix = {
            "primary": (PrimaryKeyException, "Primary key type"),
            "partition": (PartitionKeyException, "Partition key field type"),
            "clustering": (ClusteringKeyException, "Clustering key field type"),
        }[role]
        with patch.object(client, "_get_connection", side_effect=AssertionError("TEXT key validation must be local")):
            with pytest.raises(error_type) as error:
                schema.add_field("content", DataType.TEXT, **{key_flag: True})
                client.create_collection(name, schema=schema)
        allowed = (
            "DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64, DataType.FLOAT, DataType.DOUBLE, "
            "DataType.VARCHAR, DataType.FLOAT_VECTOR"
            if role == "clustering"
            else "DataType.INT64 or DataType.VARCHAR"
        )
        if error.value.code != 1 or error.value.message != f"{prefix} must be {allowed}.":
            raise AssertionError(("Unexpected TEXT key rejection", role, error.value.code))
        assert not _cleanup_has_collection(client, name)


_pending_external_cleanup = pytest.StashKey()


def _check_external_write(client, name, operation, **options):
    # External writes are rejected before row validation. A matching error alone cannot prove the payload.
    database = client._generate_call_context().get_db_name() or "default"
    deadline = time.monotonic() + 30
    writer = _bounded_reader(client, name, deadline, "describe_collection", retry_until_deadline=True)
    handler = writer._get_connection()
    stub = handler._stub = copy(handler._stub)
    method = {"insert": "insert_rows", "upsert": "upsert_rows", "delete": "delete"}[operation]
    setattr(handler, method, getattr(handler, method).__wrapped__.__get__(handler))
    rpc = {"insert": "Insert", "upsert": "Upsert", "delete": "Delete"}[operation]
    send = stub.Delete.future if rpc == "Delete" else getattr(stub, rpc)
    sent = False
    status = None

    def submit(request, *args, **kwargs):
        nonlocal sent, status
        assert not sent, (operation, "Unexpected replay")
        _check_rpc_database(request, kwargs.get("metadata"), database)
        assert request.collection_name == name and not request.partition_name
        if rpc == "Delete":
            assert request.expr == "id == 1"
        else:
            assert request.num_rows == 1 and not getattr(request, "partial_update", False)
            fields = {f.field_name: f for f in request.fields_data}
            expected = {"id", "score", "tag", "body"}
            if rpc == "Upsert":
                expected.add("__virtual_pk__")
                assert list(fields["__virtual_pk__"].scalars.long_data.data) == [0]
            assert len(fields) == len(request.fields_data) and fields.keys() == expected
            assert list(fields["id"].scalars.long_data.data) == [4]
            assert list(fields["score"].scalars.int_data.data) == [104]
            assert list(fields["tag"].scalars.string_data.data) == ["r4"]
            assert list(fields["body"].valid_data) == [False]
        remaining = deadline - time.monotonic()
        assert remaining > 0, operation
        kwargs["timeout"] = min(remaining, kwargs.get("timeout") or remaining)
        sent = True
        reply = send(request, *args, **kwargs)
        status = (reply.result() if rpc == "Delete" else reply).status
        return reply

    setattr(stub, rpc, SimpleNamespace(future=submit) if rpc == "Delete" else submit)
    with _operation_budget(name, rpc, deadline) as remaining, pytest.raises(MilvusException) as exc:
        getattr(writer, operation)(name, timeout=remaining, **options)
    assert status is not None, (operation, "Missing write response")
    reason = f"{operation} operation is not supported for external collection {name}"
    if status.code != 1100 or not re.search(rf"(?<!\w){re.escape(reason)}(?!\w)", status.reason):
        raise AssertionError(("Unexpected external write rejection", operation, status.code))
    if exc.value.code != status.code or exc.value.message != status.reason:
        raise AssertionError(("SDK external rejection mismatch", operation, exc.value.code))
    return status.code


def _refresh_reader_unconfirmed(job):
    # Failed also covers lost worker submission replies. Only the coordinator's
    # discovery failures below are known to precede task dispatch.
    return job.state == "RefreshFailed" and not job.reason.startswith(
        ("no files found in external source:", "cannot explore external collection ", "explore external files failed:")
    )


def _report_external_cleanup(record_property, prefix, versions, job_id, stage):
    # Only test-generated identifiers belong in JUnit and logs. Never serialize
    # storage responses, version IDs, connection settings or exception messages.
    if not re.fullmatch(
        r"external-e2e-vectorless/test_(?:refresh_readback|directory_discovery)__[A-Za-z0-9]{8}-[a-f0-9]{32}/",
        prefix,
    ):
        return
    candidates = [
        key.removeprefix(prefix)
        for key in versions
        if key.startswith(prefix)
        and re.fullmatch(r"(?:part[01]|one|two|child/one|child/two|child/deeper/two)\.parquet", key[len(prefix) :])
    ]
    entry = json.dumps(
        {
            "prefix": prefix,
            "stage": stage,
            "candidate_files": sorted(candidates),
            "job_id": job_id if type(job_id) is int and 0 < job_id < 2**63 else None,
        },
        sort_keys=True,
    )
    try:
        record_property("external_cleanup", entry)
    except Exception:
        # Keep the original teardown error and the worker log if reporting fails.
        pass
    try:
        logging.getLogger(__name__).warning("external_cleanup %s", entry)
    except Exception:
        # A broken logging handler must not replace a cleanup failure.
        pass


class TestVectorlessExternal(_ScopedClient, TestMilvusClientV2Base):
    def _refresh_job(self, client, name, *, timeout=REFRESH_TIMEOUT):
        refresh = self._external_refresh
        refresh.pending = True
        refresh.job_id = None
        # The base wrapper turns a rejected request and a lost reply into the same assertion.
        submitter = copy(client)
        handler = copy(client._get_connection())
        handler.refresh_external_collection = handler.refresh_external_collection.__wrapped__.__get__(handler)
        submitter._handler = handler

        def submit():
            try:
                return submitter.refresh_external_collection(collection_name=name, timeout=120)
            except (grpc.RpcError, MilvusException) as exc:
                # Classify the rejection before _credential_call redacts the server reason.
                # Proxy rejects quota-limited Refresh before dispatching a job to DataCoord.
                if _drop_denial(exc, include_invalid_argument=False) is not None or _busy_or_rate_limited(exc):
                    refresh.pending = False
                raise

        submit_deadline = time.monotonic() + 120
        job = _credential_call(submit)
        # Keep the returned identity for cleanup even when submission ran late.
        refresh.job_id = job
        assert type(job) is int and job > 0 and job not in refresh.finished, "Invalid or reused Refresh job ID"
        assert time.monotonic() < submit_deadline, (job, "Refresh submission timed out")
        deadline = time.monotonic() + timeout
        reader = _bounded_reader(client, name, deadline, "get_refresh_external_collection_progress")

        def get_progress(reader, *, job_id):
            result = self.get_refresh_external_collection_progress(reader, job_id=job_id)
            progress = result[0]
            assert type(progress.job_id) is int and (progress.job_id, progress.collection_name) == (job, name), (
                job,
                name,
                progress.job_id,
                progress.collection_name,
            )
            return result

        progress = wait_refresh_progress(get_progress, reader, job, timeout=timeout)
        assert time.monotonic() < deadline, (job, "Refresh exceeded the polling deadline")
        refresh.reader_unconfirmed = _refresh_reader_unconfirmed(progress)
        refresh.finished.add(job)
        refresh.pending = False
        return job, progress

    @staticmethod
    def _load_external(client, name, vector):
        if vector:
            indexes = client.prepare_index_params()
            indexes.add_index("emb", index_type="AUTOINDEX", metric_type="L2")
            _create_index_once(client, name, indexes, timeout=120)
        _load_once(client, name)

    def _upload_external_part(self, storage, bucket, key, data):
        # Register before dispatch so a lost PUT reply can still be reconciled by listing.
        # None is an acknowledged PUT to an unversioned bucket.
        owner = self._external_owners[key] = uuid4().hex
        self._external_versions[key] = ...
        result = storage.put_object(
            bucket,
            key,
            io.BytesIO(data),
            length=len(data),
            content_type="application/octet-stream",
            metadata={"vectorless-owner": owner},
        )
        self._external_versions[key] = result.version_id

    @staticmethod
    def _cleanup_external_objects(storage, bucket, prefix, versions, owners, terminal_keys):
        options = dict(prefix=prefix, recursive=True, include_version=True)
        errors = []

        def denial(exc):
            if getattr(exc, "code", None) == "AccessDenied":
                return "AccessDenied"
            # MinIO 7.2 exposes XML errors via response and non-XML errors via InvalidResponseError._code.
            status = getattr(getattr(exc, "response", None), "status", None)
            if status is None:
                status = getattr(exc, "status_code", getattr(exc, "_code", None))
            return f"HTTP {status}" if status in (401, 403) else None

        def record_failure(stage, key, exc):
            refused = denial(exc)
            if refused:
                terminal_keys[key] = f"{stage}: previous {refused}"
            errors.append(f"{stage}: {refused or type(exc).__name__}")

        def stat(key, version):
            try:
                return storage.stat_object(bucket, key, version_id=version)
            except Exception as exc:
                record_failure("stat", key, exc)
                return None

        list_denied = False
        targets = [(key, version) for key, version in versions.items() if version is not ...]
        pending = {key for key, version in versions.items() if version is ...}
        for attempt in range(2):
            # Each upload owns at most one version. Reject a repeated page before asking for another.
            listed = {}
            try:
                for obj in storage.list_objects(bucket, **options):
                    key = obj.object_name
                    if key not in versions:
                        return [*errors, "Unexpected external key"]
                    if getattr(obj, "is_delete_marker", False):
                        return [*errors, "Unexpected external delete marker"]
                    # An unversioned PUT can omit the header while ListObjectVersions returns "null".
                    expected = versions[key]
                    matches = expected == obj.version_id or (expected is None and obj.version_id == "null")
                    if key in listed or (key not in pending and not matches):
                        return [*errors, "Unexpected external object version"]
                    listed[key] = obj
            except Exception as exc:
                if refused := denial(exc):
                    list_denied = True
                    errors.append(f"list: {refused}")
                    targets = [(key, version) for key, version in targets if version and version != "null"]
                    break
                errors.append(f"list: {type(exc).__name__}")
                # Retry LIST for pending PUTs or missing version IDs. Fall back to acknowledged uploads only.
                if len(targets) == len(versions) and all(version and version != "null" for _, version in targets):
                    break
                continue
            for key, obj in list(listed.items()):
                if key in terminal_keys:
                    continue
                if key in pending or obj.version_id in (None, "null"):
                    # A lost reply or mutable null version needs independent evidence of ownership.
                    info = stat(key, obj.version_id)
                    if info is None:
                        del listed[key]
                        continue
                    if not owners.get(key) or info.metadata.get("x-amz-meta-vectorless-owner") != owners[key]:
                        return [*errors, "Unconfirmed external object owner"]
            # An empty LIST cannot rule out a PUT still in flight after a lost reply.
            for obj in listed.values():
                if obj.object_name in pending and obj.object_name not in terminal_keys:
                    versions[obj.object_name] = obj.version_id
                    pending.remove(obj.object_name)
            if pending and not attempt:
                time.sleep(1)
                continue
            targets = [(key, obj.version_id) for key, obj in listed.items()]
            break
        else:
            targets = [(key, version) for key, version in targets if version and version != "null"]
        if pending:
            errors.append(f"Unresolved PUT: {sorted(pending)}")
        for key, version in targets:
            # Each key has one upload. Resume other keys without replaying a denied or acknowledged DELETE.
            if key in terminal_keys:
                errors.append(terminal_keys[key])
                continue
            try:
                # Another upload can replace a mutable version while other keys are checked.
                if version in (None, "null"):
                    info = stat(key, version)
                    if info is None:
                        continue
                    if not owners.get(key) or info.metadata.get("x-amz-meta-vectorless-owner") != owners[key]:
                        errors.append("External object owner changed before removal")
                        continue
                    if not info.etag or info.version_id not in (None, "null"):
                        errors.append("Mutable object identity unconfirmed")
                        continue
                    # MinIO 7.2 remove_object has no headers argument. Never retry unconditionally.
                    storage._execute(
                        "DELETE",
                        bucket,
                        key,
                        headers={"If-Match": f'"{info.etag}"'},
                        query_params={"versionId": version} if version else None,
                    )
                else:
                    storage.remove_object(bucket, key, version_id=version)
            except Exception as exc:
                record_failure("delete", key, exc)
            else:
                terminal_keys[key] = "Unable to verify absence after acknowledged DELETE"
        if list_denied:
            return errors
        try:
            if next(iter(storage.list_objects(bucket, **options)), None) is not None:
                errors.append("External object versions remain")
        except Exception as exc:
            errors.append(f"verify: {denial(exc) or type(exc).__name__}")
        return errors

    def _admit_external(self, client, name, schema, vector, record_property, request, minio_env, prefix):
        pending = request.node.stash.get(_pending_external_cleanup, None)
        if pending is not None:
            pending(client)

        declared = evidence_setting("VECTORLESS_EXTERNAL_CONTRACT")
        actual = (
            _bounded_server_version(client),
            _bounded_server_version(client, detail=True)["git_commit"],
            pymilvus.__version__,
        )
        record_property("external_versions", repr(actual))
        reject = False
        if declared is not None:
            contract = json.loads(declared)
            assert actual == (contract["server"], contract["commit"], contract["sdk"])
            assert contract["reference"] and type(contract["scalar"]) is bool
            record_property("external_contract", repr((actual, contract["reference"], contract["scalar"])))
            reject = not vector and not contract["scalar"]
            if reject:
                assert isinstance(contract["message"], str) and contract["message"].strip()
                expected_code = _contract_code(contract["code"])
            else:
                assert contract["primary"] == "__virtual_pk__"
                assert contract["refresh"] is True and contract["load"] is True
                assert contract["vector_index"] == "AUTOINDEX"

        database = client._generate_call_context().get_db_name() or "default"
        source = schema.external_source
        refresh = self._external_refresh = SimpleNamespace(
            finished=set(), pending=False, job_id=None, reader_unconfirmed=False
        )
        versions = self._external_versions = {}
        owners = self._external_owners = {}
        terminal_keys = {}
        collection_id = None
        rejected = False

        def owned(deadline=None):
            assert (client._generate_call_context().get_db_name() or "default") == database
            if deadline is None:
                deadline = time.monotonic() + 30
            reader = _bounded_reader(
                client, name, deadline, "describe_collection", before_attempt=_CleanupPoll(deadline).record_send
            )
            info = _cleanup_read(partial(_describe_cleanup_target, reader, database, name), deadline=deadline)
            if info["collection_name"] != name or info.get("external_source") != source:
                raise AssertionError((database, name, "External source mismatch"))
            cid = info["collection_id"]
            assert type(cid) is int and cid > 0 and collection_id in (None, cid), (name, collection_id, cid)
            return info

        drop_attempted = False
        drop_denied = None

        def cleanup():
            nonlocal collection_id
            assert (client._generate_call_context().get_db_name() or "default") == database
            if collection_id is None:
                # A lost Create reply can precede visibility. No upload has started yet.
                deadline = time.monotonic() + 120
                poll = _CleanupPoll(deadline)
                reader = _bounded_reader(client, name, deadline, "has_collection", before_attempt=poll.record_send)
                while True:
                    if _cleanup_read(partial(_collection_present, reader, name), deadline=deadline):
                        break
                    if time.monotonic() >= deadline:
                        pytest.fail(f"Unresolved external Create for {database}.{name} under {prefix}")
                    poll.wait(1)

            def exists():
                reader = _bounded_reader(client, name, time.monotonic() + 10, "has_collection")
                return _collection_present(reader, name)

            try:
                collection_id = owned()["collection_id"]
            except MilvusException as exc:
                if drop_attempted and _collection_missing(exc, database, name) and not _cleanup_read(exists):
                    return
                raise

            if drop_denied is not None:
                pytest.fail(f"Previous DropCollection denied for {name}: {drop_denied}")

            if refresh.pending:
                # A missing reply or an empty job list cannot prove that Refresh never started.
                deadline = time.monotonic() + 30
                poll = _CleanupPoll(deadline)
                reader = _bounded_reader(
                    client, name, deadline, "list_refresh_external_collection_jobs", before_attempt=poll.record_send
                )
                while time.monotonic() < deadline:
                    jobs = _cleanup_read(
                        lambda: reader.list_refresh_external_collection_jobs(
                            collection_name=name, db_name=database, timeout=10
                        ),
                        deadline=deadline,
                    )
                    assert all(
                        type(job.job_id) is int and job.job_id > 0 and job.collection_name == name for job in jobs
                    )
                    current = [job for job in jobs if job.job_id not in refresh.finished]
                    if (
                        len(current) == 1
                        and refresh.job_id in (None, current[0].job_id)
                        and current[0].state in ("RefreshCompleted", "RefreshFailed")
                    ):
                        refresh.job_id = current[0].job_id
                        refresh.reader_unconfirmed = _refresh_reader_unconfirmed(current[0])
                        refresh.pending = False
                        owned()
                        break
                    poll.wait(1)
                else:
                    pytest.fail(f"Unresolved external refresh for {database}.{name} under {prefix}")

            def verify_owner(deadline):
                try:
                    owned(deadline)
                except MilvusException as exc:
                    if _collection_missing(exc, database, name):
                        return False
                    raise
                return True

            def drop_once(timeout):
                nonlocal drop_attempted, drop_denied
                drop_attempted = True
                try:
                    _drop_owned_collection_once(client, database, name, timeout)
                except (grpc.RpcError, MilvusException) as exc:
                    drop_denied = _drop_denial(exc)
                    raise

            return _drop_and_verify(drop_once, exists, name, verify_owner=verify_owner)

        reported = False

        def finalize(active_client):
            nonlocal client, reported
            client = active_client
            stage = "collection"
            try:
                late = False
                if not rejected and calls:
                    late = cleanup()
                    if uploaded_possible:
                        storage, config = minio_env
                        stage = "objects"
                        if refresh.reader_unconfirmed:
                            # A rerun may observe an already reclaimed prefix. Table absence
                            # alone does not prove the DataNode has stopped reading.
                            with _StorageOperation("verify retained source"):
                                objects = storage.list_objects(
                                    config["bucket"], prefix=prefix, recursive=True, include_version=True
                                )
                                retained = next(iter(objects), None) is not None
                            if retained:
                                stage = "reader_unconfirmed"
                                pytest.fail(
                                    f"External reader exit unconfirmed for {name}, retaining source under {prefix}"
                                )
                        else:
                            with _StorageOperation("cleanup"):
                                errors = self._cleanup_external_objects(
                                    storage, config["bucket"], prefix, versions, owners, terminal_keys
                                )
                            assert not errors, (prefix, errors)
            except BaseException:
                reported = True
                _report_external_cleanup(record_property, prefix, versions, refresh.job_id, stage)
                raise
            del request.node.stash[_pending_external_cleanup]
            if reported:
                _report_external_cleanup(record_property, prefix, versions, refresh.job_id, "resolved")
            assert not late, (name, "Drop acknowledgement timed out")

        uploaded_possible = False
        # A numeric timeout enables SDK retries. Keep the original rejection available
        # to the cleanup classifier without changing the shared handler.
        creator = copy(client)
        handler = copy(client._get_connection())
        handler.create_collection = handler.create_collection.__wrapped__.__get__(handler)
        creator._handler = handler
        with _capture_create(creator, database, name, single_attempt=True) as (calls, _):
            # Keep the old prefix and identity until both cleanup steps succeed, even across a rerun.
            request.node.stash[_pending_external_cleanup] = finalize
            request.addfinalizer(lambda: finalize(client))
            if reject:
                with pytest.raises(MilvusException) as denied:
                    creator.create_collection(name, schema=schema, timeout=120)
                if _definitive_create_rejection(denied.value) and not _cleanup_has_collection(client, name):
                    rejected = True
                assert calls == [name], calls
                record_property("external_schema_denial", str(denied.value.code))
                assert denied.value.code == expected_code and contract["message"] in denied.value.message
                assert not _cleanup_has_collection(client, name)
                rejected = True
                return False
            try:
                creator.create_collection(name, schema=schema, consistency_level="Strong", timeout=120)
            except (MilvusException, grpc.RpcError) as exc:
                if _definitive_create_rejection(exc) and not _cleanup_has_collection(client, name):
                    rejected = True
                raise
        assert calls == [name], calls
        info = owned()
        collection_id = info["collection_id"]
        fields = info["fields"]
        assert len({field["name"] for field in fields}) == len(fields), fields
        [primary] = [field for field in fields if field.get("is_primary")]
        assert primary["name"] == "__virtual_pk__" and primary["auto_id"] and primary["type"] == DataType.INT64
        uploaded_possible = True
        return True

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector_control"])
    def test_refresh_readback(self, minio_env, vector, record_property, request):
        """Read the external Parquet rows back after refreshing the table."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        storage, config = minio_env
        prefix = f"external-e2e-vectorless/{name}-{uuid4().hex}/"
        schema = client.create_schema(
            external_source=build_external_source(config, prefix.rstrip("/")),
            external_spec=_Sensitive(build_external_spec(config)),
        )
        for field, dtype, options in [
            ("id", DataType.INT64, {}),
            ("score", DataType.INT32, {}),
            ("tag", DataType.VARCHAR, {"max_length": 32}),
        ]:
            schema.add_field(field, dtype, external_field=field, **options)
        schema.add_field("body", DataType.TEXT, external_field="body", nullable=True)
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, external_field="emb", dim=2)
        if not _credential_call(
            self._admit_external, client, name, schema, vector, record_property, request, minio_env, prefix
        ):
            return
        fields = client.describe_collection(name)["fields"]
        record_property("external_fields", repr(fields))
        assert len({field["name"] for field in fields}) == len(fields), fields
        assert [DataType(f["type"]) for f in fields if f["name"] == "body"] == [DataType.TEXT]
        assert any(DataType(f["type"]) == DataType.FLOAT_VECTOR for f in fields) == vector

        def upload_part(version, ids):
            cols = {
                "id": pa.array(ids, type=pa.int64()),
                "score": pa.array([100 + i for i in ids], type=pa.int32()),
                "body": [f"external row {i}" for i in ids],
                "tag": [f"r{i}" for i in ids],
            }
            if vector:
                cols["emb"] = pa.array([[float(i), 1.0] for i in ids], type=pa.list_(pa.float32(), 2))
            buf = pa.BufferOutputStream()
            pq.write_table(pa.table(cols), buf)
            with _StorageOperation("upload"):
                key = f"{prefix}part{version}.parquet"
                self._upload_external_part(storage, config["bucket"], key, buf.getvalue().to_pybytes())

        def check_rows(ids):
            state = _read_metadata(client.get_load_state, name)
            record_property("refresh_state", repr((name, ids, state)))
            assert state["state"] == LoadState.Loaded
            mapping = {}
            expected = [{"id": i, "score": 100 + i, "tag": f"r{i}", "body": f"external row {i}"} for i in ids]
            _check_total(client, name, len(expected))
            if vector:
                for row in expected:
                    row["emb"] = [float(row["id"]), 1.0]
            fields = [*expected[0], "__virtual_pk__"]
            for expr, truth in [("id >= 1", expected), ("score == 102", expected[1:2])]:
                rows = read_rows(client, name, fields.copy(), expr, strict_float32=vector)
                record_property("refresh_query", repr((name, ids, expr, rows)))
                assert len({row["__virtual_pk__"] for row in rows}) == len(truth)
                for row in rows:
                    assert set(row) == set(fields), row
                    pk = row["__virtual_pk__"]
                    assert type(pk) is int and type(row["id"]) is int and type(row["score"]) is int, row
                    assert mapping.setdefault(row["id"], pk) == pk
                record_property(f"virtual_pk_{len(ids)}", repr(mapping))
                assert [{k: row[k] for k in expected[0]} for row in rows] == truth
            if vector:
                hits = client.search(
                    name,
                    # Distinct, nonzero L2 distances expose stale or constant scores.
                    data=[[i + i / 16, 1.0] for i in ids],
                    anns_field="emb",
                    output_fields=["id", "score"],
                    limit=1,
                    consistency_level="Strong",
                )
                assert len(hits) == len(ids), hits
                for row, group in zip(expected, hits, strict=True):
                    [hit] = group
                    assert type(hit["__virtual_pk__"]) is int, hit
                    assert set(hit["entity"]) == {"id", "score"}, hit
                    assert hit["__virtual_pk__"] == mapping[row["id"]], hit
                    assert hit["distance"] == pytest.approx((row["id"] / 16) ** 2), hit
                    assert type(hit["entity"]["id"]) is int and type(hit["entity"]["score"]) is int, hit
                    assert (hit["entity"]["id"], hit["entity"]["score"]) == (row["id"], row["score"]), hit
            return mapping

        # Step 1: Refresh the initial file and load the collection.
        upload_part(0, [1, 2])
        initial_job, progress = self._refresh_job(client, name)
        record_property("refresh_job_0", str(initial_job))
        if progress.state != "RefreshCompleted":
            raise AssertionError((progress.job_id, progress.state))
        self._load_external(client, name, vector)
        check_rows([1, 2])

        # Step 2: Append a file and verify both old and new rows after refresh.
        upload_part(1, [3])
        append_job, progress = self._refresh_job(client, name)
        record_property("refresh_job_1", str(append_job))
        assert append_job != initial_job, append_job
        if progress.state != "RefreshCompleted":
            raise AssertionError((progress.job_id, progress.state))
        refreshed_ids = [1, 2, 3]
        refreshed_keys = check_rows(refreshed_ids)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded

        # Step 3: Verify the scalar external collection rejects unsupported operations.
        if not vector:
            row = {"id": 4, "score": 104, "tag": "r4"}
            for operation, kwargs in (
                ("insert", {"data": [row]}),
                ("upsert", {"data": [dict(row, __virtual_pk__=0)]}),
                ("delete", {"filter": "id == 1"}),
            ):
                code = _check_external_write(client, name, operation, **kwargs)
                record_property("external_read_only", repr((operation, code)))
                assert check_rows(refreshed_ids) == refreshed_keys, operation
            with _rejected_search(client, client._get_connection(), name, "vector") as exc:
                client.search(name, data=[[1.0, 0.0]], limit=1)
            record_property("external_search_rejection", str(exc.value.code))
            assert check_rows(refreshed_ids) == refreshed_keys

    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector"])
    @pytest.mark.parametrize(
        "layout",
        [
            pytest.param("flat", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("nested_parent", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("mixed_parent", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("explicit_child", marks=pytest.mark.tags(CaseLabel.L2)),
        ],
    )
    def test_directory_discovery(self, minio_env, vector, layout, request, record_property):
        """Refresh only files immediately below the configured source directory."""
        storage, config = minio_env
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        prefix = f"external-e2e-vectorless/{name}-{uuid4().hex}/"
        source = prefix + "child/" if layout == "explicit_child" else prefix
        schema = client.create_schema(
            external_source=build_external_source(config, source.rstrip("/")),
            external_spec=_Sensitive(build_external_spec(config)),
        )
        schema.add_field("id", DataType.INT64, external_field="id")
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, external_field="emb", dim=2)
        if not _credential_call(
            self._admit_external, client, name, schema, vector, record_property, request, minio_env, prefix
        ):
            return
        paths = {
            "flat": ["one", "two"],
            "nested_parent": ["child/one"],
            "mixed_parent": ["one", "child/two"],
            "explicit_child": ["child/one", "child/deeper/two"],
        }[layout]
        for row_id, path in enumerate(paths, start=1):
            columns = {"id": pa.array([row_id], type=pa.int64())}
            if vector:
                columns["emb"] = pa.array([[float(row_id), 1.0]], type=pa.list_(pa.float32(), 2))
            buffer = pa.BufferOutputStream()
            pq.write_table(pa.table(columns), buffer)
            with _StorageOperation("upload"):
                key = prefix + path + ".parquet"
                self._upload_external_part(storage, config["bucket"], key, buffer.getvalue().to_pybytes())
        job, progress = self._refresh_job(client, name, timeout=60)
        record_property("directory_refresh", repr((job, source, paths, progress.state)))
        if layout == "nested_parent":
            if progress.state != "RefreshFailed" or not progress.reason.startswith(
                "no files found in external source:"
            ):
                raise AssertionError((job, progress.state, "expected no files found"))
            return
        if progress.state != "RefreshCompleted":
            raise AssertionError((job, progress.state))
        self._load_external(client, name, vector)
        expected = [1, 2] if layout == "flat" else [1]
        fields = ["id", "emb"] if vector else ["id"]
        rows = read_rows(client, name, fields, strict_float32=vector)
        record_property("directory_rows", repr(rows))
        assert all(type(row["id"]) is int for row in rows), rows
        assert [row["id"] for row in rows] == expected
        if vector:
            assert [row["emb"] for row in rows] == [[float(pk), 1.0] for pk in expected], rows


def _wait_for_index_ready(client, name, index, timeout):
    deadline = time.monotonic() + timeout
    reader = _bounded_reader(client, name, deadline, "describe_index")
    while time.monotonic() < deadline:
        info = reader.describe_index(name, index)
        assert time.monotonic() < deadline, (name, index, "index readiness timed out")
        if info is not None:
            assert info["state"] != "Failed", info
            if info["state"] == "Finished" and info.get("pending_index_rows") == 0:
                assert info["index_name"] == index, info
                return info
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))
    pytest.fail(f"Index {name}.{index} did not become ready within {timeout}s")


def _wait_for_index_rows(client, name, index, rows, timeout, *, rpc_timeout=10, reject_extra=False):
    """A flushed collection can report no pending work before its rows appear in index stats."""
    deadline = time.monotonic() + timeout
    reader = _bounded_reader(client, name, deadline, "describe_index")
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, (name, index, rows, "index coverage timed out")
        info = reader.describe_index(name, index, timeout=min(rpc_timeout, remaining))
        assert time.monotonic() < deadline, (name, index, rows, info)
        if info is not None:
            assert info["state"] != "Failed", info
            if (
                info["state"] == "Finished"
                and info["pending_index_rows"] == 0
                and info["indexed_rows"] == info["total_rows"]
            ):
                if reject_extra:
                    assert info["total_rows"] <= rows, info
                if info["total_rows"] == rows:
                    assert info["index_name"] == index, info
                    return info
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))


def _checked_fields(fields, expected):
    """Check the declared types before using a description as a comparison baseline."""
    by_name = {field["name"]: field for field in fields}
    assert len(by_name) == len(fields), fields
    assert {name: field["type"] for name, field in by_name.items()} == expected, fields
    return by_name


class TestVectorlessFieldContracts(VectorlessTestBase):
    """Use independent schemas for mutations and admission checks."""

    @pytest.fixture
    def client(self):
        return self._client()

    @pytest.fixture
    def name(self, request, client):
        pending = request.node.stash.setdefault(_pending_owned_drop, {})
        if pending:
            _cleanup_owned_collection(client, pending)
        self._field_target = pending
        request.addfinalizer(lambda: _cleanup_owned_collection(client, pending))
        return cf.gen_unique_str(request.node.originalname)

    def _create_field_collection(self, client, name, schema, **options):
        self._create_owned(client, name, schema, self._field_target, **options)

    def _create_scalar(self, client, name, *, score_type=DataType.INT64):
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", score_type)
        self._create_field_collection(client, name, schema, consistency_level="Strong")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "vector,scalar", [(False, True), (True, True), (True, False)], ids=["scalar", "mixed", "vector_only"]
    )
    def test_struct_schema_search_classification(self, client, name, vector, scalar):
        """F07. Only a typed vector child should enable vector search."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        child = client.create_struct_field_schema()
        if scalar:
            child.add_field("value", DataType.INT64)
        if vector:
            child.add_field("emb", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("items", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=child, max_capacity=8)
        self._create_field_collection(client, name, schema, consistency_level="Strong")
        initial = client.describe_collection(name)
        fields = _checked_fields(initial["fields"], {"id": DataType.INT64, "items": DataType.ARRAY})
        assert fields["items"]["element_type"] == DataType.STRUCT
        children = {f["name"]: f["type"] for f in fields["items"]["struct_fields"]}
        expected = {"value": DataType.INT64} if scalar else {}
        rows = [{"id": i, "items": [{"value": 10 * i} if scalar else {}]} for i in (1, 2)]
        probe = [1.0, 0.0, 0.0, 0.0]
        if vector:
            expected["emb"] = DataType.FLOAT_VECTOR
            rows[0]["items"][0]["emb"] = probe
            rows[1]["items"][0]["emb"] = [0.0, 1.0, 0.0, 0.0]
            extra = {"emb": [0.0, 0.0, 2.0, 0.0]}
            if scalar:
                extra["value"] = 21
            rows[1]["items"].append(extra)
            _rejected_submission(client, name, 700, f"index not found[collection={name}]")
            _check_rejection_metadata(client, name, initial)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
            idx = client.prepare_index_params()
            idx.add_index("items[emb]", index_type="FLAT", metric_type="L2")
            _create_index_once(client, name, idx)
        assert len(children) == len(fields["items"]["struct_fields"]) and children == expected
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [1, 2])
        _flush_once(client, name)
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
            _load_once(client, name)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            current = client.describe_collection(name)
            assert current["collection_id"] == initial["collection_id"] and current["fields"] == initial["fields"]
            _check_total(client, name, len(rows))
            with _check_query(client, name, "id >= 0", ["id", "items"]):
                actual = read_rows(client, name, ["id", "items"])
            _check_ledger_rows(actual, rows)
            for row in actual:
                for item in row["items"]:
                    if scalar:
                        assert type(item["value"]) is int, item
                    if vector:
                        assert all(isinstance(x, (float, np.float32)) for x in item["emb"]), item
            if vector:
                _check_index_definition(client, name, "items[emb]", "FLAT", "L2")
                with _capture_search(
                    client._get_connection(),
                    "vector",
                    (client._generate_call_context().get_db_name() or "default", name),
                ) as calls:
                    hits = client.search(
                        name,
                        data=[probe, [0.0, 0.5, 2.0, 0.0]],
                        anns_field="items[emb]",
                        limit=3,
                        search_params={"metric_type": "L2", "params": {}},
                        consistency_level="Strong",
                    )
                for rpc in calls:
                    assert not rpc.use_default_consistency and rpc.consistency_level == common_pb2.Strong
                    assert rpc.guarantee_timestamp == 0
                    _check_search_input(
                        rpc,
                        name,
                        "struct",
                        "items[emb]",
                        topk="3",
                        vector=(1.0, 0.0, 0.0, 0.0),
                        extra_vectors=((0.0, 0.5, 2.0, 0.0),),
                    )
                # Two elements share a primary key. Their offsets distinguish the ranked hits.
                coordinates = [(1, 0), (2, 0), (2, 1)]
                assert len(hits) == 2, hits
                for group, order, distances in (
                    (hits[0], coordinates, [0.0, 2.0, 5.0]),
                    (hits[1], coordinates[::-1], [0.25, 4.25, 5.25]),
                ):
                    assert all(type(hit["id"]) is int and type(hit["offset"]) is int for hit in group), group
                    assert [(hit["id"], hit["offset"]) for hit in group] == order, group
                    assert all(type(hit["distance"]) is float for hit in group), group
                    assert [hit["distance"] for hit in group] == distances, group
            else:
                with _rejected_search(client, client._get_connection(), name, "vector", vector=(1.0, 0.0, 0.0, 0.0)):
                    client.search(name, data=[probe], limit=1)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("drop_child", [False, True], ids=["whole_struct", "last_vector_child"])
    def test_struct_online_vector_removal(self, client, name, drop_child):
        """F07. Removing the last nested vector returns the same loaded collection to scalar-only."""
        self._create_scalar(client, name)
        rows = [{"id": 1, "score": 7}]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [1])

        def check_rows():
            with _check_query(client, name, "id >= 0", ["id", "score"]):
                _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows)

        _flush_once(client, name)
        _load_once(client, name)
        before = client.describe_collection(name)
        identity = before["collection_id"]
        assert type(identity) is int and identity > 0
        initial = _checked_fields(before["fields"], {"id": DataType.INT64, "score": DataType.INT64})
        original = {key: field["field_id"] for key, field in initial.items()}

        def check_schema(expect_items):
            desc = client.describe_collection(name)
            assert type(desc["collection_id"]) is int and desc["collection_id"] == identity
            fields = {f["name"]: f for f in desc["fields"]}
            assert len(fields) == len(desc["fields"])
            assert all(fields[k]["type"] == DataType.INT64 for k in original)
            assert set(fields) == (set(original) | {"items"} if expect_items else set(original))
            assert {key: fields[key]["field_id"] for key in original} == original
            return fields.get("items")

        child = client.create_struct_field_schema()
        child.add_field("value", DataType.INT64)
        child.add_field("emb", DataType.FLOAT_VECTOR, dim=4)
        client.add_collection_struct_field(name, "items", child, 8, nullable=True, retry_times=0)
        check_rows()
        items = check_schema(True)
        assert items["type"] == DataType.ARRAY and items["element_type"] == DataType.STRUCT
        assert items["nullable"] is True and items["params"]["max_capacity"] == 8
        children = {f["name"]: f for f in items["struct_fields"]}
        assert len(items["struct_fields"]) == 2 and set(children) == {"value", "emb"}
        assert children["value"]["type"] == DataType.INT64
        assert children["emb"]["type"] == DataType.FLOAT_VECTOR and children["emb"]["params"]["dim"] == 4
        for field in ["items[emb]", "items"] if drop_child else ["items"]:
            client.drop_collection_field(name, retry_times=0, field_name=field)
            remaining = check_schema(field == "items[emb]")
            if remaining is not None:
                assert remaining["field_id"] == items["field_id"]
                assert remaining["struct_fields"] == [children["value"]]
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            with _rejected_search(client, client._get_connection(), name, "vector", vector=(1.0, 0.0, 0.0, 0.0)):
                client.search(name, data=[[1.0, 0.0, 0.0, 0.0]], limit=1)
            check_rows()
            _check_dropped_projection(client, name, field)
        _release_and_verify(client, name)
        _load_once(client, name)
        check_schema(False)
        _check_total(client, name, len(rows))
        check_rows()
        _check_dropped_projection(client, name, "items")

    @staticmethod
    def _check_added_vector(before, after, field, kind, dim):
        assert after["collection_id"] == before["collection_id"]
        types = {"id": DataType.INT64, "score": DataType.INT64}
        original = _checked_fields(before["fields"], types)
        current = _checked_fields(after["fields"], {**types, field: kind})
        added = current.pop(field)
        assert current == original, current
        assert added["field_id"] > max(f["field_id"] for f in original.values()), added
        assert added["nullable"] is True, added
        actual = added["params"].get("dim")
        assert type(actual) is type(dim) and actual == dim, added

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_vector_atomicity(self, client, name):
        """Invalid vector definitions must leave the original scalar schema intact."""
        self._create_scalar(client, name)
        rows = [{"id": 1, "score": 42}]
        _check_write(client.insert(name, [rows[0].copy()], retry_times=0), "insert", [1])
        before = client.describe_collection(name)
        for (kind, dim), reason in {
            (DataType.FLOAT_VECTOR, None): "vector field must have dimension specified, field name = bad",
            (DataType.FLOAT_VECTOR, 1): r"invalid dimension: 1\. should be in range 2 ~ [1-9][0-9]*",
            (
                DataType.BINARY_VECTOR,
                7,
            ): r"invalid dimension: 7 of field bad\. binary vector dimension should be multiple of 8",
            (DataType.SPARSE_FLOAT_VECTOR, 8): "dim should not be specified for sparse vector field bad",
        }.items():
            options = {} if dim is None else {"dim": dim}
            with (
                _check_field_add(client, name, "bad", kind, options.get("dim"), rejection=reason),
                pytest.raises(MilvusException) as refusal,
            ):
                client.add_collection_field(
                    name, retry_times=0, field_name="bad", data_type=kind, nullable=True, **options
                )
            if refusal.value.code != 1100 or not re.search(rf"(?<!\w){reason}(?!\w)", refusal.value.message):
                raise AssertionError(("Invalid dimension rejection mismatch", kind, dim, refusal.value.code))
            _check_rejection_metadata(client, name, before)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
            _load_once(client, name)
            _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows)
            _release_and_verify(client, name)

        with _check_field_add(client, name, "valid", DataType.FLOAT_VECTOR, 4):
            client.add_collection_field(
                name, retry_times=0, field_name="valid", data_type=DataType.FLOAT_VECTOR, nullable=True, dim=4
            )
        self._check_added_vector(before, client.describe_collection(name), "valid", DataType.FLOAT_VECTOR, 4)

    def _check_create_recovery(self, client, name):
        """Verify same-name recovery after invalid creates and a partial load missing the primary key."""
        database = client._generate_call_context().get_db_name() or "default"
        for invalid in ("no_primary", "duplicate", "invalid_primary_type"):
            schema = client.create_schema(description=uuid4().hex, auto_id=False)
            primary = DataType.FLOAT if invalid == "invalid_primary_type" else DataType.INT64
            schema.add_field("id", primary, is_primary=invalid != "no_primary")
            schema.add_field("score", DataType.INT64)
            if invalid == "duplicate":
                # PyMilvus marks both copies of a repeated primary field as primary keys.
                schema.add_field("score", DataType.INT64)
            error, code, reason = {
                "duplicate": (MilvusException, 1100, "duplicated field name score"),
                "no_primary": (PrimaryKeyException, 1, "Schema must have a primary key field"),
                "invalid_primary_type": (
                    PrimaryKeyException,
                    1,
                    "Primary key type must be DataType.INT64 or DataType.VARCHAR",
                ),
            }[invalid]
            fields = [("id", DataType.INT64, True), ("score", DataType.INT64, False), ("score", DataType.INT64, False)]
            with (
                _capture_create(
                    client,
                    database,
                    name,
                    single_attempt=True,
                    expected_fields=fields if invalid == "duplicate" else [],
                ) as (calls, replies),
                pytest.raises(error) as refusal,
            ):
                self._create_field_collection(client, name, schema, consistency_level="Strong")
            if invalid == "duplicate":
                _check_create_refusal(replies, refusal.value, reason)
            else:
                assert not calls and refusal.value.code == code and reason in refusal.value.message
            assert not _cleanup_has_collection(client, name)
            self._field_target.clear()

        self._create_scalar(client, name)
        initial = _read_metadata(client.describe_collection, name)
        fields = initial["fields"]
        assert sorted(f["name"] for f in fields) == ["id", "score"]
        assert all(f["type"] == DataType.INT64 for f in fields), fields
        assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]
        _check_write(client.insert(name, [{"id": 1, "score": 42}], retry_times=0), "insert", [1])
        _rejected_submission(client, name, 1100, "does not contain primary key field id", load_fields=["score"])
        _check_rejection_metadata(client, name, initial)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        _load_once(client, name)
        with _check_query(client, name, "id in [1]", ["id", "score"]):
            rows = client.get(name, ids=[1], output_fields=["id", "score"], consistency_level="Strong")
        _check_ledger_rows(list(rows), [{"id": 1, "score": 42}])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("populated", [False, True])
    def test_nullable_admission(self, client, name, populated, record_property):
        """Reject both invalid options before adding a nullable vector to the same baseline."""
        record_property("admission_sdk", pymilvus.__version__)
        check_versions()
        expected = [{"id": 1, "score": 42}] if populated else []
        if populated:
            self._check_create_recovery(client, name)
        else:
            self._create_scalar(client, name)
            _load_once(client, name)
        before = client.describe_collection(name)
        _checked_fields(before["fields"], {"id": DataType.INT64, "score": DataType.INT64})
        for options in ({}, {"nullable": False}):
            with _check_field_add(client, name, "emb", DataType.FLOAT_VECTOR, 4, local=True):
                with pytest.raises(ParamError) as error:
                    client.add_collection_field(
                        name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, **options
                    )
            assert error.value.code == 1, options
            assert error.value.message == "Adding vector field to existing collection requires nullable=True", options
            after = client.describe_collection(name)
            assert after["collection_id"] == before["collection_id"] and after["fields"] == before["fields"], options
            with _check_query(client, name, "id >= 0", ["id", "score"]):
                _check_ledger_rows(read_rows(client, name, ["id", "score"]), expected)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded, options

        if populated:
            for dim in (4, 1):
                self._check_duplicate_name(client, name, before, dim)
            self._add_first_vector(client, name, before, DataType.FLOAT_VECTOR, {"dim": 4})
        else:
            with _check_field_add(client, name, "emb", DataType.FLOAT_VECTOR, 4):
                client.add_collection_field(
                    name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
                )
            self._check_added_vector(before, client.describe_collection(name), "emb", DataType.FLOAT_VECTOR, 4)
        with _check_query(client, name, "id >= 0", ["id", "score", "emb"]):
            _check_ledger_rows(
                read_rows(client, name, ["id", "score", "emb"]), [dict(row, emb=None) for row in expected]
            )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded

    def _add_first_vector(self, client, name, before, kind, options):
        with _check_field_add(client, name, "emb", kind, options.get("dim")):
            client.add_collection_field(name, retry_times=0, field_name="emb", data_type=kind, nullable=True, **options)
        added = client.describe_collection(name)
        self._check_added_vector(before, added, "emb", kind, options.get("dim"))
        assert _read_metadata(client.get_load_state, name)["state"].name == "Loaded"
        rows = list(_get_strong_by_int_ids(client, name, [1], ["id", "score", "emb"]))
        _check_ledger_rows(rows, [{"id": 1, "score": 42, "emb": None}])
        return added

    def _check_duplicate_name(self, client, name, before, dim):
        """Reject a conflicting vector name without replacing the scalar field."""
        with (
            _check_field_add(
                client, name, "score", DataType.FLOAT_VECTOR, dim, rejection="duplicated field name score"
            ),
            pytest.raises(MilvusException) as refusal,
        ):
            client.add_collection_field(
                name, retry_times=0, field_name="score", data_type=DataType.FLOAT_VECTOR, dim=dim, nullable=True
            )
        if refusal.value.code != 1100 or not re.search(
            r"(?<!\w)duplicated field name score(?!\w)", refusal.value.message
        ):
            raise AssertionError(("Expected duplicate score field rejection", refusal.value.code))
        _check_rejection_metadata(client, name, before)
        _checked_fields(before["fields"], {"id": DataType.INT64, "score": DataType.INT64})
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _check_ledger_rows(
            list(_get_strong_by_int_ids(client, name, [1], ["id", "score"])),
            [{"id": 1, "score": 42}],
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("released", [False, True])
    @pytest.mark.parametrize("scalar_index", [False, True])
    def test_two_vectors_drop(self, client, name, released, scalar_index, record_property, monkeypatch):
        """Retain the actual Search status and per-key ledger through both online and released drops."""

        def bind(stub):
            search_rpc = stub.Search

            def capture_search(request, *args, **kwargs):
                response = search_rpc(request, *args, **kwargs)
                if request.collection_name == name:
                    record_property(
                        "drop_search_status",
                        repr(
                            (
                                time.time_ns(),
                                response.status.code,
                                bool(response.status.reason),
                                response.status.error_code,
                            )
                        ),
                    )
                return response

            monkeypatch.setattr(stub, "Search", capture_search)

        _watch_stubs(client._get_connection(), monkeypatch, bind)
        self._create_scalar(client, name)
        for field in ("a", "b"):
            client.add_collection_field(
                name, retry_times=0, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
            )
        idx = client.prepare_index_params()
        for field in ("a", "b"):
            idx.add_index(field, index_type="FLAT", metric_type="L2")
        if scalar_index:
            idx.add_index("score", index_name="score_idx", index_type="INVERTED")
        _create_index_once(client, name, idx)
        # Reverse the vector order so the same probe identifies a different row in each field.
        expected = {pk: 41 + pk for pk in range(100)}
        inserted = [
            {"id": pk, "score": score, "a": [float(pk), 0.0, 0.0, 0.0], "b": [float(99 - pk), 0.0, 0.0, 0.0]}
            for pk, score in expected.items()
        ]
        _check_write(client.insert(name, deepcopy(inserted), retry_times=0), "insert", list(expected))
        _flush_once(client, name)
        _load_once(client, name)
        initial = client.describe_collection(name)
        types = {"id": DataType.INT64, "score": DataType.INT64, "a": DataType.FLOAT_VECTOR, "b": DataType.FLOAT_VECTOR}
        fields_by_name = _checked_fields(initial["fields"], types)
        original_ids = {field["field_id"] for field in fields_by_name.values()}
        assert len(original_ids) == len(fields_by_name), fields_by_name
        for field in ("a", "b"):
            vector = fields_by_name[field]
            assert vector.get("nullable") is True and vector["params"]["dim"] == 4, vector
        scalar_indexes = {"score_idx"} if scalar_index else set()

        def read_ledger(fields):
            # Keep one extra slot so a duplicate row cannot be hidden by the query limit.
            limit = len(expected) + 1
            with _check_query(client, name, "id >= 0", fields, limit=limit):
                return client.query(
                    name,
                    filter="id >= 0",
                    limit=limit,
                    output_fields=fields.copy(),
                    consistency_level="Strong",
                    strict_float32=True,
                )

        def ledger(stage):
            _check_total(client, name, len(expected))
            rows = read_ledger(list(fields_by_name))
            assert all(set(row) == set(fields_by_name) for row in rows), stage
            actual = {row["id"]: row["score"] for row in rows}
            delta = {
                pk: (expected.get(pk), actual.get(pk))
                for pk in expected.keys() | actual.keys()
                if expected.get(pk) != actual.get(pk)
            }
            snapshot = (
                stage,
                client.describe_collection(name),
                _read_metadata(client.list_indexes, name),
                _read_metadata(client.get_load_state, name),
            )
            record_property("drop_ledger", repr((snapshot, len(rows), actual, delta)))
            assert snapshot[3]["state"] == LoadState.Loaded
            assert snapshot[1]["collection_id"] == initial["collection_id"]
            assert _checked_fields(snapshot[1]["fields"], types) == fields_by_name
            vectors = fields_by_name.keys() & {"a", "b"}
            _check_index_names(snapshot[2], scalar_indexes | vectors)
            assert len(rows) == len(expected) and actual == expected, stage
            for row in rows:
                assert type(row["id"]) is int and type(row["score"]) is int, row
                for field in vectors:
                    assert isinstance(row[field], np.ndarray) and row[field].dtype == np.float32, row
                    assert np.array_equal(row[field], inserted[row["id"]][field]), row

        ledger("baseline")
        _reject_id_search(client, name, (7, 7), "", "duplicate IDs found in search request")
        _reject_id_search(
            client, name, (7,), "", "multiple vector fields exist, please specify anns_field in search_params"
        )
        ledger("after_rejected_ids")
        for field, nearest, filtered in (("a", 7, 8), ("b", 92, 91)):
            _check_index_definition(client, name, field, "FLAT", "L2")
            for expr, expected_id, distance in (("id in [7, 92]", nearest, 0.0), ("id in [8, 91]", filtered, 1.0)):
                [hits] = client.search(
                    name,
                    data=[[7.0, 0.0, 0.0, 0.0]],
                    anns_field=field,
                    filter=expr,
                    limit=1,
                    consistency_level="Strong",
                )
                [hit] = hits
                assert type(hit["id"]) is int and hit["id"] == expected_id, (field, expr, hit)
                assert type(hit["distance"]) is float and hit["distance"] == distance, hit
        for field, remaining in (("a", {"b"}), ("b", set())):
            if released:
                _release_and_verify(client, name)
            client.drop_collection_field(name, retry_times=0, field_name=field)
            del fields_by_name[field]
            del types[field]
            state = _read_metadata(client.get_load_state, name)["state"]
            description = client.describe_collection(name)
            fields = _checked_fields(description["fields"], types)
            indexes = _read_metadata(client.list_indexes, name)
            record_property("drop_state", repr((field, description, state, indexes)))
            assert state == (LoadState.NotLoad if released else LoadState.Loaded)
            assert fields == fields_by_name
            _check_index_names(indexes, scalar_indexes | remaining)

            if released:
                _load_once(client, name)
            ledger("after drop " + field)
            _check_dropped_projection(client, name, field)
            if remaining:
                hits = client.search(
                    name, data=[[1.25, 0.0, 0.0, 0.0]], anns_field="b", limit=1, consistency_level="Strong"
                )
                record_property("remaining_vector_search", repr((field, hits)))
                assert len(hits) == 1, hits
                [hit] = hits[0]
                assert type(hit["id"]) is int and hit["id"] == 98, hit
                assert type(hit["distance"]) is float and hit["distance"] == 0.0625, hit
            else:
                with _rejected_search(
                    client, client._get_connection(), name, "vector", vector=(1.0, 0.0, 0.0, 0.0)
                ) as exc:
                    client.search(name, data=[[1.0, 0.0, 0.0, 0.0]], limit=1)
                record_property("last_vector_search", repr((field, _rpc_diagnostic(exc.value))))

        expected[1] = 1001
        _check_write(client.upsert(name, [{"id": 1, "score": expected[1]}], retry_times=0), "upsert", [1])
        ledger("after upsert before reload")
        _release_and_verify(client, name)
        _load_once(client, name)
        ledger("after reload")
        before = client.describe_collection(name)
        client.add_collection_field(
            name, retry_times=0, field_name="b", data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True
        )
        added = client.describe_collection(name)
        self._check_added_vector(before, added, "b", DataType.FLOAT_VECTOR, 8)
        new = next(f for f in added["fields"] if f["name"] == "b")
        assert new["field_id"] > max(original_ids), new
        rows = read_ledger(["id", "score", "b"])
        _check_ledger_rows(
            sorted(rows, key=lambda row: row["id"]),
            [{"id": pk, "score": score, "b": None} for pk, score in expected.items()],
            "after re-adding b",
        )
        _check_index_names(_read_metadata(client.list_indexes, name), scalar_indexes)
        client.drop_collection_field(name, retry_times=0, field_name="b")
        assert _checked_fields(client.describe_collection(name)["fields"], types) == fields_by_name
        _check_index_names(_read_metadata(client.list_indexes, name), scalar_indexes)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        with _rejected_search(client, client._get_connection(), name, "vector", vector=(0.0,) * 8) as rejected:
            client.search(name, data=[[0.0] * 8], limit=1)
        record_property("unindexed_search", repr(_rpc_diagnostic(rejected.value)))

        ledger("unindexed round trip")
        _check_dropped_projection(client, name, "b")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("inline_indexes", [0, 1, 2], ids=["deferred", "inline_score", "inline_both"])
    def test_scalar_index_and_partition_load(self, client, name, inline_indexes, record_property):
        """Compare creation-time and deferred indexes on identical partition and full-table reads."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT64)
        inline = bool(inline_indexes)
        idx = client.prepare_index_params()
        if inline_indexes:
            idx.add_index("score", index_type="INVERTED", index_name="score_idx")
        if inline_indexes == 2:
            idx.add_index("id", index_type="INVERTED", index_name="id_idx")
        options = {"index_params": idx} if inline else {}
        self._create_field_collection(client, name, schema, consistency_level="Strong", **options)
        state = _read_metadata(client.get_load_state, name)
        record_property("creation_load_state", repr((inline_indexes, inline, state)))
        assert state["state"] == (LoadState.Loaded if inline else LoadState.NotLoad), state
        if inline:
            _release_and_verify(client, name)
        client.create_partition(name, "p", retry_times=0)
        client.create_partition(name, "q", retry_times=0)
        rows = [{"id": i, "score": i + 41} for i in range(INDEX_ROWS)]
        # Both partitions match the same predicate, so ignoring partition_names changes the result.
        control = {"id": len(rows), "score": 42}
        _check_write(
            client.insert(name, [row.copy() for row in rows], partition_name="p", retry_times=0),
            "insert",
            range(len(rows)),
        )
        _check_write(client.insert(name, [control.copy()], partition_name="q", retry_times=0), "insert", [len(rows)])
        _flush_once(client, name)
        for count in [inline_indexes] if inline else [0, 1, 2]:
            if count and not inline:
                field = ("score", "id")[count - 1]
                pending = client.prepare_index_params()
                pending.add_index(field, index_type="INVERTED", index_name=f"{field}_idx")
                _create_index_once(client, name, pending)
            self._check_partition_load(client, name, count, rows, control, record_property)

    def _check_partition_load(self, client, name, indexes, rows, control, record_property):
        expected_indexes = ("score_idx", "id_idx")[:indexes]
        _check_index_names(_read_metadata(client.list_indexes, name), expected_indexes)
        for index in expected_indexes:
            info = _wait_for_index_rows(client, name, index, len(rows) + 1, timeout=180)
            assert info["field_name"] == index.removesuffix("_idx"), info
            assert info["index_type"] == "INVERTED", info
            assert all(type(info[key]) is int for key in ("indexed_rows", "total_rows", "pending_index_rows")), info
            record_property("loaded_scalar_index", repr(info))
        _load_once(client, name)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows + [control])

        def check_partition(partition, expr, expected):
            with _check_query(client, name, expr, ["id", "score"], partitions=(partition,)):
                actual = client.query(
                    name,
                    filter=expr,
                    partition_names=[partition],
                    output_fields=["id", "score"],
                    consistency_level="Strong",
                )
            _check_ledger_rows(sorted(actual, key=lambda row: row["id"]), expected)

        check_partition("p", "score == 42", [{"id": 1, "score": 42}])
        check_partition("q", "score == 42", [control])
        _release_and_verify(client, name, partition="p")
        check_partition("q", "score == 42", [control])
        _release_and_verify(client, name)
        _load_once(client, name, partition_names=["p"])
        assert _read_metadata(client.get_load_state, name, partition_name="p")["state"] == LoadState.Loaded
        assert _read_metadata(client.get_load_state, name, partition_name="q")["state"] == LoadState.NotLoad
        check_partition("p", "score == 42", [{"id": 1, "score": 42}])
        check_partition("p", "id >= 0", rows)
        _release_and_verify(client, name, partition="p")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("primary", [DataType.INT64, DataType.VARCHAR])
    @pytest.mark.parametrize("auto_id", [False, True])
    def test_primary_autoid_default_dynamic(self, client, name, primary, auto_id):
        """Check key generation, defaults and dynamic fields across conversion."""
        schema = client.create_schema(description=uuid4().hex, auto_id=auto_id, enable_dynamic_field=True)
        schema.add_field("id", primary, is_primary=True, **({"max_length": 64} if primary == DataType.VARCHAR else {}))
        schema.add_field("score", DataType.INT64, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32, default_value="fallback")
        schema.add_field("payload", DataType.JSON, nullable=True)
        self._create_field_collection(client, name, schema, consistency_level="Strong")
        row = {"unknown": {"k": 1}, "payload": {"a": None, "b": []}}
        expected_pk = "pk" if primary == DataType.VARCHAR else 7
        if not auto_id:
            row["id"] = expected_pk
        result = client.insert(name, [row], retry_times=0)
        assert type(result["insert_count"]) is int and result["insert_count"] == 1, result
        [pk] = result["ids"]
        assert type(pk) is type(expected_pk), result
        if not auto_id:
            assert pk == expected_pk, result
        _load_once(client, name)
        if auto_id:
            # A replay after a lost Insert reply can allocate a second PK. Two rows suffice to expose it.
            with _check_query(client, name, "", ["id"], limit=2):
                keys = client.query(name, filter="", output_fields=["id"], limit=2, consistency_level="Strong")
            assert [row["id"] for row in keys] == [pk] and type(keys[0]["id"]) is type(pk), keys

        def check_row():
            fields = ["id", "score", "tag", "payload", "unknown"]
            with _check_query(client, name, f"id in [{pk!r}]", fields):
                rows = list(client.get(name, ids=[pk], output_fields=fields.copy(), consistency_level="Strong"))
            assert rows == [
                {"id": pk, "score": None, "tag": "fallback", "payload": {"a": None, "b": []}, "unknown": {"k": 1}}
            ]
            assert type(rows[0]["id"]) is type(pk) and type(rows[0]["unknown"]["k"]) is int, rows

        check_row()
        before = _read_metadata(client.describe_collection, name)
        types = {"id": primary, "score": DataType.INT64, "tag": DataType.VARCHAR, "payload": DataType.JSON}
        if any(field["name"] == "$meta" for field in before["fields"]):
            types["$meta"] = DataType.JSON
        _checked_fields(before["fields"], types)
        _check_drop_rejection(client, name, "id", key="primary")
        _check_rejection_metadata(client, name, before)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        check_row()

    @pytest.mark.tags(CaseLabel.L1)
    def test_primary_only_scalar_evolution(self, client, name):
        """
        target: F04 primary-only collection and online scalar field evolution
        method: 1. Load two keys. 2. Add a nullable column and write it. 3. Drop it and reload.
        expected: the original keys survive, historical values start NULL and the dropped field disappears
        """
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        self._create_field_collection(client, name, schema, consistency_level="Strong")
        initial = client.describe_collection(name)
        identity = initial["collection_id"]
        _checked_fields(initial["fields"], {"id": DataType.INT64})
        rows = [{"id": 1}, {"id": 2}]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [1, 2])
        _flush_once(client, name)
        _load_once(client, name)
        _check_ledger_rows(read_rows(client, name, ["id"]), rows)
        client.add_collection_field(name, retry_times=0, field_name="score", data_type=DataType.INT64, nullable=True)
        added = client.describe_collection(name)
        assert added["collection_id"] == identity
        fields = _checked_fields(added["fields"], {"id": DataType.INT64, "score": DataType.INT64})
        assert fields["score"]["nullable"] is True, fields
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _check_ledger_rows(read_rows(client, name, ["id", "score"]), [dict(row, score=None) for row in rows])
        _check_write(client.upsert(name, [{"id": 2, "score": 42}], retry_times=0), "upsert", [2])
        _check_ledger_rows(read_rows(client, name, ["id", "score"]), [{"id": 1, "score": None}, {"id": 2, "score": 42}])
        client.drop_collection_field(name, retry_times=0, field_name="score")
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
                _load_once(client, name)
            description = client.describe_collection(name)
            assert description["collection_id"] == identity
            _checked_fields(description["fields"], {"id": DataType.INT64})
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            _check_ledger_rows(read_rows(client, name, ["id"]), rows)
            _check_dropped_projection(client, name, "score")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("loaded", [False, True])
    def test_hybrid_and_historical_upsert(self, client, name, loaded):
        """Check hybrid search and updates to rows written before conversion."""
        self._create_scalar(client, name)
        _check_write(client.insert(name, [{"id": 1, "score": 42}], retry_times=0), "insert", [1])
        _flush_once(client, name)
        if loaded:
            _load_once(client, name)
        assert _read_metadata(client.get_load_state, name)["state"] == (
            LoadState.Loaded if loaded else LoadState.NotLoad
        )
        for field in ("a", "b"):
            client.add_collection_field(
                name, retry_times=0, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
            )
        idx = client.prepare_index_params()
        for field in ("a", "b"):
            idx.add_index(field, index_type="FLAT", metric_type="L2")
        _create_index_once(client, name, idx)
        for field in ("a", "b"):
            _check_index_definition(client, name, field, "FLAT", "L2")
        _load_once(client, name)

        def check_rows(rows, expected):
            for row, want in zip(rows, expected, strict=True):
                assert row.keys() == want.keys(), row
                for field in ("id", "score"):
                    assert type(row[field]) is int and row[field] == want[field], row
                for field in ("a", "b"):
                    if want[field] is None:
                        assert row[field] is None, row
                    else:
                        assert isinstance(row[field], np.ndarray) and row[field].dtype == np.float32, row
                        assert np.array_equal(row[field], want[field]), row

        def check_get(expected):
            rows = _get_strong_by_int_ids(client, name, [1], list(expected), strict_float32=True)
            check_rows(list(rows), [expected])

        check_get({"id": 1, "score": 42, "a": None, "b": None})
        update = {"id": 1, "score": 45, "a": [1.0, 0.0, 0.0, 0.0], "b": [2.0, 0.0, 0.0, 0.0]}
        _check_write(client.upsert(name, [deepcopy(update)], retry_times=0), "upsert", [1])
        _check_total(client, name, 1)
        # Only the upserted row appears in both top-two lists. Either field alone ranks a different row first.
        near = [0.0, 0.0, 0.0, 0.0]
        far = [3.0, 0.0, 0.0, 0.0]
        controls = [
            {"id": 2, "score": 43, "a": near, "b": far},
            {"id": 3, "score": 44, "a": far, "b": near},
        ]
        _check_write(client.insert(name, deepcopy(controls), retry_times=0), "insert", [2, 3])
        requests = [
            AnnSearchRequest(data=[near], anns_field=field, param={"metric_type": "L2", "params": {}}, limit=2)
            for field in ("a", "b")
        ]

        zero_probe = (0.0, 0.0, 0.0, 0.0)

        @contextmanager
        def check_branches(second, *, k=60, rejection_reason=None):
            database = client._generate_call_context().get_db_name() or "default"
            with _capture_search(
                client._get_connection(), "hybrid", (database, name), rejection_reason=rejection_reason
            ) as sent:
                yield
            for rpc in sent:
                assert rpc.collection_name == name and not rpc.partition_names and not rpc.output_fields
                _check_rrf(rpc, k=k, strong=True)
                expected = {"a": ("2", zero_probe), second[0]: second[1:]}
                for branch in rpc.requests:
                    [field] = [pair.value for pair in branch.search_params if pair.key == "anns_field"]
                    assert field in expected, (field, expected)
                    topk, vector = expected.pop(field)
                    _check_search_input(branch, name, "hybrid", field, topk=topk, vector=vector)
                assert not expected, expected

        def check_hybrid():
            # A non-default k distinguishes the requested ranker from a silent fallback to 60.
            k = 20
            with check_branches(("b", "2", zero_probe), k=k):
                hits = client.hybrid_search(
                    name, reqs=requests, ranker=RRFRanker(k=k), limit=1, consistency_level="Strong"
                )
            assert len(hits) == 1 and len(hits[0]) == 1, hits
            hit = hits[0][0]
            assert type(hit["id"]) is int and hit["id"] == 1, hits
            # ID 1 ranks second in each branch and must contribute exactly twice.
            assert hit["distance"] == pytest.approx(2 / (k + 2)), hits

        check_hybrid()
        check_get(update)
        _check_total(client, name, 3)
        check_rows(read_rows(client, name, list(update), strict_float32=True), [update, *controls])
        missing = AnnSearchRequest([[1.0, 0.0, 0.0, 0.0]], "missing_emb", {"metric_type": "L2", "params": {}}, 1)
        invalid_branch = ("missing_emb", "1", (1.0, 0.0, 0.0, 0.0))
        reason = "fieldName(missing_emb) not found"
        with check_branches(invalid_branch, rejection_reason=reason), pytest.raises(MilvusException) as exc:
            client.hybrid_search(
                name, reqs=[requests[0], missing], ranker=RRFRanker(), limit=1, consistency_level="Strong"
            )
        if exc.value.code != 1100 or reason not in exc.value.message:
            raise AssertionError(("Unexpected hybrid branch rejection", exc.value.code))
        check_hybrid()

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kind,options,vector,index,metric",
        [
            (DataType.BINARY_VECTOR, {"dim": 8}, bytes([1]), "BIN_FLAT", "HAMMING"),
            (DataType.SPARSE_FLOAT_VECTOR, {}, {1: 1.0, 3: 0.5}, "SPARSE_INVERTED_INDEX", "IP"),
        ],
    )
    def test_first_vector_write_search(self, client, name, kind, options, vector, index, metric, record_property):
        """Write and search a known vector after adding the first vector field."""
        self._create_scalar(client, name)
        _load_once(client, name)
        _check_write(client.insert(name, [{"id": 1, "score": 42}], retry_times=0), "insert", [1])
        _check_total(client, name, 1)
        initial = client.describe_collection(name)
        _checked_fields(initial["fields"], {"id": DataType.INT64, "score": DataType.INT64})
        added = self._add_first_vector(client, name, initial, kind, options)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type=index, metric_type=metric)
        _create_index_once(client, name, idx)
        row = {"id": 2, "score": 43, "emb": deepcopy(vector)}
        _check_write(client.insert(name, [deepcopy(row)], retry_times=0), "insert", [2])
        _flush_once(client, name)
        _load_once(client, name)
        # A single non-null row always wins, even if the metric is wrong.
        if kind == DataType.BINARY_VECTOR:
            probes = [(vector, 0), (bytes([3]), 1)]
        else:
            probes = [(vector, 1.25), ({3: 1.0}, 0.5)]
        for reload in (False, True):
            if reload:
                _release_and_verify(client, name)
                _load_once(client, name)
                reloaded = client.describe_collection(name)
                assert reloaded["collection_id"] == initial["collection_id"]
                types = {"id": DataType.INT64, "score": DataType.INT64, "emb": kind}
                assert _checked_fields(reloaded["fields"], types) == _checked_fields(added["fields"], types)
            _check_index_definition(client, name, "emb", index, metric)
            _check_total(client, name, 2)
            _check_strong_rows(client, name, [{"id": 1, "score": 42}, {"id": 2, "score": 43}])
            for probe, expected_distance in probes:
                hits = client.search(
                    name,
                    data=[probe],
                    anns_field="emb",
                    limit=2,
                    search_params={"metric_type": metric, "params": {}},
                    consistency_level="Strong",
                )
                assert len(hits) == 1, hits
                [hit] = hits[0]
                assert type(hit["id"]) is int and hit["id"] == 2, hit
                assert type(hit["distance"]) is float and hit["distance"] == expected_distance, (metric, probe, hits)
            # PyMilvus materializes binary query values as a single bytes element.
            stored = [vector] if kind == DataType.BINARY_VECTOR else vector
            expected = [{"id": 1, "emb": None}, {"id": 2, "emb": stored}]
            ids = [item["id"] for item in expected]
            fetched = _get_strong_by_int_ids(client, name, ids, ["id", "emb"])
            actual = sorted(fetched, key=lambda item: item["id"])
            assert actual == expected and all(type(item["id"]) is int for item in actual), actual

        if kind == DataType.SPARSE_FLOAT_VECTOR:
            # Finished statistics alone can include small segments that skipped the build.
            coord_log = evidence_setting("VECTORLESS_COORD_TRACE_FILE")
            if coord_log:
                with open(coord_log, encoding="utf-8") as stream:
                    stream.seek(0, 2)
                    coord_start = stream.tell()
            size = transition_rows(record_property)
            batch = [{"id": i, "score": i + 100, "emb": {3: 2.0 if i == 3 else 0.25}} for i in range(3, size + 3)]
            _check_write(client.insert(name, batch, retry_times=0), "insert", range(3, size + 3))
            _flush_once(client, name)
            segments = _stable_flushed_segments(client, name, size + 2, timeout=180, indexes=("emb",), l1_only=True)
            [target] = [seg for seg in segments if seg.num_rows >= size]
            assert target.collection_id == initial["collection_id"], target
            if coord_log:
                builds, _ = _wait_index_trace(
                    coord_log, coord_start, target.collection_id, [target], index, require_view=False
                )
                record_property(
                    "physical_index_build", repr((target.collection_id, target.segment_id, builds[target.segment_id]))
                )
            else:
                record_property("physical_index_build", "unverified: no coordinator trace")
            _release_and_verify(client, name)
            _load_once(client, name)
            _check_index_definition(client, name, "emb", index, metric)
            _check_total(client, name, size + 2)
            # IP on coordinate 3 cannot detect extra coordinates or corruption outside the top two.
            for start in range(1, size + 3, 4096):
                end = min(start + 4096, size + 3)
                rows = read_rows(client, name, ["id", "score", "emb"], f"id >= {start} and id < {end}")
                for pk, current in zip(range(start, end), rows, strict=True):
                    if pk == 1:
                        wanted = {"id": 1, "score": 42, "emb": None}
                    elif pk == 2:
                        wanted = row
                    else:
                        wanted = {"id": pk, "score": pk + 100, "emb": {3: 2.0 if pk == 3 else 0.25}}
                    assert current == wanted, current
                    assert type(current["id"]) is int and type(current["score"]) is int, current
                    if current["emb"] is not None:
                        assert all(type(k) is int and type(v) is float for k, v in current["emb"].items()), current
            [ranked] = client.search(
                name,
                data=[{3: 1.0}],
                anns_field="emb",
                limit=2,
                output_fields=["score"],
                search_params={"metric_type": "IP", "params": {}},
                consistency_level="Strong",
            )
            for hit in ranked:
                assert type(hit["id"]) is int and type(hit["distance"]) is float, hit
                assert type(hit["entity"]["score"]) is int, hit
            assert [(hit["id"], hit["distance"], hit["entity"]) for hit in ranked] == [
                (3, 2.0, {"score": 103}),
                (2, 0.5, {"score": 43}),
            ], ranked

    @pytest.mark.tags(CaseLabel.L1)
    def test_vector_load_fields_and_search_control(self, client, name):
        """
        target: F02 and F03 distinguish a vector schema from an explicitly vectorless one
        method: 1. Reject loading only scalar fields. 2. Load all fields and search the baseline rows.
        expected: scalar projection alone cannot be loaded, all valid vector paths find id 7
        """
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
        self._create_field_collection(client, name, schema, consistency_level="Strong")
        rows = [{"id": i, "score": 100 + i, "tag": "stable"} for i in range(10)]
        data = [dict(row, emb=[20.0 + row["id"], 0.0]) for row in rows]
        _check_write(client.insert(name, deepcopy(data), retry_times=0), "insert", range(len(rows)))
        _flush_once(client, name)
        before = _read_metadata(client.describe_collection, name)
        # Field selection is checked before index availability, and the primary key takes precedence.
        for fields, reason in (
            (["score"], "does not contain primary key field id"),
            (["id", "score"], "does not contain vector field"),
        ):
            _rejected_submission(client, name, 1100, reason, load_fields=fields)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
            _check_rejection_metadata(client, name, before)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        _create_index_once(client, name, idx)
        _check_index_definition(client, name, "emb", "FLAT", "L2")
        _rejected_submission(client, name, 1100, "does not contain vector field", load_fields=["id", "score", "tag"])
        _check_rejection_metadata(client, name, before, indexes=["emb"])
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
        _load_once(client, name)
        _check_total(client, name, len(rows))
        with _check_query(client, name, "id >= 0", ["id", "score", "tag"]):
            _check_ledger_rows(read_rows(client, name, ["id", "score", "tag"]), rows)
        _check_strong_rows(client, name, data)
        probe = [[27.25, 0.0]]
        database = client._generate_call_context().get_db_name() or "default"
        with (
            _capture_search(
                client._get_connection(),
                "vector",
                (database, name),
                rejection_reason="fieldName(missing_ann) not found",
            ) as calls,
            pytest.raises(MilvusException) as wrong_field,
        ):
            client.search(name, data=probe, anns_field="missing_ann", limit=1)
        assert wrong_field.value.code == 1100, wrong_field.value
        assert "fieldName(missing_ann) not found" in wrong_field.value.message, wrong_field.value
        for request in calls:
            _check_search_input(request, name, "vector", "missing_ann", vector=probe[0])
        # Query may return sorted PKs. Search must preserve the caller's group order.
        with _capture_search(client._get_connection(), "ids", (database, name)) as calls:
            groups = client.search(name, ids=[9, 0], limit=2, output_fields=["score"])
        for rpc in calls:
            _check_search_input(rpc, name, "ids", "", topk="2", output_fields=("score",), pks=(9, 0))
        assert len(groups) == 2, groups
        for group, expected_ids in zip(groups, ((9, 8), (0, 1))):
            assert len(group) == 2, group
            for hit, pk, distance in zip(group, expected_ids, (0.0, 1.0)):
                assert type(hit["id"]) is int and hit["id"] == pk, hit
                score = hit["entity"]["score"]
                assert type(score) is int and score == 100 + pk, hit
                assert type(hit["distance"]) is float and hit["distance"] == distance, hit

        _reject_id_search(client, name, (7, 7), "", "duplicate IDs found in search request")
        _reject_id_search(client, name, (7,), "score", "field (score) to search is not of vector data type")
        _reject_id_search(client, name, (7, 99999), "score", "field (score) to search is not of vector data type")
        _reject_id_search(client, name, (7, 99999), "", "missing IDs = [99999]")
        # Exclude the second nearest row so an ignored filter changes the first page.
        candidates = [4, 5, 6, 7, 9]
        ranked = sorted(((20.0 + pk - probe[0][0]) ** 2, pk) for pk in candidates)
        batch_size = 2
        for options in ({}, {"anns_field": "emb"}):
            field = options.get("anns_field", "")
            for inputs, expected, distances in (
                ({"data": probe}, [(7, 107), (8, 108), (6, 106)], [0.0625, 0.5625, 1.5625]),
                # Use an endpoint so the second neighbor is unique and a PK echo cannot pass.
                ({"ids": [9]}, [(9, 109), (8, 108)], [0.0, 1.0]),
            ):
                entry = "ids" if "ids" in inputs else "vector"
                with _capture_search(client._get_connection(), entry, (database, name)) as calls:
                    result = client.search(name, limit=len(expected), output_fields=["score"], **inputs, **options)
                for rpc in calls:
                    _check_search_input(
                        rpc,
                        name,
                        entry,
                        field,
                        topk=str(len(expected)),
                        vector=(27.25, 0.0),
                        output_fields=("score",),
                        pks=(9,),
                    )
                assert len(result) == 1, result
                assert all(
                    type(hit["id"]) is int
                    and set(hit["entity"]) == {"score"}
                    and type(hit["entity"]["score"]) is int
                    and type(hit["distance"]) is float
                    for hit in result[0]
                ), result
                assert [(hit["id"], hit["entity"]["score"]) for hit in result[0]] == expected
                assert [hit["distance"] for hit in result[0]] == distances
            req = AnnSearchRequest(probe, options.get("anns_field", ""), {"metric_type": "L2", "params": {}}, 1)
            with _capture_search(client._get_connection(), "hybrid", (database, name)) as calls:
                hits = client.hybrid_search(name, [req], RRFRanker(), limit=1)
            for rpc in calls:
                assert not rpc.partition_names and not rpc.output_fields, rpc
                _check_rrf(rpc)
                [branch] = rpc.requests
                _check_search_input(branch, name, "hybrid", options.get("anns_field", ""), vector=probe[0])
            assert len(hits) == 1 and [hit["id"] for hit in hits[0]] == [7]
            assert type(hits[0][0]["id"]) is int and type(hits[0][0]["distance"]) is float, hits
            assert hits[0][0]["distance"] == pytest.approx(1 / 61), hits
            expr = f"id in {candidates}"
            with (
                _capture_search(client._get_connection(), "iterator", (database, name)) as calls,
                closing(
                    client.search_iterator(
                        name,
                        data=probe,
                        batch_size=batch_size,
                        filter=expr,
                        search_params={"metric_type": "L2"},
                        **options,
                    )
                ) as iterator,
            ):
                probe_end = len(calls)
                seen = []
                while True:
                    page = iterator.next()
                    if len(page) == 0:
                        break
                    assert len(page) <= batch_size
                    assert all(type(hit.id) is int and type(hit.distance) is float for hit in page), page
                    seen.extend((hit.id, hit.distance) for hit in page)
                    assert len(seen) <= len(ranked), seen
                assert [pk for pk, _ in seen] == [pk for _, pk in ranked]
                assert [distance for _, distance in seen] == [distance for distance, _ in ranked]
            # PyMilvus probes V2 with one result before requesting full pages.
            assert 0 < probe_end < len(calls)
            for index, rpc in enumerate(calls):
                _check_search_input(
                    rpc,
                    name,
                    "iterator",
                    field,
                    topk="1" if index < probe_end else str(batch_size),
                    vector=(27.25, 0.0),
                    expr=expr,
                )

    @pytest.mark.tags(CaseLabel.L1)
    def test_partition_key_load_fields(self, client, name):
        """Check partial loading against the partition key requirements."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("bucket", DataType.INT64, is_partition_key=True)
        schema.add_field("score", DataType.INT64)
        self._create_field_collection(client, name, schema, num_partitions=2)
        rows = [{"id": 1, "bucket": 7, "score": 42}, {"id": 2, "bucket": 8, "score": 42}]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", [1, 2])
        before = _read_metadata(client.describe_collection, name)
        for fields, reason in (
            (["score"], "does not contain primary key field id"),
            (["id", "score"], "does not contain partition key field bucket"),
        ):
            _rejected_submission(client, name, 1100, reason, load_fields=fields)
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.NotLoad
            _check_rejection_metadata(client, name, before)
        _load_once(client, name)
        _checked_fields(before["fields"], {"id": DataType.INT64, "bucket": DataType.INT64, "score": DataType.INT64})
        _check_drop_rejection(client, name, "bucket", key="partition")
        _check_rejection_metadata(client, name, before)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        _check_ledger_rows(read_rows(client, name, ["id", "bucket", "score"]), rows)
        for row in rows:
            expr = f"bucket == {row['bucket']}"
            with _check_query(client, name, expr, ["id", "score"]):
                result = client.query(name, filter=expr, output_fields=["id", "score"], consistency_level="Strong")
            _check_ledger_rows(result, [{"id": row["id"], "score": row["score"]}], row)

    @pytest.mark.tags(CaseLabel.L1)
    # A rerun ending in XFAIL can hide a setup, assertion or teardown failure.
    @pytest.mark.flaky(reruns=0)
    @pytest.mark.xfail(
        strict=True, raises=_IteratorUsesDefaultConsistency, reason="PyMilvus #3978: iterator ignores explicit Strong"
    )
    def test_vectorless_search_iterator_consistency(self, client, name, record_property):
        """An Eventually collection must honor explicit Strong on the iterator wire (PyMilvus #3978)."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        self._create_field_collection(client, name, schema, index_params=idx, consistency_level="Eventually")
        _check_index_definition(client, name, "emb", "FLAT", "L2")
        info = client.describe_collection(name)
        assert info["consistency_level"] == common_pb2.Eventually
        _check_write(client.insert(name, [{"id": 7, "emb": [1.0, 0.0]}], retry_times=0), "insert", [7])
        _check_total(client, name, 1)
        replies = {}
        with _capture_search(
            client._get_connection(),
            "iterator",
            (client._generate_call_context().get_db_name() or "default", name),
            iterator_replies=replies,
        ) as calls:
            with closing(
                client.search_iterator(
                    name,
                    data=[[1.0, 0.0]],
                    anns_field="emb",
                    batch_size=1,
                    search_params={"metric_type": "L2"},
                    consistency_level="Strong",
                )
            ) as iterator:
                probe_end = len(calls)
                page = iterator.next()
                assert len(calls) > probe_end
                assert [hit.id for hit in page] == [7]
                assert type(page[0].id) is int and type(page[0].distance) is float, page
                assert page[0].distance == 0.0, page
                data_end = len(calls)
                assert len(iterator.next()) == 0
                assert len(calls) > data_end
        flags = [(rpc.collection_name, rpc.use_default_consistency, rpc.consistency_level) for rpc in calls]
        record_property("iterator_search", repr((flags, [hit.id for hit in page])))
        # The probe establishes the snapshot. The first data page supplies its own continuation.
        assert probe_end > 0
        snapshot = replies[probe_end - 1][0]
        _, token, cursor, bound = replies[data_end - 1]
        assert snapshot > 0 and token and cursor and bound == 0.0
        assert replies[len(calls) - 1][1] == token
        for index, rpc in enumerate(calls):
            _check_search_input(rpc, name, "iterator", "emb")
            params = {pair.key: pair.value for pair in rpc.search_params}
            assert params["collection_id"] == str(info["collection_id"]), params
            assert rpc.guarantee_timestamp == (0 if index < probe_end else snapshot)
            if index < data_end:
                assert not {"search_iter_id", "search_iter_cursor", "search_iter_last_bound"}.intersection(params)
            else:
                assert params.get("search_iter_id") == token and params.get("search_iter_cursor") == cursor, params
                assert params.get("search_iter_last_bound") in ("0.0", "-0.0"), params
            assert rpc.consistency_level == common_pb2.Strong
        _check_strong_rows(client, name, [{"id": 7, "emb": [1.0, 0.0]}])
        # Inspect every page before classifying the known failure. Mixed flags are a different regression.
        if all(rpc.use_default_consistency for rpc in calls):
            raise _IteratorUsesDefaultConsistency("All SearchIterator requests used the collection default")
        assert not any(rpc.use_default_consistency for rpc in calls), flags

    @pytest.mark.tags(CaseLabel.L1)
    def test_vectorless_count_scope(self, client, name, record_property):
        """TC-L1-10. Match count(*) to the exact keys and inspect the actual Query RPC."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        self._create_field_collection(client, name, schema, consistency_level="Eventually")
        partitions = {
            "first": [{"id": 0, "score": 0}, {"id": 1, "score": 1}],
            "second": [{"id": 2, "score": 1}, {"id": 3, "score": 1}, {"id": 4, "score": 0}],
        }
        for partition, rows in partitions.items():
            client.create_partition(name, partition, retry_times=0)
            _check_write(
                client.insert(name, deepcopy(rows), partition_name=partition, retry_times=0),
                "insert",
                [row["id"] for row in rows],
            )
        _load_once(client, name)
        for expr, selected, keys in [
            ("", [], [0, 1, 2, 3, 4]),
            ("score == 1", [], [1, 2, 3]),
            ("score == 1", ["first"], [1]),
            ("score == 1", ["second"], [2, 3]),
            ("score == 2", ["second"], []),
        ]:
            options = {"partition_names": selected, "consistency_level": "Strong"}
            with _check_query(client, name, expr or "id >= 0", ["id"], partitions=tuple(selected)):
                actual = client.query(name, filter=expr or "id >= 0", output_fields=["id"], **options)
            assert all(type(row["id"]) is int for row in actual), actual
            assert sorted(row["id"] for row in actual) == keys
            for timeout in (10, 30):
                with _check_query(
                    client, name, expr, ["count(*)"], partitions=tuple(selected), timeout=timeout
                ) as durations:
                    result = client.query(name, filter=expr, output_fields=["count(*)"], timeout=timeout, **options)
                _assert_count(result, len(keys))
                for duration in durations:
                    assert duration < timeout, (expr, selected, duration, timeout)
                    record_property("count_rpc", repr((expr, selected, keys, timeout, result, duration)))

    @pytest.mark.tags(CaseLabel.L1)
    def test_missing_vector_index_reload(self, client, name, record_property):
        """Distinguish a missing index from a collection with only a scalar index."""
        self._create_scalar(client, name)
        rows = [{"id": i, "score": 100 + i} for i in range(10)]
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", range(len(rows)))
        original = client.describe_collection(name)
        for indexed in (False, True):
            self._check_missing_index(client, name, rows, indexed, record_property)
            if not indexed:
                _release_and_verify(client, name)
                client.drop_collection_field(name, retry_times=0, field_name="emb")
                restored = client.describe_collection(name)
                assert restored["collection_id"] == original["collection_id"]
                assert restored["fields"] == original["fields"]
                assert _read_metadata(client.list_indexes, name) == []

    def _check_missing_index(self, client, name, rows, indexed, record_property):
        if indexed:
            idx = client.prepare_index_params()
            idx.add_index("score", index_type="INVERTED")
            _create_index_once(client, name, idx)
        _load_once(client, name)
        if indexed:
            _check_dropped_projection(client, name, "emb")
        scalar = client.describe_collection(name)
        client.add_collection_field(
            name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
        )
        added = client.describe_collection(name)
        self._check_added_vector(scalar, added, "emb", DataType.FLOAT_VECTOR, 4)
        fields = {f["name"]: f for f in added["fields"]}

        def check_schema():
            current = client.describe_collection(name)
            assert current["collection_id"] == added["collection_id"]
            types = {key: field["type"] for key, field in fields.items()}
            assert _checked_fields(current["fields"], types) == fields

        before = _read_metadata(client.list_indexes, name)
        assert before == (["score"] if indexed else [])
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded

        def check_rows():
            with _check_query(client, name, "id >= 0", ["id", "score", "emb"]):
                actual = read_rows(client, name, ["id", "score", "emb"])
            _check_ledger_rows(actual, [dict(row, emb=None) for row in rows])
            return actual

        check_rows()
        record_property("before_release", repr((name, before, _read_metadata(client.get_load_state, name))))
        _wait_for_ready(client.release_collection, name, timeout=120)
        reason = (
            "there is no vector index on field: [emb], please create index firstly"
            if indexed
            else f"index not found[collection={name}]"
        )
        error = _rejected_submission(client, name, 1100 if indexed else 700, reason)
        failed = _read_metadata(client.get_load_state, name)
        record_property("reload_denied", repr((_read_metadata(client.list_indexes, name), failed, error.code, reason)))
        assert _read_metadata(client.list_indexes, name) == before
        assert failed["state"] == LoadState.NotLoad
        check_schema()
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        _create_index_once(client, name, idx)
        _check_index_definition(client, name, "emb", "FLAT", "L2")
        _load_once(client, name)
        if indexed:
            _check_index_definition(client, name, "score", "INVERTED")
        check_schema()
        restored = check_rows()
        state = _read_metadata(client.get_load_state, name)
        indexes = _read_metadata(client.list_indexes, name)
        record_property("reload_restored", repr((indexes, state, restored)))
        assert state["state"] == LoadState.Loaded
        _check_index_names(indexes, [*before, "emb"])

    @pytest.mark.tags(CaseLabel.L2)
    def test_online_bitmap_rebuild(self, client, name, record_property):
        """
        target: query a loaded scalar collection during BITMAP create, drop and rebuild
        method: rendezvous at RPC dispatch and measure the calls after the barrier
        expected: each DDL overlaps a correct Strong read and leaves the table loaded
        """
        record_index_baseline(client, record_property)
        self._create_scalar(client, name)
        rows = [{"id": i, "score": i % 7} for i in range(INDEX_ROWS)]
        _check_write(client.insert(name, [row.copy() for row in rows], retry_times=0), "insert", range(len(rows)))
        _flush_once(client, name)
        _load_once(client, name)
        _check_total(client, name, len(rows))
        with _check_query(client, name, "id >= 0", ["id", "score"]):
            _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows)
        idx = client.prepare_index_params()
        idx.add_index("score", index_type="BITMAP")
        expected = [row for row in rows if row["score"] == 3]

        def remaining():
            left = deadline - time.monotonic()
            assert left > 0, (stage, "BITMAP deadline exceeded")
            return left

        def verify():
            with _check_query(reader, name, "score == 3", ["id", "score"]):
                actual = reader.query(
                    name,
                    filter="score == 3",
                    output_fields=["id", "score"],
                    consistency_level="Strong",
                    timeout=remaining(),
                )
            _check_ledger_rows(sorted(actual, key=lambda row: row["id"]), expected, stage)

        def measure(send, windows, kind, *, asynchronous=False):
            def timed(request, *args, **kwargs):
                if request.collection_name != name:
                    return send(request, *args, **kwargs)
                if windows is ddl and windows:
                    pytest.fail(f"{stage}: refusing to replay an ambiguous BITMAP DDL: {windows}")
                if not windows:
                    gate.wait(timeout=min(10, remaining()))
                kwargs["timeout"] = remaining()
                key = len(windows)
                # Record the attempt before submission. A transport failure can follow a committed DDL.
                windows.append(False)
                dispatch = send if asynchronous else send.future
                with rpc_pairs.observe(kind, key, dispatch, request, *args, **kwargs) as call:
                    if windows is reads:

                        def response(*_args, **_kwargs):
                            return call.result()

                        result = _send_concurrent_query(response, request, *args, **kwargs)
                    else:
                        result = call.result()
                status = getattr(result, "status", result)
                windows[key] = not getattr(status, "code", 0) and not getattr(status, "error_code", 0)
                return call if asynchronous else result

            return timed

        def bind(stub):
            patches.setattr(stub, "Query", measure(stub.Query, reads, "read"))
            if indexed:
                patches.setattr(
                    stub.CreateIndex, "future", measure(stub.CreateIndex.future, ddl, "ddl", asynchronous=True)
                )
            else:
                patches.setattr(stub, "DropIndex", measure(stub.DropIndex, ddl, "ddl"))

        def stage_reader():
            return _bounded_reader(
                client,
                name,
                deadline,
                "query",
                "get_load_state",
                "get_loading_progress",
                "describe_index",
                "list_indexes",
            )

        stage = "baseline"
        deadline = time.monotonic() + 120
        reader = stage_reader()
        verify()
        assert reader.list_indexes(name, timeout=remaining()) == []
        with ThreadPoolExecutor(max_workers=1) as pool:
            for stage in ("create", "drop", "rebuild"):
                deadline = time.monotonic() + 120
                reader = stage_reader()
                indexed = stage != "drop"
                reads, ddl = [], []
                gate = Barrier(2)
                rpc_pairs = _OutstandingRpcPairs()
                with pytest.MonkeyPatch.context() as patches:
                    _watch_stubs(client._get_connection(), patches, bind)
                    if indexed:
                        job = pool.submit(client.create_index, name, idx, timeout=remaining(), sync=False)
                    else:
                        job = pool.submit(client.drop_index, name, index_name="score", timeout=remaining())
                    try:
                        while not job.done():
                            verify()
                            state = reader.get_load_state(name, timeout=remaining())["state"]
                            assert state in (LoadState.Loaded, LoadState.Loading), (stage, state)
                    except BaseException as exc:
                        gate.abort()
                        _worker_results([job], timeout=max(0, deadline - time.monotonic()), error=exc)
                    finally:
                        gate.abort()
                        # Keep the replay guard installed until the DDL worker exits, even if the read fails.
                        wait([job])
                    # The worker is joined. Surface its failure before checking the stage deadline.
                    job.result()
                    remaining()
                record_property("bitmap_rpc_overlap", repr((stage, ddl, reads, rpc_pairs.pairs)))
                assert ddl == [True], (stage, ddl)
                assert any(ok and rpc_pairs.overlapped(("read", i), ("ddl", 0)) for i, ok in enumerate(reads)), (
                    stage,
                    "missed RPC overlap",
                    ddl,
                    reads,
                )
                while True:
                    verify()
                    state = reader.get_load_state(name, timeout=remaining())["state"]
                    assert state in (LoadState.Loaded, LoadState.Loading), (stage, state)
                    if indexed:
                        info = reader.describe_index(name, "score", timeout=remaining())
                        assert info and info["field_name"] == info["index_name"] == "score", info
                        assert info["index_type"] == "BITMAP" and info["state"] in {"Finished", "InProgress"}, info
                        assert all(
                            type(info[key]) is int for key in ("pending_index_rows", "indexed_rows", "total_rows")
                        ), info
                        if (
                            info["state"] != "Finished"
                            or info["pending_index_rows"] != 0
                            or info["indexed_rows"] != len(rows)
                            or info["total_rows"] != len(rows)
                        ):
                            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                            continue
                    if state == LoadState.Loaded:
                        break
                    time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                assert reader.list_indexes(name, timeout=remaining()) == (["score"] if indexed else [])
                # The last in-flight read can finish before the new index becomes visible.
                verify()

    @staticmethod
    def _check_transition_indexes(client, name, expected):
        """Check all surviving indexes, including those unrelated to the DDL operation."""
        _check_index_names(_read_metadata(client.list_indexes, name), expected)
        for field, kind in expected.items():
            _check_index_definition(client, name, field, kind, "L2" if field == "emb" else None)

    @pytest.mark.tags(CaseLabel.L2)
    def test_vector_index_replacement(self, client, name, record_property):
        """Check that rejected online drop preserves search, then replace the index while released."""
        record_index_baseline(client, record_property)
        self._create_scalar(client, name)
        client.add_collection_field(
            name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=2, nullable=True
        )
        rows = [{"id": i, "score": 100_000 + i, "emb": [float(i), 0.0]} for i in range(INDEX_ROWS)]
        initial = client.describe_collection(name)
        _checked_fields(
            initial["fields"], {"id": DataType.INT64, "score": DataType.INT64, "emb": DataType.FLOAT_VECTOR}
        )
        _check_write(client.insert(name, deepcopy(rows), retry_times=0), "insert", range(len(rows)))
        _flush_once(client, name)

        def verify():
            current = client.describe_collection(name)
            assert current["collection_id"] == initial["collection_id"] and current["fields"] == initial["fields"]
            _check_total(client, name, len(rows))
            for start in range(0, len(rows), 4096):
                end = min(start + 4096, len(rows))
                actual = read_rows(
                    client, name, ["id", "score", "emb"], f"id >= {start} and id < {end}", strict_float32=True
                )
                _check_ledger_rows(actual, rows[start:end])
            [hits] = client.search(name, data=[[7.25, 0.0]], anns_field="emb", limit=3, consistency_level="Strong")
            assert all(type(hit["id"]) is int and type(hit["distance"]) is float for hit in hits), hits
            assert [hit["id"] for hit in hits] == [7, 8, 6], hits
            assert [hit["distance"] for hit in hits] == [0.0625, 0.5625, 1.5625], hits

        for kind in ("FLAT", "IVF_FLAT"):
            idx = client.prepare_index_params()
            idx.add_index("emb", index_type=kind, metric_type="L2", params={"nlist": 1} if kind == "IVF_FLAT" else {})
            _create_index_once(client, name, idx)
            info = _wait_for_index_rows(client, name, "emb", len(rows), timeout=120)
            if kind == "IVF_FLAT":
                assert info["nlist"] == "1", info
            assert info["field_name"] == "emb" and info["index_type"] == kind and info["metric_type"] == "L2", info
            _load_once(client, name)
            self._check_transition_indexes(client, name, {"emb": kind})
            assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
            verify()
            if kind == "FLAT":
                _check_drop_rejection(client, name, "emb", collection_id=initial["collection_id"])
                assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
                self._check_transition_indexes(client, name, {"emb": kind})
                verify()
                _release_and_verify(client, name)
                client.drop_index(name, index_name="emb", retry_times=0)
                assert _read_metadata(client.list_indexes, name) == []

    @pytest.mark.tags(CaseLabel.L1)
    def test_scalar_ddl_across_vector_transition(self, client, name, record_property):
        """Rebuild INVERTED and add/drop a scalar field before and after adding a vector."""
        self._create_scalar(client, name)
        identity = client.describe_collection(name)["collection_id"]
        assert type(identity) is int and identity > 0, identity
        rows = [{"id": pk, "score": pk % 7} for pk in range(transition_rows(record_property))]
        _check_write(client.insert(name, [row.copy() for row in rows], retry_times=0), "insert", range(len(rows)))
        _flush_once(client, name)
        _load_once(client, name)
        for converted in (False, True):
            self._check_scalar_ddl(client, name, identity, rows, converted, record_property)
            if not converted:
                client.drop_index(name, index_name="score", retry_times=0)
                self._check_transition_indexes(client, name, {})
                self._wait_scalar_ddl_loaded(client, name, "drop before vector add")
                assert client.describe_collection(name)["collection_id"] == identity

    @staticmethod
    def _wait_scalar_ddl_loaded(client, name, stage):
        deadline = time.monotonic() + 60
        reader = _bounded_reader(client, name, deadline, "get_load_state", "get_loading_progress")
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (name, stage, "load wait timed out")
            state = reader.get_load_state(name, timeout=remaining)["state"]
            assert time.monotonic() < deadline, (name, stage, state, "load wait timed out")
            if state == LoadState.Loaded:
                break
            assert state == LoadState.Loading, (name, stage, state)
            time.sleep(min(0.2, max(0, deadline - time.monotonic())))

    def _check_scalar_ddl(self, client, name, identity, rows, converted, record_property):
        if converted:
            client.add_collection_field(
                name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
            )
            vector = client.prepare_index_params()
            vector.add_index("emb", index_type="FLAT", metric_type="L2")
            _create_index_once(client, name, vector)
            _wait_for_index_ready(client, name, "emb", timeout=180)
        client.add_collection_field(name, retry_times=0, field_name="note", data_type=DataType.INT64, nullable=True)
        types = {"id": DataType.INT64, "score": DataType.INT64}
        if converted:
            types["emb"] = DataType.FLOAT_VECTOR
        expected = [dict(row, note=None) for row in rows if row["score"] == 3]
        expected_indexes = {"emb": "FLAT"} if converted else {}
        for stage in ("create", "drop", "rebuild"):
            current = client.describe_collection(name)
            assert current["collection_id"] == identity
            fields = _checked_fields(current["fields"], {**types, "note": DataType.INT64})
            assert fields["note"]["nullable"] is True, fields
            if stage == "drop":
                client.drop_index(name, index_name="score", retry_times=0)
                del expected_indexes["score"]
            else:
                scalar = client.prepare_index_params()
                scalar.add_index("score", index_type="INVERTED")
                _create_index_once(client, name, scalar)
                _wait_for_index_ready(client, name, "score", timeout=180)
                self._check_sealed_index(client, name, "score", len(rows))
                expected_indexes["score"] = "INVERTED"
            self._check_transition_indexes(client, name, expected_indexes)
            self._wait_scalar_ddl_loaded(client, name, stage)
            with _check_query(client, name, "score == 3", ["id", "score", "note"]):
                _check_ledger_rows(read_rows(client, name, ["id", "score", "note"], "score == 3"), expected, stage)
        client.drop_collection_field(name, retry_times=0, field_name="note")
        _check_dropped_projection(client, name, "note")
        self._check_transition_indexes(client, name, expected_indexes)
        final = client.describe_collection(name)
        assert final["collection_id"] == identity
        _checked_fields(final["fields"], types)
        record_property(
            "vectorless_index", f"VECTORLESS_INDEX collectionID={identity} indexID=0 rows={len(rows)} builds=2"
        )
        with _check_query(client, name, "id >= 0", ["id", "score"]):
            _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows)
        if converted:
            with _check_query(client, name, "id >= 0", ["id", "emb"]):
                _check_ledger_rows(read_rows(client, name, ["id", "emb"]), [{"id": r["id"], "emb": None} for r in rows])

    def _check_orm_and_create_scalar(self, client, sdk_name, record_property):
        """C02. ORM refuses locally while the equivalent MilvusClient schema is accepted."""
        orm_name = cf.gen_collection_name_by_testcase_name()
        assert sdk_name != orm_name

        owner = uuid4().hex

        def scalar_schema():
            schema = client.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("score", DataType.INT32)
            return schema

        schema, sdk_schema = scalar_schema(), scalar_schema()
        assert schema.to_dict() == sdk_schema.to_dict()
        record_property("orm_schema", json.dumps(schema.to_dict(), default=str))
        record_property("sdk_schema", json.dumps(sdk_schema.to_dict(), default=str))
        record_property("sdk_version", pymilvus.__version__)
        server = _bounded_server_version(client)
        record_property("server_version", server)
        check_versions(server)
        digest = evidence_setting("VECTORLESS_SERVER_IMAGE_DIGEST")
        if digest is not None:
            assert re.fullmatch(r"(?:[^@]+@)?sha256:[0-9a-f]{64}", digest)
            record_property("declared_image_digest", digest)
        management = evidence_setting("MILVUS_MANAGEMENT_URI")
        if management:
            flag = "common.enableCollectionWithoutVector"
            entry = _config_entry(management, flag)
            assert _config_bool(entry.get("value")), entry
            assert isinstance(entry.get("source"), str) and entry["source"].strip(), entry
            record_property(flag, repr(entry))
        alias = cf.gen_unique_str("vectorless_orm")
        uri, token = self._connection_params()
        database = client._generate_call_context().get_db_name() or "default"
        _credential_call(connections.connect, alias=alias, uri=uri, token=token, db_name=database)
        try:
            assert not _cleanup_has_collection(client, orm_name) and not _cleanup_has_collection(client, sdk_name)
            handler = connections._fetch_handler(alias)
            with patch.object(
                handler, "create_collection", side_effect=AssertionError("Unexpected ORM CreateCollection")
            ) as create:
                with pytest.raises(SchemaNotReadyException, match=r"No vector field is found\.") as refusal:
                    Collection(orm_name, schema=schema, using=alias)
                assert refusal.traceback[-1].name == "check_schema"
                record_property("orm_exception", str(refusal.value))
                record_property("orm_stack", "".join(traceback.format_tb(refusal.value.__traceback__)))
                record_property("orm_create_calls", json.dumps([call[0] for call in create.mock_calls]))
                assert not create.mock_calls, create.mock_calls
            assert not _cleanup_has_collection(client, orm_name)
            with _capture_create(client, database, sdk_name, single_attempt=True) as (requests_seen, replies):
                result = self._create_owned(
                    client, sdk_name, sdk_schema, self._field_target, consistency_level="Strong"
                )
            record_property("sdk_create_calls", json.dumps(requests_seen))
            assert requests_seen == [sdk_name], requests_seen
            record_property("orm_create_rpc_count", 0)
            record_property("sdk_create_rpc_count", len(requests_seen))
            record_property("sdk_create_result", str(result))
            status = replies[0].result()
            record_property(
                "sdk_create_status",
                json.dumps({"code": status.code, "has_reason": bool(status.reason), "error_code": status.error_code}),
            )
            assert status.code == 0, status.code
            description = client.describe_collection(sdk_name)
            record_property("sdk_describe", json.dumps(description, default=str))
            fields = description["fields"]
            assert len(fields) == 2, fields
            assert {f["name"]: f["type"] for f in fields} == {"id": DataType.INT64, "score": DataType.INT32}
            assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]
        finally:
            connections.disconnect(alias)

    @pytest.mark.tags(CaseLabel.L1)
    def test_online_vector_mutation_ledger(self, client, name, record_property):
        """Check ORM rejection, then track online mutations on the SDK control collection."""
        self._check_orm_and_create_scalar(client, name, record_property)
        _load_once(client, name, replica_number=1)
        assert len(client.describe_replica(name)) == 1

        def snapshot(stage):
            schema = client.describe_collection(name)
            state = _read_metadata(client.get_load_state, name)
            indexes = [
                _read_metadata(client.describe_index, name, index)
                for index in _read_metadata(client.list_indexes, name)
            ]
            record_property("mutation_stage", repr((time.time_ns(), stage, schema, state, indexes)))
            assert state["state"] == LoadState.Loaded
            types = {"id": DataType.INT64, "score": DataType.INT32}
            if stage in ("unindexed", "searchable"):
                types["emb"] = DataType.FLOAT_VECTOR
                [emb] = [field for field in schema["fields"] if field["name"] == "emb"]
                assert emb["nullable"] is True and type(emb["params"]["dim"]) is int and emb["params"]["dim"] == 4
            _checked_fields(schema["fields"], types)
            if stage == "searchable":
                [index] = indexes
                assert index["field_name"] == "emb" and index["state"] == "Finished"
                assert index["index_type"] == "FLAT" and index["metric_type"] == "L2"
            else:
                assert indexes == []

        def mutate(operation, **payload):
            trace = uuid4().hex
            response = operation(name, client_request_id=trace, retry_times=0, **deepcopy(payload))
            record_property("mutation_ack", repr((time.time_ns(), trace, operation.__name__, payload, response)))
            return response

        def search(limit=1, *, timeout=10, reader=None):
            trace = uuid4().hex
            record_property("mutation_probe", repr((time.time_ns(), trace, name, "emb", probe, limit)))
            try:
                if reader is None:
                    reader = _bounded_reader(client, name, time.monotonic() + timeout, "search")
                result = reader.search(
                    name,
                    data=[probe.copy()],
                    anns_field="emb",
                    limit=limit,
                    consistency_level="Strong",
                    timeout=timeout,
                    client_request_id=trace,
                )
            except MilvusException as failure:
                record_property("mutation_rejection", repr((trace, _rpc_diagnostic(failure))))
                raise
            record_property("mutation_hits", repr((trace, result)))
            return result

        snapshot("scalar")
        rows = [{"id": i, "score": 10_000 + i} for i in range(1000)]
        _check_write(mutate(client.insert, data=rows[:800]), "insert", range(800))
        _check_total(client, name, 800)
        _flush_once(client, name)
        _wait_for_sealed_ids(client, name, 800)
        _check_write(mutate(client.insert, data=rows[800:]), "insert", range(800, 1000))
        _check_total(client, name, len(rows))
        _check_ledger_rows(read_rows(client, name, ["id", "score"]), rows)
        with _check_query(client, name, "id >= 0", ["id"], ignore_growing=True):
            sealed = client.query(
                name, filter="id >= 0", output_fields=["id"], ignore_growing=True, consistency_level="Strong"
            )
        assert all(type(row["id"]) is int for row in sealed)
        assert sorted(row["id"] for row in sealed) == list(range(800))
        client.add_collection_field(
            name, retry_times=0, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True
        )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        assert _read_metadata(client.list_indexes, name) == []
        snapshot("unindexed")
        fields = ["id", "score", "emb"]
        expected = [dict(row, emb=None) for row in rows]
        _check_ledger_rows(read_rows(client, name, fields), expected)
        probe = [1.25, 0.0, 0.0, 0.0]
        reader = _bounded_reader(client, name, time.monotonic() + 10, "search")
        with _rejected_search(
            reader, reader._get_connection(), name, "vector", "emb", vector=tuple(probe), unindexed=True, strong=True
        ) as error:
            search(reader=reader)

        record_property("pre_index_rejection", repr(_rpc_diagnostic(error.value)))
        expected.append({"id": 1000, "score": 11_000, "emb": [1.0, 0.0, 0.0, 0.0]})
        _check_write(mutate(client.insert, data=expected[-1:]), "insert", [1000])
        _check_total(client, name, len(expected))
        expected[999]["score"] = 1999
        _check_write(mutate(client.upsert, data=expected[999:1000]), "upsert", [999])
        _check_total(client, name, len(expected))
        _check_delete(mutate(client.delete, ids=list(range(200))), 200)
        remaining = expected[200:]
        _check_total(client, name, len(remaining))
        _check_concurrent_reads(client, name, fields, [0, 199, 200, 799, 800, 999, 1000], remaining, record_property)
        record_property("pre_index_ledger", repr({"rows": len(remaining), "schema": client.describe_collection(name)}))
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        started = time.monotonic()
        _create_index_once(client, name, idx)
        deadline = time.monotonic() + 120
        while True:
            try:
                remaining_seconds = deadline - time.monotonic()
                assert remaining_seconds > 0, "Search exceeded the 120-second readiness window"
                hits = search(timeout=min(10, remaining_seconds))
                break
            except MilvusException as exc:
                if not _emb_index_not_loaded(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(min(1, max(0, deadline - time.monotonic())))
        assert time.monotonic() <= deadline, "Search exceeded the 120-second readiness window"
        record_property("first_search_seconds", time.monotonic() - started)
        snapshot("searchable")

        def check_hits(result, ids, distances):
            assert len(result) == 1, result
            assert all(type(hit["id"]) is int and type(hit["distance"]) is float for hit in result[0]), result
            assert [hit["id"] for hit in result[0]] == ids
            assert [hit["distance"] for hit in result[0]] == distances

        check_hits(hits, [1000], [0.0625])
        _check_ledger_rows(read_rows(client, name, fields, strict_float32=True), remaining)
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        searchable = {"id": 1001, "score": 11_001, "emb": [2.0, 0.0, 0.0, 0.0]}
        _check_write(mutate(client.insert, data=[searchable]), "insert", [1001])
        check_hits(search(limit=2), [1000, 1001], [0.0625, 0.5625])
        probe = [1.75, 0.0, 0.0, 0.0]
        check_hits(search(limit=2), [1001, 1000], [0.0625, 0.5625])
        remaining.append(searchable)
        _check_total(client, name, len(remaining))
        _check_ledger_rows(read_rows(client, name, fields, strict_float32=True), remaining)
        client.drop_collection_field(name, retry_times=0, field_name="emb")
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        assert _read_metadata(client.list_indexes, name) == []
        snapshot("dropped")
        final_row = {"id": 1002, "score": 11_002}
        _check_write(mutate(client.insert, data=[final_row]), "insert", [1002])
        _check_total(client, name, len(remaining) + 1)
        scalar = [{"id": row["id"], "score": row["score"]} for row in remaining]
        _check_ledger_rows(read_rows(client, name, ["id", "score"]), scalar + [final_row])
        _check_dropped_projection(client, name, "emb")
        with _rejected_search(client, client._get_connection(), name, "vector", vector=tuple(probe)):
            client.search(name, data=[probe.copy()], limit=1)

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_scalar_default(self, client, name, record_property):
        """Distinguish omitted fields, explicit NULL and ordinary values on insert and full upsert."""
        schema = client.create_schema(description=uuid4().hex, auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT64, nullable=True, default_value=42)
        actual = (_bounded_server_version(client), pymilvus.__version__)
        record_property("explicit_null_versions", repr(actual))
        check_versions(actual[0])
        self._create_field_collection(client, name, schema, consistency_level="Strong")
        _load_once(client, name)
        expected = []
        # On new keys both omission and explicit NULL use the configured default.
        expected_scores = (42, 42, 7)
        for offset, write in [(0, client.insert), (3, client.upsert)]:
            for i, payload in enumerate([{}, {"score": None}, {"score": 7}]):
                row = {"id": offset + i, **payload}
                record_property("default_request", repr((write.__name__, row)))
                response = write(name, [row], retry_times=0)
                record_property("default_response", repr(response))
                _check_write(response, "insert" if offset == 0 else "upsert", [offset + i])
                expected.append({"id": offset + i, "score": expected_scores[i]})
                actual_rows = read_rows(client, name, ["id", "score"])
                record_property("default_read", repr((write.__name__, offset + i, actual_rows)))
                _check_ledger_rows(actual_rows, expected)
                _check_total(client, name, len(expected))

        # Reuse an existing PK and reset it to 7 before each default-value probe.
        for payload, score in [({}, 42), ({"score": 7}, 7), ({"score": None}, 42), ({"score": 19}, 19)]:
            _check_write(client.upsert(name, [{"id": 2, **payload}], retry_times=0), "upsert", [2])
            expected[2]["score"] = score
            _check_ledger_rows(read_rows(client, name, ["id", "score"]), expected)
            _check_total(client, name, len(expected))


class TestVectorlessDiagnostics(VectorlessTestBase):
    """Check schema changes against cached and concurrent writes."""

    @pytest.mark.parametrize(
        "phase",
        [
            pytest.param("sequential", marks=pytest.mark.tags(CaseLabel.L2)),
        ],
    )
    def test_full_upsert_with_old_schema_during_vector_drop(
        self, vectorless_schema_transition_checkpoint, record_property, phase, owned_collections
    ):
        """
        target: full upsert using a cached schema before, during and after dropping a vector
        method: use a dedicated writer and check sequential writes before and after dropping the vector
        expected: accepted rows survive, stale attempts return 109 and refresh against the current schema
        """
        checkpoint = vectorless_schema_transition_checkpoint
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(description=uuid4().hex, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2, nullable=True)
        indexes = client.prepare_index_params()
        indexes.add_index("emb", index_type="FLAT", metric_type="L2")
        self._create_for_test(
            client,
            name,
            owned=owned_collections,
            schema=schema,
            index_params=indexes,
            consistency_level="Strong",
        )
        assert _read_metadata(client.get_load_state, name)["state"] == LoadState.Loaded
        seed = {"id": 1, "score": 101, "emb": [1.0, 0.0]}
        inserted = client.insert(name, [deepcopy(seed)], retry_times=0)
        _check_write(inserted, "insert", [1])
        assert phase == "sequential"
        phases = ("stable", "after_drop")
        for stage in phases:
            if stage == "after_drop":
                # Restore the non-null seed so a rejected write must leave the original value intact.
                ack = client.upsert(name, [deepcopy(seed)], retry_times=0)
                _check_write(ack, "upsert", [1])
                _check_total(client, name, 1)
            self._check_old_schema_upsert(client, name, stage, checkpoint, seed, record_property)

    def _check_old_schema_upsert(self, client, name, phase, checkpoint, seed, record_property):
        database = client._generate_call_context().get_db_name() or "default"
        before = _read_metadata(client.describe_collection, name)
        expected = {f["name"]: f for f in before["fields"]}
        assert len(before["fields"]) == len({f["field_id"] for f in expected.values()}) == 3
        assert expected["id"]["type"] == DataType.INT64 and expected["id"]["is_primary"] is True
        assert expected["score"]["type"] == DataType.INT32
        vector = expected["emb"]
        assert vector["type"] == DataType.FLOAT_VECTOR and vector["params"]["dim"] == 2
        assert vector["nullable"] is True
        if phase == "after_drop":
            del expected["emb"]

        def verify_schema(reader):
            current = _read_metadata(reader.describe_collection, name)
            assert current["collection_id"] == before["collection_id"]
            assert len(current["fields"]) == len(expected)
            assert {f["name"]: f for f in current["fields"]} == expected
            return current

        def check_rows(reader, expected):
            fields = list(expected)
            with _check_query(reader, name, "id >= 0", fields.copy()):
                actual = read_rows(reader, name, fields, strict_float32="emb" in fields)
            _check_ledger_rows(actual, [expected])

        check_rows(client, seed)
        outcome = checkpoint.run_full_upsert(
            client=client,
            collection=name,
            database=database,
            phase=phase,
            dropped_field="emb",
            row={"id": 1, "score": 7},
        )
        record_property("upsert_wire", repr((phase, outcome)))
        assert outcome["sdk_filled_null"], outcome
        assert outcome["sdk_filled_null"] is True and type(outcome["first_code"]) is int, outcome
        current = verify_schema(client)
        _check_total(client, name, 1)
        if phase == "after_drop":
            # Drop completed before dispatch. Only an overlapping write can still use the old schema.
            assert 0 < outcome["sent_version"] == before["update_timestamp"] < current["update_timestamp"], outcome
        allowed_codes = {"stable": {0}, "after_drop": {109}}
        assert outcome["first_code"] in allowed_codes[phase], outcome
        # Read before any fresh retry to detect partial application of a rejected write.
        check_rows(client, {"id": 1, "score": 7 if outcome["first_code"] == 0 else seed["score"]})
        if phase == "stable":
            check_rows(client, {"id": 1, "score": 7, "emb": None})
        if outcome["first_code"] == 109:
            with (
                closing(self._client(dedicated=True)) as fresh,
                checkpoint.single_upsert(fresh, name, "Recovery", current["update_timestamp"], database=database),
            ):
                if phase == "after_drop":
                    verify_schema(fresh)
                ack = fresh.upsert(name, [{"id": 1, "score": 7}], timeout=20)
                if phase == "after_drop":
                    _check_write(ack, "upsert", [1])
                    _check_total(fresh, name, 1)
                    check_rows(fresh, {"id": 1, "score": 7})
            record_property("upsert_recovery", repr((phase, ack)))
            check_rows(client, {"id": 1, "score": 7})

    @staticmethod
    def _churn_missing_vector(reason, vectors):
        match = re.fullmatch(
            r"fieldName (emb_[0-9]+) not exist in collection schema, fieldType FloatVector, fieldId 0: invalid parameter",
            reason,
        )
        return match[1] if match and match[1] in vectors else None

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.flaky(reruns=0)
    def test_full_upsert_during_vector_schema_churn(self, monkeypatch, record_property, owned_collections):
        """
        target: reproduce concurrent schema churn during full upsert (Milvus #56391)
        method: alternate vector DDL while a writer updates scalar rows
        expected: acknowledged writes survive schema changes without data loss
        """
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, owned=owned_collections, num_shards=2)
        for start in range(0, 10000, 1000):
            batch = [{"id": i, "score": 100_000 + i, "tag": "baseline"} for i in range(start, start + 1000)]
            _check_write(client.insert(name, batch, retry_times=0), "insert", range(start, start + 1000))
            _flush_once(client, name)
        _load_once(client, name)
        client.add_collection_field(
            name, retry_times=0, field_name="emb_0", data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True
        )
        initial = client.describe_collection(name)
        original = _checked_fields(
            initial["fields"],
            {"id": DataType.INT64, "score": DataType.INT32, "tag": DataType.VARCHAR, "emb_0": DataType.FLOAT_VECTOR},
        )
        assert len({f["field_id"] for f in original.values()}) == 4
        rounds = 12
        stop = Event()

        handler = client._get_connection()
        database = client._generate_call_context().get_db_name() or "default"
        writes, changes = [], []
        drops, rejected = {}, []
        ddl_attempt = thread_local()
        attempts = []
        trace = None
        expected_row = None
        vectors_by_version = {initial["update_timestamp"]: {"emb_0"}}
        last_version = None

        rpc_pairs = _OutstandingRpcPairs()

        def submit(kind, key, send, request, *args, **kwargs):
            with rpc_pairs.observe(kind, key, send.future, request, *args, **kwargs) as call:
                return call.result()

        def overlapped(write, ddl):
            return rpc_pairs.overlapped(("write", write), ("ddl", ddl))

        def bind(stub):
            send = stub.Upsert

            def upsert_rpc(request, *args, **kwargs):
                nonlocal last_version
                assert request.collection_name == name
                traces = [v for k, v in kwargs["metadata"] if k in ("client-request-id", "client_request_id")]
                assert traces == [trace], traces
                fields = _check_scalar_write_request(request, expected_row)
                last_version = request.schema_timestamp
                assert last_version > 0
                vectors = fields.keys() - expected_row.keys()
                for key in vectors:
                    assert fields[key].type == DataType.FLOAT_VECTOR and fields[key].vectors.dim == 8, key
                # Intermediate schemas can contain zero or two vectors while DDLs race.
                known = vectors_by_version.setdefault(last_version, vectors)
                assert known == vectors, (last_version, known, vectors)
                # Only an explicit schema rejection permits a second send of the same write.
                if attempts and attempts != [109]:
                    pytest.fail(f"Unexpected Upsert replay for {trace}: {attempts}")
                attempts.append(None)
                attempt = (trace, len(attempts))
                response = submit("write", attempt, send, request, *args, **kwargs)
                attempts[-1] = response.status.code or response.status.error_code
                _check_single_mutation_response(response, trace)
                if response.status.code == 1100:
                    field = self._churn_missing_vector(response.status.reason, vectors)
                    assert field is not None, response
                    rejected.append((trace, field, attempt))
                writes.append((attempt, trace, attempts[-1]))
                return response

            def timed_ddl(method, rpc):
                def call(request, *args, **kwargs):
                    if ddl_attempt.add:
                        _check_field_add_request(request, name, ddl_attempt.field, DataType.FLOAT_VECTOR, 8)
                    else:
                        assert method == "AlterCollectionSchema" and request.collection_name == name
                        assert request.action.drop_request.field_name == ddl_attempt.field, request
                    key = (method, ddl_attempt.add, ddl_attempt.field)

                    def dispatch(request, *args, **kwargs):
                        return submit("ddl", key, rpc, request, *args, **kwargs)

                    result = _send_schema_ddl(
                        ddl_attempt.calls,
                        rpc,
                        request,
                        *args,
                        database=database,
                        deadline=ddl_attempt.deadline,
                        submit=dispatch,
                        **kwargs,
                    )
                    status = getattr(result, "alter_status", result)
                    if not status.code and not status.error_code:
                        changes.append(key)
                        if not ddl_attempt.add:
                            drops[ddl_attempt.field] = key
                    return result

                return call

            monkeypatch.setattr(stub, "Upsert", upsert_rpc)
            for method in ("AlterCollectionSchema", "AddCollectionField"):
                monkeypatch.setattr(stub, method, timed_ddl(method, getattr(stub, method)))

        _watch_stubs(handler, monkeypatch, bind)

        def upsert(row):
            nonlocal trace, expected_row
            expected_row = row
            trace = uuid4().hex
            attempts.clear()
            try:
                ack = _timed_write(client, "upsert", name, [row.copy()], timeout=20, client_request_id=trace)
            except MilvusException as error:
                assert attempts and attempts[-1] == error.code, (trace, attempts, error)
                raise
            assert attempts and attempts[-1] == 0, (trace, attempts)
            _check_write(ack, "upsert", [20000])

        def check_rows(expr, expected):
            # Keep the verification read within the writer join budget after a 20s Upsert.
            reader = _bounded_reader(client, name, time.monotonic() + 10, "query")
            with _check_query(reader, name, expr, ["id", "score", "tag"]):
                actual = read_rows(reader, name, ["id", "score", "tag"], expr)
            _check_ledger_rows(actual, expected, expr)

        def write():
            successful = 0
            conflicts = 0
            while not stop.is_set():
                attempted = {"id": 20000, "score": successful + 1, "tag": "during"}
                try:
                    upsert(attempted)
                except MilvusException as error:
                    if error.code == 1100:
                        assert rejected and rejected[-1][0] == trace, error
                    else:
                        assert error.code == 109, error
                    check_rows(
                        "id == 20000", [{"id": 20000, "score": successful, "tag": "during" if successful else "stable"}]
                    )
                    conflicts += 1
                else:
                    successful += 1
                    check_rows("id == 20000", [attempted])
            return successful, conflicts

        def change(add, field, barrier):
            ddl_attempt.add = add
            ddl_attempt.field = field
            ddl_attempt.calls = []
            barrier.wait(timeout=10)
            if stop.is_set():
                return
            ddl_attempt.deadline = time.monotonic() + 30
            if add:
                client.add_collection_field(
                    name, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True, timeout=30
                )
            else:
                client.drop_collection_field(name, field_name=field, timeout=30)

        stable_row = {"id": 20000, "score": 0, "tag": "stable"}
        upsert(stable_row)
        assert last_version == initial["update_timestamp"]
        check_rows("id == 20000", [stable_row])
        writes.clear()

        with ThreadPoolExecutor(max_workers=3) as pool:
            writer = pool.submit(write)

            def check_writer():
                # Decide once for both DDL workers before the barrier releases either one.
                if writer.done():
                    stop.set()

            try:
                for i in range(rounds):
                    # Surface the writer failure at the join below before starting another DDL pair.
                    if writer.done():
                        break
                    barrier = Barrier(2, action=check_writer)
                    added = None
                    try:
                        added = pool.submit(change, True, f"emb_{i + 1}", barrier)
                        dropped = pool.submit(change, False, f"emb_{i}", barrier)
                    except BaseException as exc:
                        stop.set()
                        barrier.abort()
                        if added is not None:
                            _worker_results([added], timeout=45, error=exc)
                        raise
                    _worker_results([added, dropped], timeout=45)
            except BaseException as exc:
                stop.set()
                _worker_results([writer], timeout=30, error=exc)
            finally:
                stop.set()
            [(successful, conflicts)] = _worker_results([writer], timeout=30)
        record_property("upsert_rpc_counts", repr({"success": successful, "conflicts": conflicts, "rpcs": len(writes)}))
        assert len({request_id for _, request_id, _ in writes}) == successful + conflicts
        assert len(changes) == 2 * rounds, changes
        assert successful == sum(code == 0 for _, _, code in writes), (successful, conflicts)
        assert any(overlapped(write, ddl) for write, _, code in writes if code == 0 for ddl in changes), (
            "Unexercised: no acknowledged Upsert RPC overlapped a successful DDL RPC"
        )
        final = client.describe_collection(name)
        assert final["collection_id"] == initial["collection_id"]
        fields = {f["name"]: f for f in final["fields"]}
        assert len(final["fields"]) == len(fields) == 4
        for key in ("id", "score", "tag"):
            assert fields[key] == original[key]
        final_version = final["update_timestamp"]
        final_vectors = {f"emb_{rounds}"}
        assert vectors_by_version.setdefault(final_version, final_vectors) == final_vectors
        vector = fields[f"emb_{rounds}"]
        assert vector["field_id"] > max(f["field_id"] for f in original.values())
        assert vector["type"] == DataType.FLOAT_VECTOR and vector["nullable"] is True
        assert vector["params"]["dim"] == 8
        # Cover the entire key space, including unexpected writes between the baseline and the probe.
        check_rows("id >= 10000", [{"id": 20000, "score": successful, "tag": "during"}])
        baseline = [{"id": i, "score": 100_000 + i, "tag": "baseline"} for i in range(10000)]
        check_rows("id < 10000", baseline)
        _check_total(client, name, 10001)
        upsert({"id": 20000, "score": -1, "tag": "fresh"})
        assert last_version == final_version
        check_rows("id >= 10000", [{"id": 20000, "score": -1, "tag": "fresh"}])
        check_rows("id < 10000", baseline)
        _check_total(client, name, 10001)

        # The race is optional. Only classify the exact failure after all readback and recovery checks.
        for _, field, write in rejected:
            assert overlapped(write, drops[field]), (field, write)
        if rejected:
            pytest.xfail("Milvus #56391: Upsert rejected a nullable vector during its concurrent drop")


@pytest.fixture
def vectorless_schema_transition_checkpoint(monkeypatch):
    """Allow one wire attempt per original or recovery Upsert."""

    # PyMilvus wraps ordinary exceptions and may retry a schema mismatch. Stop after the first wire response.
    class FirstResponse(BaseException):
        pass

    class Checkpoint:
        @contextmanager
        def single_upsert(
            self, client, collection, stage, schema_timestamp, *, database, before_send=None, on_response=None
        ):
            assert (client._generate_call_context().get_db_name() or "default") == database
            handler = client._get_connection()
            upsert = handler.upsert_rows.__wrapped__
            seen = {"attempts": 0}

            def submit(*args, timeout, **kwargs):
                # Start at the actual Upsert, excluding checkpoint setup and the recovery preflight.
                deadline = time.monotonic() + timeout
                assert (kwargs["context"].get_db_name() or "default") == database
                writer = _bounded_handler(
                    handler, collection, deadline, "describe_collection", retry_until_deadline=True
                )
                writer._prepare_row_upsert_request = partial(
                    prepare_once, writer, writer._prepare_row_upsert_request, deadline
                )
                return upsert(writer, *args, timeout=timeout, **kwargs)

            def prepare_once(writer, prepare, deadline, *args, **kwargs):
                if seen["attempts"]:
                    pytest.fail(f"Unexpected {stage} Upsert retry")
                message = prepare(*args, **kwargs)
                assert message.collection_name == collection
                if before_send:
                    before_send(message, deadline)
                # Schema lookup and DDL may reconnect. Wrap only this writer's current stub.
                stub = writer._stub = copy(handler._stub)
                rpc = stub.Upsert

                def send(request, *args, **kwargs):
                    seen["attempts"] += 1
                    if seen["attempts"] != 1 or request is not message:
                        pytest.fail(f"Unexpected {stage} Upsert request")
                    assert request.collection_name == collection and request.num_rows == 1
                    assert not request.partial_update and request.schema_timestamp == schema_timestamp, stage
                    fields = {field.field_name: field for field in request.fields_data}
                    assert len(fields) == len(request.fields_data)
                    assert set(fields) == ({"id", "score", "emb"} if stage == "First" else {"id", "score"})
                    assert list(fields["id"].scalars.long_data.data) == [1]
                    assert list(fields["score"].scalars.int_data.data) == [7]
                    if stage == "First":
                        assert list(fields["emb"].valid_data) == [False]
                    try:
                        _check_rpc_database(request, kwargs.get("metadata"), database)
                        # Check the reply before on_response interrupts the SDK with FirstResponse.
                        with _operation_budget(collection, stage, deadline) as left:
                            kwargs["timeout"] = min(kwargs["timeout"], left)
                            response = rpc(request, *args, **kwargs)
                    except grpc.RpcError as error:
                        pytest.fail(f"{stage} Upsert returned no response ({error.code()})")
                    _check_single_mutation_response(response, collection)
                    if on_response:
                        on_response(response)
                    return response

                stub.Upsert = send
                return message

            with monkeypatch.context() as patch:
                patch.setattr(handler, "upsert_rows", submit)
                yield seen
                assert seen["attempts"] == 1, (stage, seen)

        def run_full_upsert(self, *, client, collection, database, phase, dropped_field, row):
            schema = _read_metadata(client.describe_collection, collection)
            assert dropped_field in {field["name"] for field in schema["fields"] if field.get("nullable")}

            def drop_field(deadline):
                # A failed nested Drop must not replay the mutation or restart Upsert preparation.
                writer = copy(client)
                handler = writer._handler = copy(client._get_connection())
                handler.alter_collection_schema = handler.alter_collection_schema.__wrapped__.__get__(handler)
                stub = handler._stub = copy(handler._stub)
                alter = stub.AlterCollectionSchema

                def send(request, *args, **kwargs):
                    _check_rpc_database(request, kwargs.get("metadata"), database)
                    assert (
                        request.collection_name == collection
                        and request.action.drop_request.field_name == dropped_field
                    )
                    with _operation_budget(collection, "DropField", deadline) as left:
                        kwargs["timeout"] = left
                        return alter(request, *args, **kwargs)

                stub.AlterCollectionSchema = send
                writer.drop_collection_field(collection, field_name=dropped_field, timeout=15)

            def before_send(request, deadline):
                fields = [field for field in request.fields_data if field.field_name == dropped_field]
                seen["sdk_filled_null"] = len(fields) == 1 and list(fields[0].valid_data) == [False]
                if phase == "after_drop":
                    seen["sent_version"] = request.schema_timestamp
                    drop_field(min(deadline, time.monotonic() + 15))

            def on_response(response):
                seen["first_code"] = response.status.code or response.status.error_code
                if not seen["first_code"]:
                    seen["ack"] = (response.upsert_cnt, list(response.IDs.int_id.data))
                    assert seen["ack"] == (1, [row["id"]])
                raise FirstResponse

            def upsert():
                with pytest.raises(FirstResponse):
                    client.upsert(collection, [row], timeout=40)

            with self.single_upsert(
                client,
                collection,
                "First",
                schema["update_timestamp"],
                database=database,
                before_send=before_send,
                on_response=on_response,
            ) as seen:
                upsert()
                return seen

    return Checkpoint()
