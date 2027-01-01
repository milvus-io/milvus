"""Fixtures and checks for running-request E2E tests."""

import errno
import json
import os
import re
import sys
import traceback
from collections import Counter
from contextlib import ExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from functools import cache, partial
from io import BytesIO
from ipaddress import IPv6Address
from math import isfinite
from ssl import SSLCertVerificationError
from threading import Lock
from time import monotonic, sleep, time
from urllib.parse import parse_qs, unquote, urlparse, urlsplit
from uuid import uuid4
from xml.etree.ElementTree import ParseError

import grpc
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
import urllib3
from common.external_table_common import build_external_source, build_external_spec, get_minio_config
from minio import Minio
from minio.error import InvalidResponseError, S3Error, ServerError
from pymilvus import DataType, Function, FunctionType, MilvusClient, MilvusException
from pymilvus.client.types import IndexState
from pymilvus.client.utils import mkts_from_unixtime
from pymilvus.decorators import IGNORE_RETRY_CODES
from pymilvus.grpc_gen import common_pb2, milvus_pb2
from urllib3.util.ssl_match_hostname import CertificateError
from utils.util_log import test_log

DIM = 128
DQL_TIMEOUT = 90
ROWS = 100_000
INDEXED_IVF_NLIST = 64
INDEXED_ROWS = 60_000
INDEXED_BM25_ROWS = 50_000
NQ = 12_288
TOPK = 10


_DATASET_FIXTURES = pytest.StashKey[dict]()
_RESTORED_ATTEMPT = pytest.StashKey[int]()


def _storage_http_status(error):
    if isinstance(error, S3Error):
        return getattr(error.response, "status", None)
    if isinstance(error, ServerError):
        return error.status_code
    if isinstance(error, InvalidResponseError):
        # MinIO 7.2.0 exposes no public HTTP status on non-XML proxy errors.
        return getattr(error, "_code", None)
    return None


def _connect_status(error):
    # GrpcHandler wraps a failed Connect as CONNECT_FAILED. The SDK error
    # handler can then replace its explicit cause with the exception itself.
    if not (
        isinstance(error, MilvusException)
        and error.code == 2
        and isinstance(error.message, str)
        and error.message.startswith("Fail connecting to server on ")
        and error.message.endswith(", illegal connection params or server unavailable")
    ):
        return None
    if "_running_request_connect_status" in vars(error):
        return error._running_request_connect_status
    cause = error.__context__ if error.__cause__ is error else error.__cause__
    status = cause.code() if isinstance(cause, grpc.RpcError) and callable(getattr(cause, "code", None)) else None
    if not isinstance(status, grpc.StatusCode):
        status = None
    if error.__cause__ is error:
        # Re-raising the first cleanup error can replace both exception links.
        # Retain only the status observed before another RPC or Close fails.
        error._running_request_connect_status = status
    return status


def _connect_denied(error):
    return _connect_status(error) in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED)


def _sdk_poll_timeout(error):
    # A late server failure can also carry a retry timeout prefix. Only the
    # polling loop itself can establish that we ran out of time waiting.
    seen = set()
    while isinstance(error, MilvusException) and id(error) not in seen:
        seen.add(id(error))
        tb = error.__traceback__
        if tb is None:
            return False
        while tb.tb_next is not None:
            tb = tb.tb_next
        module = tb.tb_frame.f_globals.get("__name__")
        if module == "pymilvus.client.grpc_handler":
            return tb.tb_frame.f_code.co_name in (
                "wait_for_creating_index",
                "wait_for_loading_collection",
                "_wait_for_flushed",
            )
        if module != "pymilvus.decorators":
            return False
        # PyMilvus can re-raise the wrapper from itself.
        error = error.__context__ if error.__cause__ is error else error.__cause__
    return False


def _single_rpc_error_summary(error):
    if isinstance(error, MilvusException):
        if type(error.code) is int:
            summary = f"Milvus code {error.code}"
            if error.__cause__ is error or "_running_request_connect_status" in vars(error):
                status = _connect_status(error)
                if status is not None:
                    return f"{summary} (gRPC {status.name})"
            return summary
        if isinstance(error.code, grpc.StatusCode):
            return f"gRPC {error.code.name}"
        if _sdk_poll_timeout(error):
            return "PyMilvus polling timeout"
    if isinstance(error, grpc.RpcError) and callable(getattr(error, "code", None)):
        code = error.code()
        return f"gRPC {code.name}" if hasattr(code, "name") else f"gRPC {code}"
    if isinstance(error, requests.HTTPError) and error.response is not None:
        # Retain the HTTP status across reruns without copying the URL or reason.
        code = error.response.status_code
        if type(code) is int and 100 <= code < 600:
            return f"HTTP {code}"
    status = _storage_http_status(error)
    return f"S3 HTTP {status}" if status is not None else type(error).__name__


def add_rpc_failure_note(error, status, *, detail=None):
    # Reruns can discard the original report. Carry only generated statuses,
    # never arbitrary exception notes, response bodies or tracebacks.
    if hasattr(error, "add_note"):
        error.add_note(status if detail is None else detail)
    vars(error).setdefault("_running_request_rpc_statuses", []).append(status)


def rpc_error_summary(error):
    seen = set()
    parts = []
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        for summary in (_single_rpc_error_summary(current), *vars(current).get("_running_request_rpc_statuses", ())):
            if summary not in parts:
                parts.append(summary)
        current = current.__cause__
    if len(parts) <= 1:
        return parts[0] if parts else type(error).__name__
    return f"{parts[0]} ({'; '.join(parts[1:])})"


class _ParquetDeleteMismatch(RuntimeError):
    """A later missing key cannot reconcile a hidden or mismatched object version."""


class CleanupFailures:
    """Keep unresolved names across fixture teardown and pytest reruns on one worker."""

    pending = set()
    cleanup_statuses = {}
    stopped = {}
    reported = set()
    dataset_names = pytest.StashKey[dict[tuple, set[str]]]()
    before_item = pytest.StashKey[set]()
    attempt_failures = pytest.StashKey[dict[str, int]]()
    teardown_failures = ContextVar("running_request_teardown_failures", default=None)

    def __init__(self, config=None):
        self.config = config

    @classmethod
    def begin_item(cls, request):
        plugins = request.config.pluginmanager
        if not plugins.hasplugin("running-requests-cleanup"):
            plugins.register(cls(request.config), "running-requests-cleanup")
        # Class and module fixtures can fail before the function-scoped workload slot.
        # Their request.node is the shared parent, so keep the baseline on the triggering item.
        return request._pyfuncitem.stash.setdefault(cls.before_item, cls.pending.copy())

    @classmethod
    def dataset_resources(cls, request, key=None):
        # A rerun can evict a fixture and its cache before the worker finishes the group.
        datasets = request.node.stash.setdefault(cls.dataset_names, {})
        names = datasets.setdefault((request.fixturename, key), set())
        unresolved = names & cls.pending
        if unresolved:
            raise RuntimeError(
                f"Cannot rebuild {request.fixturename} with unresolved resources: {cls.describe(unresolved)}"
            )
        names.clear()
        return names

    @classmethod
    def new_dataset_collection(cls, request, kind):
        collection = f"running_requests_{kind}_{uuid4().hex}"
        cls.dataset_resources(request).add(collection)
        return collection

    @classmethod
    def _detail(cls, name):
        statuses = cls.cleanup_statuses.get(name)
        return f"{name}: {'; '.join(statuses)}" if statuses else name

    @classmethod
    def describe(cls, resources):
        return [cls.stopped.get(name, cls._detail(name)) for name in sorted(resources)]

    @classmethod
    def record_error(cls, resource, error, *, prior_status=None):
        # An earlier report does not cover a new cleanup failure.
        cls.reported.discard(resource)
        # The resource record covers this error, but not later client close failures.
        vars(error).setdefault("_running_request_cleanup_extras", [])
        access_denied = isinstance(error, S3Error) and error.code == "AccessDenied"
        terminal = (
            isinstance(error, _ParquetDeleteMismatch)
            or _connect_denied(error)
            or (isinstance(error, MilvusException) and (error.code == 1401 or _force_deny_rejection(error)))
            or (
                isinstance(error, grpc.RpcError)
                and callable(getattr(error, "code", None))
                and error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED)
            )
            or access_denied
            or _storage_http_status(error) in (401, 403)
        )
        if not terminal:
            # A recovered lookup and the final DELETE can fail differently.
            # Retain distinct statuses across rollback and teardown, never tracebacks.
            statuses = cls.cleanup_statuses.setdefault(resource, [])
            if prior_status and prior_status not in statuses:
                statuses.insert(0, prior_status)
            status = rpc_error_summary(error)
            if status not in statuses:
                statuses.append(status)
            return None
        reason = "S3 AccessDenied" if access_denied else rpc_error_summary(error)
        if access_denied and _storage_http_status(error) is not None:
            reason += f" (HTTP {_storage_http_status(error)})"
        # A rerun may replace the entire teardown traceback with the unresolved-resource guard.
        earlier = cls.cleanup_statuses.pop(resource, [])
        if earlier:
            reason += f" ({'; '.join(earlier)})"
        if prior_status:
            reason += f" after {prior_status}"
        detail = f"{resource}: {reason}"
        cls.stopped[resource] = detail
        if hasattr(error, "add_note"):
            error.add_note(detail)
        return detail

    @classmethod
    def note_unresolved(cls, resource, error):
        if resource in cls.cleanup_statuses and hasattr(error, "add_note"):
            error.add_note(f"Unresolved resource: {cls._detail(resource)}")

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_teardown(self, item):
        # ExitStack can replace a recovered Drop error with a later finalizer failure.
        if self.before_item not in item.stash:
            return (yield)
        reconciled = []
        token = self.teardown_failures.set(reconciled)
        try:
            return (yield)
        except BaseException as error:
            if reconciled:
                if hasattr(error, "add_note"):
                    error.add_note(f"Reconciled cleanup failures: {', '.join(reconciled)}")
                failures = item.stash.setdefault(self.attempt_failures, {})
                for detail in reconciled:
                    failures.setdefault(detail, getattr(item, "execution_count", 1))
            raise
        finally:
            self.teardown_failures.reset(token)

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_makereport(self, item, call):
        # A rerun can replace a failed DQL or build with a rollback failure in JUnit.
        # Keep distinct statuses on this item, never tracebacks or data buffers.
        if call.excinfo is None or self.before_item not in item.stash:
            return
        error = call.excinfo.value
        statuses = vars(error).get("_running_request_rpc_statuses")
        failures = item.stash.setdefault(self.attempt_failures, {})
        attempt = getattr(item, "execution_count", 1)
        # A failed call and its teardown share an attempt, even after successful reconciliation.
        earlier = [detail for detail, first in failures.items() if first < attempt]
        if earlier and hasattr(error, "add_note"):
            error.add_note(f"Earlier attempt failures: {', '.join(earlier)}")
        if attempt > 1 and self.pending - item.stash[self.before_item]:
            if call.when == "setup" and isinstance(error, pytest.fail.Exception) and not statuses:
                return  # The unresolved-resource guard is not another test failure.
        if call.when == "teardown":
            # Pytest can group the final List check and client close failures.
            # Resource cleanup already has its own unresolved or reconciled record.
            remaining = [error]
            while remaining:
                failure = remaining.pop()
                if isinstance(failure, BaseExceptionGroup):
                    remaining.extend(reversed(failure.exceptions))
                elif isinstance(failure, (Exception, pytest.fail.Exception)):
                    extras = vars(failure).get("_running_request_cleanup_extras")
                    for detail in extras if extras is not None else [rpc_error_summary(failure)]:
                        failures.setdefault(f"teardown: {detail}", attempt)
            return
        if not isinstance(error, (Exception, pytest.fail.Exception)) and not statuses:
            return
        summary = rpc_error_summary(error)
        # The same SDK code can come from different operations via ddl_once.
        # Keep the local call sites, never the failed check's payload.
        locations = []
        for entry in reversed(call.excinfo.traceback):
            if entry.frame.f_globals is globals() or entry.path == getattr(item, "path", None):
                locations.append(f"{entry.name}:{entry.lineno + 1}")
                if len(locations) == 3:
                    break
        if locations:
            summary += f" at {' > '.join(reversed(locations))}"
        failures.setdefault(summary, attempt)

    def persist_failure(self, report, details):
        if not hasattr(self.config, "workerinput"):
            return
        # Save only sanitized resource summaries, never the pytest traceback or RPC payload.
        name = f"running-requests-cleanup-{uuid4().hex}.txt"
        for attempt in range(2):
            try:
                directory = self.config._tmp_path_factory.getbasetemp().parent
                record = directory / name
                temporary = record.with_suffix(".tmp")
                temporary.write_text("\n".join(details), encoding="utf-8")
                temporary.replace(record)
                report.running_request_cleanup_receipt = name
                return
            except OSError as error:
                if attempt or error.errno != errno.EIO:
                    test_log.warning("Cannot persist cleanup failure: %s", type(error).__name__)
                    return

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_logreport(self, report):
        # A rerun report is not a final verdict. Keep the reason until pytest
        # actually reports it, including when teardown becomes a setup failure.
        if report.failed and self.pending:
            previous = self.reported.copy()
            message = report.longreprtext
            self.reported.update(name for name, detail in self.stopped.items() if detail in message)
            for name in self.cleanup_statuses:
                detail = self._detail(name)
                if f"Unresolved resource: {detail}" in message or (
                    "Cannot rerun with unresolved resources:" in message and repr(detail) in message
                ):
                    self.reported.add(name)
            newly_reported = self.reported - previous
            if newly_reported:
                self.persist_failure(report, self.describe(newly_reported))

    def pytest_sessionfinish(self, session):
        # A retry may fail before the function fixture can restore parent finalizers.
        # Config cleanup runs after xdist has sent the worker's final report.
        active = session.config.stash.get(_DATASET_FIXTURES, {})
        errors = []
        for fixture, owner in reversed(list(active.items())):
            try:
                fixture.finish(owner)
            except Exception as error:
                errors.append(f"{fixture.argname} teardown failed: {rpc_error_summary(error)}")
        unreported = self.pending - self.reported
        if unreported:
            errors.append(f"Unresolved resources after teardown: {self.describe(unreported)}")
        self.pending.clear()
        self.cleanup_statuses.clear()
        self.stopped.clear()
        self.reported.clear()
        if not errors:
            return
        if session.exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED
        report = pytest.CollectReport(
            nodeid="Running-request resource cleanup",
            outcome="failed",
            result=None,
            longrepr="\n".join(errors),
        )
        self.persist_failure(report, errors)
        session.config.hook.pytest_collectreport(report=report)


def track_dataset_fixture(request):
    """Keep only live dataset fixtures, in setup order, on the current worker."""
    CleanupFailures.begin_item(request)
    # A bucket or client setup failure can prevent the function-scoped slot from running.
    restore_dataset_finalizers(request._pyfuncitem)
    active = request.config.stash.setdefault(_DATASET_FIXTURES, {})
    fixture = request._fixturedef
    active[fixture] = request
    request.addfinalizer(lambda: active.pop(fixture, None))


def restore_dataset_finalizers(item):
    # pytest-rerunfailures 14 clears parent teardown stacks but keeps successful
    # fixture caches. Reattach pytest's own finish so it also invalidates the cache.
    attempt = getattr(item, "execution_count", 1)
    if attempt <= item.stash.get(_RESTORED_ATTEMPT, 1):
        return
    item.stash[_RESTORED_ATTEMPT] = attempt
    chain = item.listchain()
    active = []
    stale = []
    for fixture, owner in list(item.config.stash.get(_DATASET_FIXTURES, {}).items()):
        # A dynamic getfixturevalue() can keep a failed setup cached across retries.
        if owner.node not in chain or (fixture.cached_result is not None and fixture.cached_result[2] is not None):
            stale.append((fixture, owner))
        elif fixture.cached_result is not None:
            # Pytest registers finish itself when a fixture needs a fresh setup.
            active.append((fixture, owner))
    for fixture, owner in active:
        owner.node.addfinalizer(partial(fixture.finish, request=owner))
    for fixture, owner in stale:
        fixture.finish(owner)


class DatasetSetup:
    """Keep fixture cleanup armed until a failed build has been rolled back."""

    def __init__(self, addfinalizer, resources=None):
        self.resources = set() if resources is None else resources
        self.cleanup = None
        self.create_resolved = False
        self.drop_attempted = False
        self.stopped = None
        addfinalizer(self.close)

    def reject_collection(self, *, check_owner=False):
        self.create_resolved = True
        if not check_owner:
            self.cleanup = None

    def close(self):
        if self.cleanup is not None and self.stopped is None:
            self.cleanup()
            self.cleanup = None


def cached_dataset(addfinalizer, build, *, request=None):
    """Reuse successful builds. Finish failed rollbacks before rebuilding the same key."""
    failed = {}
    recovery_attempts = Counter()

    @cache
    def prepare(key):
        if key in failed:
            if failed[key].stopped:
                raise RuntimeError(f"Dataset rollback stopped: {failed[key].stopped}")
            # Share recovery across consumers and reruns. The fixture finalizer stays armed.
            if failed[key].cleanup is not None and recovery_attempts[key] >= 2:
                raise RuntimeError(f"Dataset rollback still unresolved for {key}")
            recovery_attempts[key] += 1
            failed[key].close()
            del failed[key]
            del recovery_attempts[key]
        # Give the current fixture a chance to finish its rollback before checking a previous generation.
        resources = CleanupFailures.dataset_resources(request, key) if request is not None else None
        setup = DatasetSetup(addfinalizer, resources)
        try:
            return build(setup, key)
        except BaseException as original:
            # A timed-out Create may still commit. Leave its finalizer armed
            # instead of removing a Parquet file before the collection appears.
            if setup.create_resolved:
                try:
                    setup.close()
                except Exception as error:
                    if hasattr(original, "add_note"):
                        add_rpc_failure_note(
                            original, f"Dataset rollback: {rpc_error_summary(error)}", detail=setup.stopped
                        )
                    test_log.warning("Dataset rollback raised for %s", key, exc_info=True)
            if setup.cleanup is not None:
                failed[key] = setup
            raise

    return prepare


def wait_for_created_resource(exists, *, resource, uncertain, timeout, lookup_failures):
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
            # Keep the first status, not the SDK exception and its traceback.
            if not lookup_failures:
                lookup_failures.append(rpc_error_summary(error))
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
            summary = rpc_error_summary(error)
            add_rpc_failure_note(original, f"Additional cleanup failure: {summary}")
            extras = vars(original).get("_running_request_cleanup_extras")
            if extras is not None and "_running_request_cleanup_extras" not in vars(error):
                extras.append(summary)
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


def _proxy_cache_not_ready(error):
    # The Proxy authentication gate runs before the handler, even with auth disabled.
    return (
        isinstance(error, grpc.RpcError)
        and callable(getattr(error, "code", None))
        and error.code() == grpc.StatusCode.UNKNOWN
        and callable(getattr(error, "details", None))
        and error.details() == "service unavailable: internal: Milvus Proxy is not ready yet. please wait"
    )


def _transient_cleanup_error(error, *, lookup=False):
    if _connect_denied(error):
        return False
    if _proxy_cache_not_ready(error):
        return True
    if isinstance(error, MilvusException):
        if error.is_input_error:
            return False
        # PyMilvus wraps exhausted retries without the server flags. Its error
        # handler resets __cause__, but the original status remains in __context__.
        original = error.__context__
        if lookup and error.code == grpc.StatusCode.UNKNOWN and _proxy_cache_not_ready(original):
            return True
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
        if error.code == 4 and not lookup:
            return _ddl_admission_rejected(error)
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


def _force_deny_rejection(error):
    return (
        error.code == 9
        and error.compatible_code == common_pb2.ForceDeny
        and not error.retriable
        and not error.is_input_error
    )


def _ddl_admission_rejected(error):
    # A generic overload or readiness failure can also originate after dispatch.
    if not error.retriable or error.is_input_error:
        return False
    if error.code == 1:
        return (
            error.compatible_code == common_pb2.NotReadyServe
            and error.message == "quota baseline has not been installed: service not ready"
        )
    return (
        error.code == 4
        and error.compatible_code == common_pb2.UnexpectedError
        and isinstance(error.message, str)
        and re.fullmatch(r"too many concurrent requests, queue is full\[limit=[0-9]+\]", error.message) is not None
    )


def _schema_limit_rejected(error, schema):
    # Proxy checks schema limits before dispatch. Other 1100s may be ambiguous.
    if (
        schema is None
        or not isinstance(error.message, str)
        or error.code != 1100
        or error.compatible_code != common_pb2.IllegalArgument
        or not error.is_input_error
        or error.retriable
    ):
        return False
    description_limit = re.fullmatch(
        r"the length of a collection description must not exceed ([-+]?[0-9]{1,18}) bytes: invalid parameter",
        error.message,
    )
    if description_limit:
        return len(schema.description.encode("utf-8")) > int(description_limit[1])
    fields = [*schema.fields, *(child for struct in schema.struct_fields for child in struct.fields)]
    field_limit = re.fullmatch(
        r"maximum (vector )?field's number should be limited to (0|[1-9][0-9]{0,9}): invalid parameter", error.message
    )
    if field_limit:
        limit = int(field_limit[2])
        if field_limit[1]:
            return 0 < limit < sum(field.dtype.name.endswith("_VECTOR") for field in fields)
        # Proxy counts each struct parent as well as its children.
        return limit < len(fields) + len(schema.struct_fields)
    match = re.fullmatch(
        r"invalid dimension: ([0-9]{1,10}) of field (\w+)\. (float|binary) vector dimension should be in range 2 ~ "
        r"([0-9]{1,10}): invalid parameter",
        error.message,
    )
    if not match or int(match[1]) <= int(match[4]):
        return False
    dtype = DataType.BINARY_VECTOR if match[3] == "binary" else DataType.FLOAT_VECTOR
    return any(
        field.name == match[2] and field.dtype == dtype and str(field.params.get("dim")) == match[1] for field in fields
    )


def _create_rejected(method, error, schema=None):
    """Only disarm cleanup when the failed Create left no resource to reconcile."""
    if isinstance(error, grpc.RpcError):
        return _proxy_cache_not_ready(error) or error.code() in (
            grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.UNAUTHENTICATED,
        )
    if isinstance(error, MilvusException):
        if method in ("create_collection", "create_database") and _ddl_admission_rejected(error):
            return True
        if method == "create_collection":
            return (
                error.code == 1401
                or _limiter_rejection(error)
                or _force_deny_rejection(error)
                or _schema_limit_rejected(error, schema)
            )
        if method == "create_database":
            return error.code in (801, 1401) or _limiter_rejection(error) or _force_deny_rejection(error)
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
        if on_reject is not None:
            if method == "create_collection" and isinstance(error, MilvusException) and error.code in (102, 250):
                # Capacity checks precede the name check on coordinator replay. Reconcile
                # ownership in cleanup without treating a failed lookup as a pending Create.
                on_reject(check_owner=True)
            elif _create_rejected(method, error, options.get("fields")):
                on_reject()
        raise


def drop_owned_resource(exists, drop, *, resource, uncertain, timeout, lookup_timeout=10, attempted=False, children=()):
    """Each new send requires a fresh ownership check, even after a lost response."""
    CleanupFailures.pending.add(resource)
    first_error = None
    lookup_failures = []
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
                lookup_failures=lookup_failures,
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
            if lookup_failures:
                status = lookup_failures.pop()
                if status != rpc_error_summary(error):
                    add_rpc_failure_note(error, status, detail=f"First ownership lookup failure: {status}")
            denied = CleanupFailures.record_error(resource, error)
            if denied or retried[phase] >= 2 or not _transient_cleanup_error(error, lookup=phase == "lookup"):
                CleanupFailures.note_unresolved(resource, first_error if first_error is not None else error)
                if first_error is not None:
                    raise first_error from error
                raise
            if first_error is None:
                first_error = error
            else:
                # Reconciliation clears the collection record before a source DELETE can fail.
                status = rpc_error_summary(error)
                if status != _single_rpc_error_summary(first_error) and status not in vars(first_error).get(
                    "_running_request_rpc_statuses", ()
                ):
                    add_rpc_failure_note(first_error, status)
            retried[phase] += 1
            sleep(0.1 * retried[phase])
    # Milvus refuses to drop a nonempty database. Its confirmed absence also
    # settles known children, even when the parent Drop lost its own reply.
    for name in (resource, *children):
        CleanupFailures.pending.discard(name)
        CleanupFailures.cleanup_statuses.pop(name, None)
        CleanupFailures.stopped.pop(name, None)
        CleanupFailures.reported.discard(name)
    if first_error is not None:
        raise first_error


def _drop_owned_collection(
    app,
    collection,
    owner,
    *,
    timeout,
    uncertain=False,
    setup=None,
    after_drop=None,
    object_key=None,
    database=None,
    db_children=None,
):
    if setup is not None:
        uncertain = not setup.create_resolved

    def exists(timeout):
        nonlocal checking_owner
        checking_owner = True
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
            setup.create_resolved = True
        return True

    attempted = checking_owner = False

    def drop(seconds):
        nonlocal attempted, checking_owner
        attempted = True
        checking_owner = False
        if setup is not None:
            setup.drop_attempted = True
        ddl_once(app, "drop_collection", collection, seconds)

    # A successful source teardown must not clear its namesake in a temporary database.
    resource = f"{collection} (database {database})" if database else collection
    if object_key:
        resource += f" (retained Parquet object {object_key})"
    if setup is not None:
        setup.resources.add(resource)
    try:
        drop_owned_resource(
            exists,
            drop,
            resource=resource,
            uncertain=uncertain,
            timeout=timeout,
            attempted=setup is not None and setup.drop_attempted,
        )
    except Exception as error:
        # A recovered lookup or Drop still raises the original RPC error.
        reconciled = resource not in CleanupFailures.pending
        # An unobserved Create may still commit after the database check.
        if db_children is not None and not reconciled and (not uncertain or attempted):
            db_children.add(resource)
        if setup is not None and reconciled:
            setup.cleanup = after_drop
        # A lost Drop response still allows a separate absence check. A failed
        # ownership lookup alone must never authorize deleting the data source.
        # has_collection uses the same DescribeCollection RPC as the ownership check.
        lookup_denied = checking_owner and resource in CleanupFailures.stopped
        if after_drop is not None and (attempted or reconciled) and not lookup_denied:
            with _report_cleanup_failure(error):
                after_drop(pending_collection=resource, collection_status=rpc_error_summary(error))
        failures = CleanupFailures.teardown_failures.get()
        if (
            failures is not None
            and resource not in CleanupFailures.pending
            and object_key not in CleanupFailures.pending
        ):
            detail = f"{collection if object_key else resource}: {rpc_error_summary(error)}"
            if detail not in failures:
                failures.append(detail)
        if setup is not None and resource in CleanupFailures.pending and resource in CleanupFailures.stopped:
            # A rerun can replace teardown. Keep the independent absence check
            # with the collection that already names the retained source.
            if object_key in CleanupFailures.pending:
                check = CleanupFailures.describe([object_key])[0].removeprefix(f"{object_key}: ")
                CleanupFailures.stopped[resource] += f"; absence check: {check}"
                if hasattr(error, "add_note"):
                    error.add_note(CleanupFailures.stopped[resource])
                CleanupFailures.pending.discard(object_key)
                CleanupFailures.stopped.pop(object_key, None)
                CleanupFailures.cleanup_statuses.pop(object_key, None)
            setup.stopped = CleanupFailures.stopped[resource]
        elif object_key in CleanupFailures.pending:
            # The original Drop exception is re-raised. Attach the source record
            # so session teardown can recognize that it has already been reported.
            if object_key in CleanupFailures.stopped and hasattr(error, "add_note"):
                error.add_note(CleanupFailures.stopped[object_key])
            else:
                CleanupFailures.note_unresolved(object_key, error)
        raise
    if after_drop is not None:
        # Never replay an acknowledged Drop when only source cleanup failed.
        if setup is not None:
            setup.cleanup = after_drop
        after_drop()


@contextmanager
def search_collection(
    app,
    collection,
    *,
    fields=("vector",),
    index_type="FLAT",
    rows=ROWS,
    on_insert=None,
    database=None,
    db_children=None,
):
    owner = uuid4().hex
    schema = app.create_schema(description=owner, auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    for field in fields:
        schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
    attempted = False
    create_resolved = False

    def mark_attempted():
        nonlocal attempted
        attempted = True

    def mark_rejected(*, check_owner=False):
        nonlocal attempted, create_resolved
        attempted = check_owner
        create_resolved = True

    def cleanup():
        if not attempted:
            return
        _drop_owned_collection(
            app,
            collection,
            owner,
            timeout=30,
            uncertain=not create_resolved,
            database=database,
            db_children=db_children,
        )

    with cleanup_on_exit(cleanup):
        ddl_once(
            app,
            "create_collection",
            collection,
            schema=schema,
            consistency_level="Strong",
            timeout=120,
            on_send=mark_attempted,
            on_reject=mark_rejected,
        )
        create_resolved = True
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
        with dql_rpc_attempts(app):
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


def running_requests_database(uri):
    if uri.startswith("unix:") or uri.endswith(".db"):
        return "default"
    # Match PyMilvus's scheme-specific handling of path parameters.
    return urlparse(uri).path.strip("/").split("/", 1)[0] or "default"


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
    # Connect can succeed before gRPC rejects the dbname metadata on both Create and cleanup.
    if not running_requests_database(uri).isascii():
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
        raise ValueError(
            "Invalid Milvus URI, scheme, port or database encoding. Pass credentials separately with --token."
        ) from None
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


def search_for_management(
    client, collection, vectors, expr, *, client_request_id=None, timeout=DQL_TIMEOUT, hold_seconds=None
):
    options = {} if client_request_id is None else {"client_request_id": client_request_id}
    if hold_seconds is not None:
        # The server waits for a future timestamp before any node scans. The Search stays
        # registered without taking execution slots from the cases that share the cluster.
        options["consistency_level"] = "Customized"
        options["guarantee_timestamp"] = mkts_from_unixtime(time() + hold_seconds)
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


def assert_request_owner(request_id, proxy_id, proxy_starts):
    # The registry encodes the decimal owner, base-36 process start and sequence in each issued ID.
    assert type(proxy_id) is int and 0 < proxy_id < 2**63, proxy_id
    assert isinstance(request_id, str), request_id
    match = re.fullmatch(rf"{proxy_id}-([1-9a-z][0-9a-z]{{0,12}})-([1-9a-z][0-9a-z]{{0,12}})", request_id)
    # Proxy start uses Unix seconds, so the 13-digit millisecond ceiling becomes 10 digits.
    assert match and int(match[1], 36) < 10**10 and int(match[2], 36) < 2**64, (request_id, proxy_id)
    # A single response includes at most one local registry per Proxy.
    start = proxy_starts.setdefault(proxy_id, match[1])
    assert start == match[1], ("Mixed Proxy start times in one snapshot", request_id, start)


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
    proxy_starts = {}
    for row in rows:
        assert_request_owner(row.request_id, row.proxy_id, proxy_starts)
        assert_queue_time(row.queued_ms, row.elapsed_ms, started)
        check_task_owners(owners, row.proxy_id, row.request_id, row.task_ids)


def registration_race(rows, started, finished):
    # A new entry can register after Proxy samples the clock but before it enumerates entries.
    if not any(row.elapsed_ms < 0 for row in rows):
        return False
    for row in rows:
        assert_live_request(row, background=True)
        assert row.state in {"Queued", "Running"}, row
        assert -row.elapsed_ms <= (finished - started) * 1000, row
    return True


def check_registration_progress(previous, rows):
    current = {row.request_id: row for row in rows}
    for old in previous:
        assert old.request_id in current, ("Request disappeared during registration check", old)
        assert_request_continuity(old, current[old.request_id])


def management_records(
    operator,
    *,
    expected_owners=(),
    owners=None,
    observing=None,
    max_targets=1,
    single_node=False,
    initial_list=False,
    **filters,
):
    def read():
        started = monotonic()
        result = operator.list_running_requests(timeout=10, **filters)
        finished = monotonic()
        rows = validate_management_records(result, started, expected_owners=expected_owners, owners=owners)
        if single_node:
            assert len(result.node_results) == 1, result
        return rows, started, finished

    rows, started, finished = read()
    if initial_list:
        registration_race(rows, started, finished)
    elif observing is not None and registration_race(rows, started, finished):
        check_registration_progress(observing, rows)
        # Only a new ID can race during confirmation. Each read must retain every previous ID.
        while True:
            assert len(rows) <= max_targets, rows
            previous = rows
            rows, started, finished = read()
            check_registration_progress(previous, rows)
            if not registration_race(rows, started, finished):
                break
    return rows


def validate_management_records(result, started, *, expected_owners=(), owners=None):
    """Validate the complete List snapshot before filtering rows or accepting an empty result."""
    nodes = result.node_results
    assert result.complete is True and isinstance(nodes, list) and nodes, result
    node_ids = {answered_node_id(node) for node in nodes}
    assert len(node_ids) == len(nodes) and set(expected_owners) <= node_ids, result
    assert_sdk_snapshots(result.requests, started, owners=owners)
    seen = set()
    for row in result.requests:
        assert row.proxy_id in node_ids, result
        assert row.request_id not in seen, f"Duplicate request ID in List: {row.request_id}"
        seen.add(row.request_id)
    return result.requests


def assert_live_request(row, *, expected_user=None, background=False):
    if expected_user is not None:
        assert row.user == expected_user, (row.user, expected_user)
    assert row.cancellable is True, row
    assert row.state in {"Queued", "Running"} or (background and row.state == "Canceling"), row
    for field in ("request_id", "type", "db_name", "collection_name", "user", "client_addr", "trace_id", "expr"):
        assert isinstance(getattr(row, field), str), (field, row)
    for field in ("proxy_id", "nq", "topk", "start_time_ms", "queued_ms", "elapsed_ms"):
        assert type(getattr(row, field)) is int, (field, row)
    assert isinstance(row.task_ids, list), row
    # A broad List can see a registration after the Proxy sampled its clock.
    # assert_queue_time already bounds that skew by the duration of this RPC.
    assert row.queued_ms >= 0 and (background or row.elapsed_ms >= 0), row
    # Live Unix milliseconds have 13 digits. Both snapshots can agree on the wrong unit.
    assert 10**12 <= row.start_time_ms < 10**13, row
    if row.state == "Queued":
        assert row.queued_ms == 0, row
    elif row.state == "Running" or row.queued_ms > 0:
        assert row.task_ids, row
    assert all(type(task) is int and 0 < task < 2**63 for task in row.task_ids), row
    assert len(row.task_ids) == len(set(row.task_ids)), row


def assert_request_continuity(row, snapshot, *, was_running=False):
    """Check registration identity and task history even if another caller started cancellation."""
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
    # A request already seen by a previous List was registered before this RPC sampled its clock.
    assert snapshot.elapsed_ms >= max(0, row.elapsed_ms), (snapshot, row)
    assert set(row.task_ids) <= set(snapshot.task_ids), (row.task_ids, snapshot.task_ids)
    if row.state == "Canceling":
        assert snapshot.state == "Canceling", (snapshot, row)
    # Cancellation can precede the first task. Once running, queue time is fixed.
    if was_running or row.state == "Running" or row.queued_ms > 0:
        assert snapshot.state != "Queued" and snapshot.queued_ms == row.queued_ms, (snapshot, row)


def assert_request_progress(row, snapshot):
    """Compare successive live snapshots, including the state just before the first Cancel."""
    assert_live_request(row)
    assert_live_request(snapshot)
    assert_request_continuity(row, snapshot)


def assert_poll_progress(previous, current, compare):
    """Only for unchanged filters while the test requires all calls to overlap."""
    for key, row in previous.items():
        assert key in current, (
            f"Cannot establish concurrent requests: previously visible {key!r} disappeared before Cancel"
        )
        compare(row, current[key])


def checked_live_requests(
    matches, collection, request_type, expected, db_name, expected_user, previous, *, registered_then_gone=False
):
    for row in matches:
        if db_name is not None:
            assert row.db_name == db_name, row
        assert row.collection_name == collection, (collection, row)
        assert_live_request(row, expected_user=expected_user, background=registered_then_gone)
        assert row.type == request_type and row.expr in expected, row
        assert (row.trace_id, row.nq, row.topk) == expected[row.expr], row
    assert len({row.expr for row in matches}) == len(matches), matches
    current = {row.expr: row for row in matches}
    assert_poll_progress(previous, current, assert_request_progress)
    return current


def assert_rest_code(body, expected=0, *, reason=None):
    code = body["code"]
    message = body.get("message")
    if type(code) is not int or code != expected:
        error = AssertionError(f"Expected REST code {expected}, got {code!r}: {str(message)[:256]}")
    elif reason is not None and (not isinstance(message, str) or reason not in message):
        error = AssertionError(f"Expected cancellation reason {reason!r}, got {str(message)[:256]}")
    else:
        return
    # Distinguish this response from an independent RPC returning the same code.
    error._running_request_response_id = id(body)
    add_rpc_failure_note(error, f"REST code {code}" if type(code) is int else "Invalid REST code")
    raise error


def require_in_flight(message, *calls, rest=False):
    """Surface completed RPC errors before reporting a missed overlap."""
    completed = False
    for call in calls:
        if call.done():
            result = call.result()
            if rest:
                assert_rest_code(result)
            completed = True
    if completed:
        pytest.fail(message)


class ListPoll:
    """Avoid a fixed sleep while a short DQL request is registering."""

    def __init__(self, interval):
        self.interval = interval
        self.immediate = 3

    def delay(self):
        if self.immediate:
            self.immediate -= 1
            return 0
        return self.interval

    def pause(self, *, observed=False):
        delay = self.interval if observed else self.delay()
        if delay:
            sleep(delay)


def wait_for_requests(operator, collection, calls, request_type="Search", *, expected, expected_user, db_name=None):
    """Check (trace ID, NQ, TopK) by expression even when only some calls are visible."""
    assert calls.keys() == expected.keys()
    live = {}
    deadline = monotonic() + 30
    poll = ListPoll(0.02)
    while monotonic() < deadline:
        matches = management_records(
            operator, collection_name=collection, db_name=db_name, observing=live.values(), max_targets=len(expected)
        )
        # A call can finish while List is in flight, even when its snapshot still contains the row.
        require_in_flight(f"{request_type} completed before List returned all expected requests", *calls.values())
        live = checked_live_requests(matches, collection, request_type, expected, db_name, expected_user, live)
        if len(live) == len(calls):
            return live
        poll.pause()
    pytest.fail("List did not capture all expected requests within 30 seconds")


class _Authorization(bytes):
    """Send the same UTF-8 bytes as PyMilvus without exposing them in pytest."""

    def __repr__(self):
        return "<redacted>"


def rest_auth_headers(token):
    return {"Authorization": _PrivateArgument(f"Bearer {token}")} if token else {}


def post_running_requests_rest(uri, path, *, json, timeout, headers=None, trace_id=None):
    uri = _PrivateArgument(uri)
    endpoint = urlparse(uri)
    if endpoint.scheme not in ("http", "https", "tcp") or not endpoint.hostname:
        del endpoint
        raise ValueError("Running request REST calls require a network endpoint")
    database = endpoint.path.strip("/").split("/", 1)[0]
    if database and not path.startswith("requests/running/") and "dbName" not in json:
        json = {**json, "dbName": database}
    host = endpoint.hostname
    if ":" in host:
        host = f"[{host}]"
    scheme = "https" if endpoint.scheme == "https" else "http"
    port = endpoint.port or (443 if scheme == "https" else 19530)
    headers = requests.structures.CaseInsensitiveDict(headers)
    if trace_id:
        headers["traceparent"] = f"00-{trace_id}-{uuid4().hex[:16]}-00"
    if endpoint.username and "Authorization" not in headers:
        headers.update(rest_auth_headers(_uri_token(endpoint)))
    # The parsed URI includes the raw userinfo in pytest --showlocals.
    del endpoint
    if "Authorization" in headers:
        # http.client encodes text headers as Latin-1.
        headers["Authorization"] = _Authorization(headers["Authorization"], "utf-8")
    # Requests can fail reading the body before post() returns its response.
    http_status = None

    def record_status(response, **kwargs):
        nonlocal http_status
        # Reject before Requests reads the redirect body to prepare Response.next.
        if 300 <= response.status_code < 400:
            response.close()
            raise requests.HTTPError(f"Unexpected HTTP {response.status_code} for {path}", response=response)
        http_status = response.status_code

    try:
        response = requests.post(
            f"{scheme}://{host}:{port}/v2/vectordb/{path}",
            json=json,
            headers=headers,
            hooks={"response": record_status},
            allow_redirects=False,
            timeout=timeout,
            # Prevent Requests from replacing the SDK identity via netrc.
            auth=lambda request: request,
        )
    except requests.RequestException as error:
        if type(http_status) is int and 100 <= http_status < 600 and http_status != 200:
            add_rpc_failure_note(error, f"HTTP {http_status}")
        # HTTP frames can expose raw Authorization bytes in pytest and JUnit.
        raise error.with_traceback(None) from None
    return response


def _assert_projected_fields(fields, hits=None, *, requested=()):
    # PyMilvus merges duplicate names into dictionaries and exposes both Int32 and Int64 as int.
    names = set()
    for field in fields:
        name = field.field_name
        if requested and "*" not in requested and name not in requested:
            # Query can include the external collection's implicit primary key.
            assert hits is None and name == "__virtual_pk__" and set(requested) == {"id", "embedding"}, (
                "Unexpected projection",
                name,
                requested,
            )
        assert name not in names, ("Duplicate projection", name)
        names.add(name)
        if hits is None and name in ("vector", "embedding"):
            # Query decodes both scalar arrays and dense vectors into lists.
            assert field.type == DataType.FLOAT_VECTOR, (name, field.type)
        if name == "chunks":
            children = field.struct_arrays.fields
            keys = [child.field_name.removeprefix("chunks[").removesuffix("]") for child in children]
            assert sorted(keys) == ["embedding", "value"], keys
            vectors = children[keys.index("embedding")].vectors
            # A missing dimension can be inferred from each row. A conflicting one cannot.
            for dim in (vectors.dim, vectors.vector_array.dim):
                assert dim in (0, STRUCT_DIM), ("Unexpected StructArray vector dimension", dim)
            values = children[keys.index("value")].scalars.array_data
            if field.valid_data:
                # These chunks are non-null. The SDK can use the mask to hide surplus rows.
                assert all(field.valid_data), "Unexpected null StructArray row"
                assert len(field.valid_data) == len(values.data) == len(vectors.vector_array.data)
            assert values.element_type == DataType.INT64, values.element_type
            # The SDK decodes each row by its payload, independently of the declared element type.
            assert all(row.HasField("long_data") for row in values.data), "Expected Int64 StructArray values"
        elif name in ("id", "__virtual_pk__", "extra", "count(*)"):
            assert field.type == DataType.INT64, (name, field.type)
            # Legacy row validity takes precedence when both locations are populated.
            valid = field.valid_data or field.scalars.valid_data
            size = len(field.scalars.long_data.data)
            if valid:
                assert size == len(valid) or size == sum(valid), (name, size, len(valid))
            if hits is not None:
                assert (len(valid) or size) == hits, (name, size, len(valid), hits)
        elif field.type == DataType.FLOAT_VECTOR:
            # With a validity mask the SDK counts logical rows without checking the compact payload.
            valid = field.valid_data or field.vectors.valid_data
            if valid:
                size = len(field.vectors.float_vector.data)
                assert size == field.vectors.dim * sum(valid), (name, size, field.vectors.dim)


def assert_search_response_shape(response, nq, *, requested=()):
    # PyMilvus splits hits by topks and can silently discard trailing IDs or scores.
    if response.status.code or response.status.error_code:
        return
    result = response.results
    assert not result.HasField("group_by_field_value") and not result.group_by_field_values, "Unexpected grouped hits"
    assert not result.element_indices.data, "Unexpected element offsets in row-level Search"
    if not requested:
        assert not result.fields_data, "Search returned unrequested fields"
    groups = result.num_queries, len(result.topks)
    assert groups == (nq, nq), (groups, nq)
    assert min(result.topks, default=0) >= 0, "Negative Search group size"
    hits = sum(result.topks)
    # The Proxy reports the last group size for reduction and the largest for ranking chains.
    if hits and result.top_k != result.topks[-1]:
        largest = max(result.topks)
        assert result.top_k == largest, ("Inconsistent Search top_k", result.top_k, result.topks[-1], largest)
    ids = result.ids.str_id.data if result.ids.HasField("str_id") else result.ids.int_id.data
    counts = len(ids), len(result.scores)
    assert counts == (hits, hits), (counts, hits)
    _assert_projected_fields(result.fields_data, hits, requested=requested)


def _assert_non_iterator(pairs):
    # List and Cancel omit the execution mode, even when Query switches to ordered reduction.
    for pair in pairs:
        if pair.key in ("iterator", "search_iter_v2"):
            assert pair.value in ("0", "f", "F", "false", "False", "FALSE"), (pair.key, pair.value)


def _assert_plain_rows(pairs, *, search):
    # Grouping by the primary key can preserve every hit and both management snapshots.
    for pair in pairs:
        if search and pair.key == "group_by_field":
            assert not pair.value.strip(), (pair.key, pair.value)
        elif pair.key in ("group_by_fields", "order_by_fields"):
            assert not any(field.strip() for field in pair.value.split(",")), (pair.key, pair.value)


def _assert_search_params(value, *, expected_nprobe=None):
    # A wide radius preserves every top-k hit but changes the execution mode.
    params = json.loads(value) if value else None
    if params is not None:
        assert isinstance(params, dict) and not {"radius", "range_filter"}.intersection(params), "Expected top-k Search"
    if expected_nprobe is not None:
        nprobe = params.get("nprobe") if params else None
        assert type(nprobe) is int and nprobe == expected_nprobe, ("nprobe", nprobe, expected_nprobe)


_DEFAULT_SEARCH_TARGET = ("vector", "L2")


def assert_dql_window(request, *, iterator=False, expected_nprobe=None, search_target=_DEFAULT_SEARCH_TARGET):
    # The registry reads decimal sizes, execution uses base zero, and snapshots omit offset.
    if isinstance(request, milvus_pb2.QueryRequest):
        pairs, key = request.query_params, "limit"
    else:
        pairs, key = request.search_params, "topk"
    _assert_plain_rows(pairs, search=key == "topk")
    if not iterator:
        _assert_non_iterator(pairs)
    size = None
    has_params = False
    for pair in pairs:
        if pair.key == key:
            assert re.fullmatch(r"[1-9][0-9]*", pair.value), (key, pair.value)
            assert size is None or size == pair.value, (key, size, pair.value)
            size = pair.value
        elif pair.key == "offset":
            assert pair.value == "0", ("offset", pair.value)
        # An operator cancel can win before the server validates the field and metric.
        # A single-vector collection permits the SDK to leave either value empty.
        elif key == "topk" and pair.key == "anns_field" and pair.value:
            assert pair.value == search_target[0], (pair.key, pair.value, search_target[0])
        elif key == "topk" and pair.key == "metric_type" and pair.value:
            assert pair.value.upper() == search_target[1], (pair.key, pair.value, search_target[1])
        elif key == "topk" and pair.key == "round_decimal":
            assert pair.value == "-1", ("round_decimal", pair.value)
        elif key == "topk" and pair.key == "params":
            _assert_search_params(pair.value, expected_nprobe=expected_nprobe)
            has_params = True
    if expected_nprobe is not None:
        assert has_params, "Full-probe IVF Search requires explicit nprobe"
    if key == "topk":
        assert size is not None, "Search requires topk even when the registry falls back to limit"


def _assert_hybrid_request(request, probes_by_expr):
    # The registry exposes only the first filter, summed NQ and final limit.
    # This fixture uses identical probes against two different vector fields.
    def parameters(pairs):
        values = {pair.key: pair.value for pair in pairs}
        assert all(values[pair.key] == pair.value for pair in pairs), "Conflicting HybridSearch parameters"
        return values

    assert len(request.requests) == 2, len(request.requests)
    left, right = request.requests
    assert left.dsl == right.dsl and left.nq == right.nq > 0
    same_probes = left.placeholder_group == right.placeholder_group
    assert same_probes and left.placeholder_group, "Expected the same probes for both fields"
    # Both branches can agree on the wrong batch. A canceled request has no hits to check.
    assert probes_by_expr is not None and left.dsl in probes_by_expr, "Unexpected HybridSearch filter"
    probes = probes_by_expr[left.dsl]
    (placeholder,) = common_pb2.PlaceholderGroup.FromString(left.placeholder_group).placeholders
    assert placeholder.tag == "$0" and placeholder.type == common_pb2.PlaceholderType.FloatVector
    assert len(placeholder.values) == left.nq == len(probes)
    for index, (raw, probe) in enumerate(zip(placeholder.values, probes)):
        assert raw == probe.tobytes(), f"Unexpected HybridSearch probe at index {index}"
    for branch in request.requests:
        _assert_non_iterator(branch.search_params)
    branches = [parameters(branch.search_params) for branch in request.requests]
    for branch in branches:
        _assert_search_params(branch.get("params"))
    assert {branch["anns_field"] for branch in branches} == {"vector", "vector_b"}
    assert all(branch["metric_type"] == "L2" and branch["topk"] == str(TOPK) for branch in branches)
    assert all(branch.get("round_decimal", "-1") == "-1" for branch in branches), "Rounded HybridSearch branch"
    _assert_plain_rows(request.rank_params, search=True)
    rank = parameters(request.rank_params)
    assert rank["limit"] == str(TOPK) and rank.get("offset", "0") == "0", rank
    assert rank.get("round_decimal", "-1") == "-1", rank
    assert rank["strategy"] == "rrf" and json.loads(rank["params"]) == {"k": 60}, rank


def dql_rpc_failure(attempt, failure, metadata=None):
    # A sibling can replace the shared stub while this call backs off.
    # Mirror retry_on_rpc_failure as well as ConnectionManager.handle_error.
    # Distinguish concurrent calls without keeping the filter, reason or headers.
    trace = next((v for k, v in metadata or () if k == "client-request-id"), None)
    suffix = f" (trace {trace})" if isinstance(trace, str) and re.fullmatch("[0-9a-f]{32}", trace) else ""
    if isinstance(failure, grpc.RpcError):
        may_retry = callable(getattr(failure, "code", None)) and failure.code() not in IGNORE_RETRY_CODES
        return attempt, rpc_error_summary(failure) + suffix, may_retry
    detail = f"Milvus code {failure.code}, error_code {failure.error_code}{suffix}"
    throttled = failure.code == 8 or failure.error_code == common_pb2.RateLimit
    return attempt, detail, throttled or "STREAMING_CODE_REPLICATE_VIOLATION" in failure.reason


@contextmanager
def dql_rpc_attempts(
    client,
    *,
    start_barrier=None,
    expected_fields=None,
    iterator=False,
    expected_nprobe=None,
    search_target=_DEFAULT_SEARCH_TARGET,
    hybrid_probes=None,
    disconnect=False,
):
    counts = Counter()
    first_failures = {}
    lock = Lock()
    originals = {}

    class ObservedCall:
        def __init__(self, call, method):
            self.call = call
            self.method = method

        def record(self, request):
            if self.method == "HybridSearch":
                expression = request.requests[0].dsl if request.requests else ""
            else:
                expression = request.dsl if hasattr(request, "dsl") else request.expr
            with lock:
                counts[expression] += 1
                attempt = counts[expression]
            if start_barrier is not None and attempt == 1:
                # Synchronize after the SDK has prepared each request, before dispatch.
                start_barrier.wait(timeout=10)
            # Neither a cancellation error nor the management snapshot carries the projection.
            if expected_fields is not None:
                assert sorted(request.output_fields) == sorted(expected_fields), (
                    request.output_fields,
                    expected_fields,
                )
            if self.method == "HybridSearch":
                _assert_hybrid_request(request, hybrid_probes)
            else:
                assert_dql_window(
                    request, iterator=iterator, expected_nprobe=expected_nprobe, search_target=search_target
                )
            return expression, attempt

        def __call__(self, request, *args, **kwargs):
            expression, attempt = self.record(request)
            try:
                response = self.call(request, *args, **kwargs)
            except grpc.RpcError as error:
                failure = dql_rpc_failure(attempt, error, kwargs.get("metadata"))
                with lock:
                    first_failures.setdefault((self.method, expression), failure)
                raise
            if isinstance(response, (milvus_pb2.SearchResults, milvus_pb2.QueryResults)):
                status = response.status
                if status.code or status.error_code:
                    failure = dql_rpc_failure(attempt, status, kwargs.get("metadata"))
                    with lock:
                        first_failures.setdefault((self.method, expression), failure)
                    return response
            if isinstance(response, milvus_pb2.SearchResults):
                # HybridSearch fuses branches per query. List reports their summed NQ.
                nq = request.requests[0].nq if hasattr(request, "requests") else request.nq
                assert_search_response_shape(response, nq, requested=request.output_fields)
            elif isinstance(response, milvus_pb2.QueryResults):
                assert not response.element_indices, "Unexpected element offsets in row-level Query"
                _assert_projected_fields(response.fields_data, requested=request.output_fields)
            return response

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
                setattr(stub, name, ObservedCall(call, name))
        yield counts
        # The disconnect case deliberately closes the client and releases its handler.
        if not disconnect:
            assert client._get_connection() is handler and handler._stub is stub, (
                "SDK replaced the monitored connection or stub; RPC attempt counts are incomplete"
            )
    except BaseException as original:
        # Recovery can fail or replace the stub before a second attempt is observed.
        for (method, expr), (attempt, detail, may_retry) in first_failures.items():
            if hasattr(original, "add_note") and (counts[expr] > attempt or may_retry):
                add_rpc_failure_note(original, f"First {method} RPC failure: {detail}")
        raise
    else:
        # Setup reads may recover without a single-attempt assertion.
        for (method, expr), (attempt, detail, _) in first_failures.items():
            if counts[expr] > attempt:
                test_log.warning("First %s RPC failure before retry: %s", method, detail)
    finally:
        # The local wrapper class can outlive the call until cyclic GC.
        hybrid_probes = None
        for name, call in originals.items():
            setattr(stub, name, call)


# External Parquet collections


_PARQUET_TRANSIENT_STATUS = (500, 502, 503, 504)


class _ParquetPool(urllib3.PoolManager):
    def urlopen(self, method, url, **kwargs):
        # A redirected HEAD or DELETE can confirm a different key or version.
        kwargs["redirect"] = False
        if method not in ("PUT", "DELETE"):
            return super().urlopen(method, url, **kwargs)
        version = parse_qs(urlsplit(url).query).get("versionId", [""])[0]
        if method == "PUT" or version in ("", "null"):
            # A replay can create a second version or delete a replacement object.
            kwargs["retries"] = False
        # Keep the status even when the server closes a denial response mid-body.
        kwargs["preload_content"] = False
        response = super().urlopen(method, url, **kwargs)
        try:
            if method == "PUT" and response.status in (401, 403):
                # A truncated denial body must not turn a rejected upload into a pending one.
                raise ServerError(f"Parquet PUT returned HTTP {response.status}", response.status)
            if response.status >= 400:
                if "application/xml" in response.headers.get("Content-Type", ""):
                    try:
                        raise S3Error.fromxml(response)
                    except (UnicodeDecodeError, ParseError, urllib3.exceptions.HTTPError):
                        pass
                raise ServerError(f"Parquet {method} returned HTTP {response.status}", response.status)
            if method == "PUT":
                if response.status != 200:
                    raise ServerError(f"Unexpected Parquet PUT status {response.status}", response.status)
                response.read(cache_content=True)
                return response
            if response.status != 204:
                raise ServerError(f"Unexpected Parquet DELETE status {response.status}", response.status)
            deleted = response.headers.get("x-amz-version-id")
            if response.headers.get("x-amz-delete-marker", "").lower() == "true" or (
                version and deleted and version != deleted
            ):
                raise _ParquetDeleteMismatch("Parquet DELETE did not confirm removal of the uploaded version")
            response.read(cache_content=True)
            return response
        finally:
            response.close()
            response.release_conn()


@pytest.fixture(scope="module")
def minio_env(request):
    track_dataset_fixture(request)
    cfg = get_minio_config(
        minio_host=request.config.getoption("--minio_host"),
        minio_bucket=request.config.getoption("--minio_bucket"),
    )
    # Keep MinIO 7.2.0 retry defaults for reads and immutable version deletes.
    pool = _ParquetPool(
        timeout=urllib3.Timeout(connect=300, read=300),
        maxsize=10,
        cert_reqs="CERT_REQUIRED",
        ca_certs=os.environ.get("SSL_CERT_FILE") or requests.certs.where(),
        # Let MinIO report the final HTTP status instead of an opaque MaxRetryError on rerun.
        retries=urllib3.Retry(
            total=5, backoff_factor=0.2, status_forcelist=_PARQUET_TRANSIENT_STATUS, raise_on_status=False
        ),
    )
    client = Minio(
        cfg["address"],
        access_key=cfg["access_key"],
        secret_key=cfg["secret_key"],
        secure=cfg["secure"],
        http_client=pool,
    )
    assert client.bucket_exists(cfg["bucket"]), f"MinIO bucket {cfg['bucket']} not accessible at {cfg['address']}"
    return client, cfg


def prepare_running_request_external_collection(setup, app, minio_env, kind):
    minio, config = minio_env
    collection = f"running_requests_external_{uuid4().hex}"
    prefix = f"external-e2e-core/{collection}"
    source = build_external_source(config, prefix)
    # Validate the server-facing URI before uploading to the separate MinIO endpoint.
    source.encode("utf-8")
    try:
        endpoint = urlsplit(source)
        port = endpoint.port
        if endpoint.netloc.startswith("["):
            IPv6Address(unquote(endpoint.hostname))
    except ValueError:
        raise ValueError("Invalid external source URL") from None
    # Proxy uses Go net/url. ASCII escapes in a host (except %25) differ from path escapes.
    if (
        not endpoint.hostname
        or port == 0
        or re.search(r"[?#\x00-\x1f\x7f]|%(?![0-9a-fA-F]{2})", source)
        or re.search(r"[ @\\^{}|`]|%(?!25|[89a-fA-F])", endpoint.netloc)
    ):
        raise ValueError("Invalid external source URL")
    dim = 512 if kind == "Query" else 128
    vectors = np.random.default_rng(1314).random((40_000, dim), dtype=np.float32)
    table = pa.table(
        {
            "id": pa.array(np.arange(len(vectors))),
            "embedding": pa.FixedSizeListArray.from_arrays(vectors.ravel(), list_size=dim),
        }
    )
    object_key = f"{prefix}/data.parquet"
    owner = uuid4().hex
    version_id = None
    uploaded = False
    collection_attempted = False
    create_rejected = False

    def delete_source(pending_collection):
        if collection_attempted:
            try:
                exists = app.has_collection(collection, timeout=10)
            except (TimeoutError, ConnectionError, MilvusException, grpc.RpcError) as error:
                if not _transient_cleanup_error(error, lookup=True):
                    raise
                CleanupFailures.record_error(object_key, error)
                exists = app.has_collection(collection, timeout=10)
            if exists is not False:
                raise RuntimeError(
                    f"External collection {collection} still exists; retained Parquet object {object_key}"
                )
            if pending_collection is not None:
                # A lost Drop reply is now reconciled, even if the object DELETE fails.
                CleanupFailures.pending.discard(pending_collection)
                CleanupFailures.cleanup_statuses.pop(pending_collection, None)
                setup.cleanup = remove_source
        if not verify_source():
            return
        try:
            minio.remove_object(config["bucket"], object_key, version_id=version_id)
        except (
            S3Error,
            ServerError,
            InvalidResponseError,
            urllib3.exceptions.ConnectTimeoutError,
            urllib3.exceptions.ReadTimeoutError,
            urllib3.exceptions.ProtocolError,
        ) as error:
            if version_id and version_id != "null":
                raise
            if isinstance(error, S3Error) and error.code == "AccessDenied":
                raise
            if (
                isinstance(error, (S3Error, ServerError, InvalidResponseError))
                and _storage_http_status(error) not in _PARQUET_TRANSIENT_STATUS
            ):
                raise
            # Replace the transport's blind retries with one ownership-checked recovery.
            CleanupFailures.record_error(object_key, error)
            if verify_source():
                minio.remove_object(config["bucket"], object_key, version_id=version_id)

    def verify_source():
        nonlocal uploaded, version_id
        # Unversioned keys and suspended buckets' null versions can be replaced between attempts.
        if not version_id or version_id == "null":
            deadline = monotonic() + 30
            while True:
                try:
                    info = minio.stat_object(config["bucket"], object_key, version_id=version_id)
                    if info.metadata.get("x-amz-meta-test-owner") != owner or (
                        version_id and info.version_id != version_id
                    ):
                        raise RuntimeError(f"Refusing to remove unowned Parquet object {object_key}")
                    version_id = info.version_id
                    uploaded = True
                    break
                except S3Error as error:
                    if _storage_http_status(error) != 404:
                        raise
                    if uploaded and error.code in ("NoSuchKey", "NoSuchVersion"):
                        headers = getattr(error.response, "headers", {})
                        if headers.get("x-amz-delete-marker", "").lower() == "true":
                            raise _ParquetDeleteMismatch(f"Delete marker hides Parquet object {object_key}") from error
                        return False
                    if error.code != "NoSuchKey":
                        raise
                    # A missing key cannot rule out a late commit of an unacknowledged PUT.
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        raise RuntimeError(f"Unresolved Parquet upload: {object_key}") from error
                    sleep(min(0.5, remaining))
        return True

    def remove_source(*, pending_collection=None, collection_status=None):
        # Until source cleanup starts, the collection record already tracks the retained key.
        setup.resources.add(object_key)
        CleanupFailures.pending.add(object_key)
        try:
            delete_source(pending_collection)
        except Exception as error:
            # A rerun may replace all teardown errors with the remaining object
            # names. Keep the reconciled Drop status with its own source.
            prior = collection_status if pending_collection not in CleanupFailures.pending else None
            setup.stopped = CleanupFailures.record_error(object_key, error, prior_status=prior)
            CleanupFailures.note_unresolved(object_key, error)
            raise
        CleanupFailures.pending.discard(object_key)
        CleanupFailures.cleanup_statuses.pop(object_key, None)
        setup.cleanup = None

    def cleanup_external():
        if not collection_attempted or create_rejected:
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
            # Trim spare BytesIO capacity so CPython can share the full read with MinIO.
            size = len(data.getvalue())
            data.seek(0)
            outer_error = id(sys.exc_info()[1])
            try:
                # A single PUT avoids orphaned parts and Abort masking the original upload failure.
                upload = minio.put_object(
                    config["bucket"],
                    object_key,
                    data,
                    length=size,
                    part_size=max(size, 5 * 1024 * 1024),
                    content_type="application/octet-stream",
                    metadata={"Test-Owner": owner},
                )
            except Exception as error:
                # This PUT cannot redirect or retry. Keep ambiguous write and read failures pending.
                if (
                    _storage_http_status(error) in (401, 403)
                    or isinstance(error, urllib3.exceptions.ConnectTimeoutError)
                    or (
                        isinstance(error, urllib3.exceptions.SSLError)
                        and error.args
                        and isinstance(error.args[0], (SSLCertVerificationError, CertificateError))
                    )
                ):
                    setup.cleanup = None
                # Retain the failure chain without pinning the full PUT body in SDK frames.
                pending = [error]
                seen = {outer_error}
                while pending:
                    failure = pending.pop()
                    if failure is not None and id(failure) not in seen:
                        seen.add(id(failure))
                        traceback.clear_frames(failure.__traceback__)
                        pending.extend((failure.__cause__, failure.__context__))
                raise
            version_id = upload.version_id
            uploaded = True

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

        def mark_create_rejected(*, check_owner=False):
            nonlocal create_rejected
            create_rejected = not check_owner
            setup.create_resolved = check_owner

        ddl_once(
            app,
            "create_collection",
            collection,
            schema=schema,
            timeout=90,
            on_send=mark_collection_attempted,
            on_reject=mark_create_rejected,
        )
        setup.create_resolved = True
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
            assert progress.external_source == source, "Refresh used an unexpected external source"
            assert 0 <= sdk_int64(progress.progress) <= 100, progress.progress
            if progress.state == "RefreshCompleted":
                assert progress.progress == 100, progress.progress
                break
            assert progress.state in ("RefreshPending", "RefreshInProgress"), progress.state
            sleep(1)
        else:
            pytest.fail("External Parquet refresh did not finish within 180 seconds")

        indexes = app.prepare_index_params()
        indexes.add_index("embedding", index_type="FLAT", metric_type="L2")
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        with dql_rpc_attempts(app):
            (count,) = app.query(
                collection, filter="", output_fields=["count(*)"], consistency_level="Strong", timeout=30
            )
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
    # InsertCnt counts submitted rows. Check the row outcomes and explicit keys independently.
    assert result.err_count == 0, (collection, result.err_count)
    assert result.succ_count == len(rows) and set(result.succ_index) == set(range(len(rows))), collection
    assert len(result.primary_keys) == len(rows), collection
    assert {sdk_int64(pk) for pk in result.primary_keys} == {row["id"] for row in rows}, collection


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

    ddl_once(
        app,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=60,
        on_send=arm_cleanup,
        on_reject=setup.reject_collection,
    )
    setup.create_resolved = True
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
    collection = CleanupFailures.new_dataset_collection(request, "struct")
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

    ddl_once(
        app,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=90,
        on_send=arm_cleanup,
        on_reject=setup.reject_collection,
    )
    setup.create_resolved = True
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


def rest_int64_decoder():
    """Without an explicit header the proxy selects one encoding per response."""
    wire_type = None

    def decode(value):
        nonlocal wire_type
        if wire_type is None:
            wire_type = type(value)
        assert type(value) is wire_type and wire_type in (int, str), f"Invalid REST Int64 encoding: {value!r}"
        if wire_type is str:
            assert re.fullmatch(r"0|-?[1-9][0-9]{0,18}", value), f"Invalid REST Int64 value: {value!r}"
            value = int(value)
        return sdk_int64(value)

    return decode


def assert_struct_query_rows(rows, expected_ids, embeddings, *, decode_int64=sdk_int64):
    ids = [decode_int64(row["id"]) for row in rows]
    assert sorted(ids) == expected_ids
    for pk, row in zip(ids, rows):
        chunks = row["chunks"]
        if decode_int64 is not sdk_int64:
            assert row.keys() == {"id", "chunks"}, pk
            assert all(item.keys() == {"value", "embedding"} for item in chunks), pk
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

        yield cached_dataset(resources.callback, build, request=request)


@pytest.fixture
def indexed_search(request, indexed_searches):
    return indexed_searches(request.param)


def assert_indexed_segments(app, collection, index_type, *, row_count, metric_type, nlist=None):
    # PyMilvus fills segment.collection_name from the request. Compare server IDs instead.
    info = app.describe_collection(collection, timeout=10)
    assert info["collection_name"] == collection and sdk_int64(info["collection_id"]) > 0, collection
    # MilvusClient.list_indexes strips indexID. Use the same connection and database context.
    indexes = app._get_connection().list_indexes(collection, context=app._generate_call_context(), timeout=10)
    (index,) = [item for item in indexes if item.field_name == "vector"]
    assert index.indexID > 0 and index.index_name == "vector", index
    # Sparse IP and BM25 share an index type. Exact IVF ranking assumes every list is probed.
    expected = {"index_type": index_type, "metric_type": metric_type}
    if nlist is not None:
        expected["nlist"] = str(nlist)
    for key, value in expected.items():
        assert {param.value for param in index.params if param.key == key} == {value}, (key, value, index)
    assert index.state == IndexState.Finished, index
    assert index.total_rows == index.indexed_rows == row_count and index.pending_index_rows == 0, index
    segments = app.list_loaded_segments(collection, timeout=10)
    # QueryView excludes internal PK indexes. These fixtures create just one public index.
    segment_ids = set()
    loaded_rows = 0
    for segment in segments:
        segment_id = sdk_int64(segment.segment_id)
        assert segment_id > 0 and segment_id not in segment_ids, segment
        segment_ids.add(segment_id)
        rows = sdk_int64(segment.num_rows)
        assert rows >= 0, segment
        loaded_rows += rows
        assert sdk_int64(segment.collection_id) == info["collection_id"] and segment.state_name == "Sealed", segment
        assert sdk_int64(segment.index_id) == index.indexID, segment
        # The physical artifact type takes precedence over the logical name when present.
        assert segment.index_name in (index_type, index.index_name), segment
    assert loaded_rows == row_count, (collection, row_count, loaded_rows)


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

    ddl_once(
        target,
        "create_collection",
        collection,
        schema=schema,
        consistency_level="Strong",
        timeout=120,
        on_send=arm_cleanup,
        on_reject=setup.reject_collection,
    )
    setup.create_resolved = True
    input_field = "text" if path == "bm25" else "vector"
    for first in range(0, row_count, 5000):
        data = samples(min(5000, row_count - first))
        rows = [{"id": first + i, input_field: value} for i, value in enumerate(data)]
        insert_checked_batch(target, collection, rows)
        del rows, data
    target.flush(collection, timeout=120)
    indexes = target.prepare_index_params()
    nlist = INDEXED_IVF_NLIST if path == "ivf" else None
    indexes.add_index("vector", index_type=index, metric_type=metric, params={"nlist": nlist} if nlist else {})
    target.create_index(collection, indexes, timeout=120)
    target.load_collection(collection, timeout=120)
    assert_indexed_segments(target, collection, index, row_count=row_count, metric_type=metric, nlist=nlist)

    def invoke(client, data, *, filter_expr="", client_request_id=None):
        return client.search(
            collection,
            data,
            anns_field="vector",
            client_request_id=client_request_id,
            limit=TOPK,
            filter=filter_expr,
            search_params={"metric_type": metric, "params": {"nprobe": nlist} if nlist else {}},
            timeout=DQL_TIMEOUT,
        )

    vectors = samples(nq)
    if path == "sparse":
        # Exercise more posting lists per query so mmap and cached searches
        # leave time for the management client to observe the request.
        vectors = [{**{dim: 1.0 / (dim + 1) for dim in range(1, 64)}, **vector} for vector in vectors]
    return path, collection, target, operator, vectors, invoke


def assert_ranked_control(actual, baseline, vectors, *, descending, eligible):
    """Compare two rankings already checked independently against the stored vectors."""
    assert len(actual) == len(baseline) == len(vectors)
    for hits, expected in zip(actual, baseline):
        assert all(eligible(hit["id"]) for hit in expected), expected
        assert all(eligible(hit["id"]) for hit in hits), hits
        scores = [search_distance(hit) for hit in hits]
        expected_scores = [search_distance(hit) for hit in expected]
        assert len(scores) == len(expected_scores) == TOPK
        assert scores == sorted(scores, reverse=descending)
        assert scores == pytest.approx(expected_scores)
        expected_by_id = {hit["id"]: hit["distance"] for hit in expected}
        assert len(expected_by_id) == TOPK, expected
        cutoff = expected_scores[-1]
        for hit in hits:
            # Only a cutoff tie can introduce a different ID. No extra Search is needed.
            assert hit["distance"] == pytest.approx(expected_by_id.get(hit["id"], cutoff)), hit
        ids = {hit["id"] for hit in hits}
        assert len(ids) == TOPK
        assert {hit["id"] for hit in expected if hit["distance"] != cutoff} <= ids
