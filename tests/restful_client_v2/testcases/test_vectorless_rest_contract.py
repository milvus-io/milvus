"""REST v2 scalar collection contract and FLAT/L2 positive control."""

import json
import math
import os
import re
import socket
import ssl
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import copy
from functools import wraps
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import requests
from api.milvus import CollectionClient, IndexClient, VectorClient
from requests import Request
from requests.exceptions import RequestException
from tenacity import retry, retry_if_exception_type, retry_if_not_exception_type, stop_after_attempt
from urllib3.exceptions import SSLError as UrllibSSLError
from urllib3.util import Timeout
from utils.constant import CaseLabel
from utils.utils import gen_collection_name

_MISSING_FLAT_TRACE = "Missing fresh FLAT Mix trigger in VECTORLESS_COORD_TRACE_FILE"


class _MixScopeTimeout(AssertionError):
    """Only expose local phase labels and numeric segment IDs to the failure report."""

    def __init__(self, phase, expected, physical, serving):
        def ids(values):
            return sorted(v for v in values if type(v) is int)[:16]

        super().__init__(f"{phase} expected={ids(expected)} physical={ids(physical)} serving={ids(serving)}")


def _failure_location(exc):
    frame = exc.__traceback__
    while (
        frame.tb_next
        and frame.tb_next.tb_frame.f_code.co_filename == __file__
        and frame.tb_next.tb_frame.f_code not in (_require_success.__code__, _require_code.__code__)
    ):
        frame = frame.tb_next
    error = type(exc).__name__
    if isinstance(exc, _MixScopeTimeout):
        error += f" {exc}"
    elif isinstance(exc, _RestHTTPStatusError):
        error += f" HTTP {exc.status_code}"
    elif isinstance(exc, AssertionError) and exc.args:
        detail = exc.args[0]
        if type(detail) is str and detail == _MISSING_FLAT_TRACE:
            error += f" {_MISSING_FLAT_TRACE}"
        elif isinstance(detail, dict) and type(detail.get("code")) is int:
            error += f" code={detail['code']}"
            if type(detail.get("expected")) is int:
                error += f" expected={detail['expected']}"
    return f"{frame.tb_frame.f_code.co_name}:{frame.tb_lineno} ({error})"


class _ConcurrentRequestError(AssertionError):
    pass


class _DropReconciliationError(AssertionError):
    def __init__(self, acknowledgement, verification):
        super().__init__(f"{_failure_location(acknowledgement)} and {_failure_location(verification)}")


def _safe_report(func):
    # Keep raw replies and exceptions available to validation and reconciliation,
    # but never expose their tracebacks, request headers or locals to pytest.
    @wraps(func)
    def run(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except (Exception, pytest.fail.Exception) as exc:
            location = (
                str(exc)
                if isinstance(exc, (_DropReconciliationError, _ConcurrentRequestError))
                else _failure_location(exc)
            )
        pytest.fail(f"{func.__name__} failed at {location}", pytrace=False)

    return run


def _code(reply):
    code = reply["code"]
    assert type(code) is int, reply
    return code


def _require_success(reply):
    # pytest rewrites assert messages into text. Retain only the numeric code.
    _require_code(reply, 0)


def _require_code(reply, expected):
    code = _code(reply)
    if code != expected:
        raise AssertionError({"code": code, "expected": expected})


def _error_message(reply):
    message = reply["message"]
    assert type(message) is str and message.strip(), reply
    # The HTTP response was already decoded. Reject a second JSON envelope.
    try:
        json.loads(message)
    except json.JSONDecodeError:
        return message
    pytest.fail(f"Expected a plain error message, got JSON: {message!r}")


def _service_busy(reply, code):
    # Code 1 is also used for unrelated failures. Require the server's readiness reason.
    return code == 4 or (code == 1 and _error_message(reply).endswith("service not ready"))


def _has_reason(message, reason):
    # Allow server context around the reason, but never match a different field or collection by prefix.
    return re.search(r"(?<!\w)" + re.escape(reason) + r"(?!\w)", message) is not None


def _assert_missing_collection(message, name):
    missing = f"[collection={name}]"
    if not any(
        _has_reason(message, prefix + missing)
        for prefix in (
            "can't find collection[database=default]",
            "collection not found[database=default]",
            "collection not found",
        )
    ):
        raise AssertionError({"code": 100, "reason": "unconfirmed collection identity"})


def _assert_field_rejection(reply, reason):
    _require_code(reply, 1100)
    assert _has_reason(_error_message(reply), reason), reply


def _checked_fields(desc, collection_name, *, function_output=None):
    assert desc["collectionName"] == collection_name and desc["consistencyLevel"] == "Strong", desc
    assert desc["autoId"] is False and desc["enableDynamicField"] is False, desc
    assert desc["structFields"] == [], desc
    if function_output is None:
        assert desc["functions"] == [], desc
    fields = desc["fields"]
    by_name = {field["name"]: field for field in fields}
    assert len(by_name) == len(fields), fields
    ids = set()
    for name, field in by_name.items():
        fid = field["id"]
        assert type(fid) is int and fid > 0 and fid not in ids, field
        ids.add(fid)
        assert field.get("isFunctionOutput", False) is (name == function_output), field
        assert field["primaryKey"] is (name == "id") and type(field["nullable"]) is bool, field
        assert field["partitionKey"] is False and field["clusteringKey"] is False and field["autoId"] is False, field
    return by_name


def _assert_dimension(field, expected):
    params = field.get("params", [])
    assert type(params) is list, field
    dims = [param["value"] for param in params if param["key"] == "dim"]
    assert dims == ([] if expected is None else [expected]), field


def _assert_int_list(actual, expected):
    assert actual == expected and all(type(value) is int for value in actual), actual


# VectorClient requests JSON numbers for Int64. Casting would hide fractional IDs and booleans.
def _row_values(row):
    pk, score = row["id"], row["score"]
    assert type(pk) is int and (score is None or type(score) is int), row
    return pk, score


def _check_vector_rows(reply, expected):
    """Match the stored values independently of search scores and result order."""
    _require_success(reply)
    assert len(reply["data"]) == len(expected)
    seen = set()
    for row in reply["data"]:
        assert set(row) == {"id", "score", "emb"}, row
        pk, score = _row_values(row)
        assert pk in expected and pk not in seen, row
        seen.add(pk)
        assert (score, row["emb"]) == expected[pk], row
        vector = row["emb"]
        if isinstance(vector, (list, dict)):
            values = vector.values() if isinstance(vector, dict) else vector
            assert all(type(value) in (int, float) for value in values), row


def _score_hits(reply, topks):
    """Check every query group and the exact projection requested by score searches."""
    _require_success(reply)
    _assert_int_list(reply["topks"], topks)
    hits = reply["data"]
    assert type(hits) is list and len(hits) == sum(topks), reply
    for hit in hits:
        assert set(hit) == {"id", "score", "distance"}, hit
        assert type(hit["distance"]) in (int, float), hit
    return [_row_values(hit) for hit in hits]


def _verify_write(response, operation, expected_ids):
    _require_success(response)
    count = response["data"][f"{operation}Count"]
    assert type(count) is int and count == len(expected_ids), response
    _assert_int_list(response["data"][f"{operation}Ids"], expected_ids)


class _RestHTTPStatusError(AssertionError):
    def __init__(self, status_code, message):
        super().__init__(message)
        self.status_code = status_code


class _DeadlineAdapter(requests.adapters.HTTPAdapter):
    """One private session per call. Bound status line, headers and body with one deadline."""

    deadline = None
    expired = False
    overlap = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.sent = False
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
                assert not adapter.sent, "Repeated REST dispatch within one attempt"
                # DNS and TLS setup can exhaust the budget before the first application byte.
                if self.sock is None:
                    self.connect()
                if adapter.overlap is not None:
                    barrier, interval = adapter.overlap
                    barrier.wait(timeout=max(0, min(10, adapter.deadline - time.monotonic())))
                remaining = adapter.deadline - time.monotonic()
                if remaining <= 0:
                    from urllib3.exceptions import ConnectTimeoutError

                    raise ConnectTimeoutError("Deadline exceeded before dispatch")
                self.timeout = remaining
                self.sock.settimeout(remaining)
                if adapter.overlap is not None:
                    assert not interval
                # A failed DNS lookup, TCP connection or TLS handshake cannot have created a collection.
                # Register immediately before sending, including a send that loses its reply.
                if adapter.before_send is not None:
                    adapter.before_send()
                adapter.sent = True
                super().request(*args, **kwargs)
                if adapter.overlap is not None:
                    # Exclude time blocked before the request body was sent.
                    interval.append(time.monotonic())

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

                worker = threading.Thread(target=interrupt, name="rest-response-deadline")
                worker.start()
                adapter.worker = worker
                if adapter.overlap is not None:
                    # The final status is enough to end the RPC window. Slow headers must not extend it.
                    interval = adapter.overlap[1]

                    class TimedResponse(self.response_class):
                        def _read_status(self):
                            version, status, reason = super()._read_status()
                            if status >= 200:
                                interval.append(time.monotonic())
                            return version, status, reason

                    self.response_class = TimedResponse
                return super().getresponse()

        pool.ConnectionCls = Connection
        return pool

    def close(self):
        self.finished.set()
        if self.worker is not None:
            self.worker.join()
        super().close()


def _verified_post(url, *, deadline=None, overlap=None, before_send=None, **kwargs):
    def check_status(response, **_):
        # Requests can fail while reading the body after receiving a definitive HTTP status.
        if response.status_code != 200:
            try:
                response.close()
            finally:
                raise _RestHTTPStatusError(response.status_code, "REST request failed")

    adapter = _DeadlineAdapter()
    adapter.deadline = deadline
    adapter.overlap = overlap
    adapter.before_send = before_send
    try:
        with requests.Session() as session:
            session.mount(urlsplit(url).scheme + "://", adapter)
            with session.post(url, verify=True, hooks={"response": check_status}, stream=True, **kwargs) as response:
                _ = response.content
                if deadline is not None and time.monotonic() >= deadline:
                    raise requests.ReadTimeout("REST response deadline expired")
                return response
    except requests.exceptions.ProxyError as exc:
        # urllib3 wraps proxy TLS failures as MaxRetryError -> ProxyError -> SSLError.
        cause = exc.args[0] if exc.args else None
        proxy = getattr(cause, "reason", cause)
        original = getattr(proxy, "original_error", None)
        if isinstance(original, (ssl.SSLError, UrllibSSLError)):
            raise requests.exceptions.SSLError("REST proxy TLS failed") from None
        # http.client reports a denied HTTPS CONNECT as OSError, not an HTTP response.
        if isinstance(original, OSError):
            denied = re.match(r"Tunnel connection failed: (401|403|407)\b", str(original))
            if denied:
                raise _RestHTTPStatusError(int(denied[1]), "REST proxy denied CONNECT") from None
        raise
    except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as exc:
        if adapter.expired and not isinstance(exc, requests.exceptions.SSLError):
            raise requests.ReadTimeout("REST response deadline expired") from None
        raise


_REST_REQUEST_TIMEOUT = 120


def _single_send(client, *, deadline=None, cleanup=False, preserve_reply=False, before_send=None, overlap=None):
    writer = copy(client)
    # A shorter poll deadline must never extend the budget for the whole test.
    budget = getattr(client, "cleanup_deadline" if cleanup else "case_deadline", None)
    if budget is not None:
        deadline = budget if deadline is None else min(budget, deadline)

    def post(url, headers=None, data=None, params=None):
        # Both Tenacity and 307/308 redirects can replay a mutation after it reached the server.
        headers = dict(writer.update_headers() if headers is None else headers)
        if not writer.api_key:
            headers.pop("Authorization", None)
        # The server falls back to the DB-Name header when SDK helpers omit the default DB.
        # Always verify ownership and send mutations against the same database as Drop.
        if isinstance(data, dict) and "collectionName" in data:
            assert data.get("dbName", "default") == "default", "Unexpected REST database"
            data = {"dbName": "default", **data}
        body = json.dumps(data, allow_nan=False)
        start = time.monotonic()
        end = start + _REST_REQUEST_TIMEOUT
        if deadline is not None:
            end = min(end, deadline)
        assert end > start, "REST deadline exceeded before request"
        timeout = Timeout(total=end - start)
        response = _verified_post(
            url,
            before_send=before_send,
            headers=headers,
            auth=lambda request: request,  # Disable implicit .netrc credentials.
            data=body,
            params=params,
            allow_redirects=False,
            timeout=timeout,
            deadline=end,
            overlap=overlap,
        )
        if budget is not None and not cleanup and not preserve_reply:
            assert time.monotonic() < budget, "REST case deadline exceeded"
        return response

    writer.post = post
    return writer


def _read_client(client, *, deadline=None):
    # Match the suite's connection retry policy. Mutations replace post via _single_send.
    reader = copy(client)
    transient = retry_if_exception_type(requests.ConnectionError) & retry_if_not_exception_type(
        requests.exceptions.SSLError
    )
    retry_read = retry(retry=transient, stop=stop_after_attempt(3))

    def post(url, *args, **kwargs):
        # Reads and mutations both use POST. Only observation routes may be replayed.
        route = urlsplit(url).path.rpartition("/v2/vectordb/")[2]
        assert route in {
            "collections/describe",
            "collections/get_compaction_state",
            "collections/get_load_state",
            "entities/advanced_search",
            "entities/get",
            "entities/hybrid_search",
            "entities/query",
            "entities/search",
            "indexes/describe",
            "indexes/list",
        }, "Unexpected route on retrying REST client"
        # A reader may serve many polls. Only attempts of the same POST share this deadline.
        end = time.monotonic() + _REST_REQUEST_TIMEOUT
        if deadline is not None:
            end = min(end, deadline)
        send = _single_send(reader, deadline=end).post
        return retry_read(send)(url, *args, **kwargs)

    reader.post = post
    return reader


_SETTLED_CREATE_CODES = (8, 102, 105, 107, 800, 1100, 1101, 1102, 1400, 1401, 1701, 1800, 1801, 1802, 1803, 1806)
_pending_rest_drop = pytest.StashKey[dict]()


def _mix_timeout(deadline):
    if deadline is None:
        return 10
    remaining = deadline - time.monotonic()
    assert remaining > 0, "Mix observation deadline expired"
    return min(10, remaining)


def _mix_read(operation, target, deadline):
    import grpc
    from pymilvus.exceptions import MilvusException
    from pymilvus.grpc_gen import common_pb2

    # A numeric timeout makes PyMilvus retry even with retry_times=0. Keep the
    # observer's channel and DB, but control each read on a private handler copy.
    reader = copy(operation.__self__)
    handler = copy(reader._get_connection())
    method = {
        "list_persistent_segments": "get_persistent_segment_infos",
        "list_loaded_segments": "get_query_segment_info",
        "get_compaction_plans": "get_compaction_plans",
        "list_compaction_tasks": "get_compaction_tasks",
        "describe_collection": "describe_collection",
    }[operation.__name__]
    single = getattr(handler, method).__wrapped__
    setattr(handler, method, single.__get__(handler))
    reader._handler = handler
    if operation.__name__ != "get_compaction_plans":
        limit = time.monotonic() + 10
        deadline = min(deadline, limit) if deadline is not None else limit
    for attempt in range(3):
        remaining = deadline - time.monotonic()
        assert remaining > 0, (target, "Mix read deadline expired")
        try:
            result = getattr(reader, operation.__name__)(target, timeout=remaining)
        except (grpc.RpcError, MilvusException) as exc:
            transient = (
                exc.code() == grpc.StatusCode.UNAVAILABLE
                if isinstance(exc, grpc.RpcError)
                else exc.code == 8 or exc.compatible_code == common_pb2.RateLimit
            )
            if not transient or attempt == 2 or deadline - time.monotonic() <= 0.1:
                raise
            time.sleep(0.1)
        else:
            assert time.monotonic() < deadline, (target, "Late Mix read")
            return result


def _mix_segments(client, name, deadline):
    from pymilvus.exceptions import MilvusException
    from pymilvus.grpc_gen import common_pb2

    # A source may retire between the proxy's ID lookup and the metadata read.
    deadline = min(deadline, time.monotonic() + 10)
    for attempt in range(3):
        try:
            segments = _mix_read(client.list_persistent_segments, name, deadline)
            assert len({s.segment_id for s in segments}) == len(segments), segments
            return segments
        except MilvusException as exc:
            missing = exc.code == 600 or exc.compatible_code == common_pb2.SegmentNotFound
            if (
                not missing
                or "segment not found" not in exc.message.lower()
                or attempt == 2
                or deadline - time.monotonic() <= 0.1
            ):
                raise
            time.sleep(0.1)


def _observe_mix_plans(plans, identities, terminal):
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
        if item.plan_id not in terminal and (item.state.name not in {"Completed", "Cleaned"} or item.failure_reason):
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


def _mix_snapshot(segments):
    return {
        s.segment_id: (s.partition_id, s.insert_channel, s.num_rows, tuple(sorted(s.compaction_from)), s.is_sorted)
        for s in segments
    }


def _manual_rewrites(plans, cid, expected, targets):
    # REST cannot pin segment IDs. Follow only proven one-to-one replacements of the sampled inputs.
    assert len({p.plan_id for p in plans}) == len(plans), plans
    rewrites = {}
    for plan in plans:
        kind = plan.compaction_type.name
        if (
            plan.collection_id != cid
            or kind not in {"SortCompaction", "BumpSchemaVersionCompaction"}
            or plan.state.name not in {"Completed", "Cleaned"}
            or plan.failure_reason
        ):
            continue
        assert len(plan.sources) == 1 and plan.sources[0] > 0, plan
        source = plan.sources[0]
        if source == plan.target and kind == "BumpSchemaVersionCompaction":
            continue
        assert source not in rewrites and plan.target != source, plan
        rewrites[source] = plan
    resolved = {}
    seen = set()
    for sid, info in expected.items():
        while sid in rewrites:
            plan = rewrites[sid]
            assert sid not in seen and plan.trigger_id > 0 and plan.plan_id > 0, plan
            seen.add(sid)
            assert plan.target > 0 and list(plan.targets) == [plan.target], plan
            assert info[:2] == (plan.partition_id, plan.channel), plan
            sorting = plan.compaction_type.name == "SortCompaction"
            assert not (sorting and info[4]), plan
            info = (*info[:3], (sid,), sorting or info[4])
            sid = plan.target
        assert sid not in resolved, sid
        resolved[sid] = info
    return resolved if resolved.keys() == targets else None


def _manual_outputs(
    observer, name, deadline, expected, segments, producers=None, *, allow_new=False, allow_deletes=False
):
    # Check the actual serving generation. Sort may publish with Mix or replace its output afterwards.
    current = {s.segment_id for s in segments}
    if allow_new:
        # Both callers flush exactly one new row after the previous Mix.
        extra = [s for s in segments if s.segment_id not in expected and expected.keys().isdisjoint(s.compaction_from)]
        if len(extra) != 1 or extra[0].num_rows != 1:
            return False
        retired = {source for output in expected.values() for source in output[3]}
        if extra[0].segment_id in retired or not retired.isdisjoint(extra[0].compaction_from):
            return False
        segments = [s for s in segments if s is not extra[0]]
    if len(segments) != len(expected):
        return False
    if not producers:
        actual = _mix_snapshot(segments)
        if actual.keys() != expected.keys():
            history = _mix_read(observer.list_compaction_tasks, name, deadline).plans
            resolved = _manual_rewrites(history, segments[0].collection_id, expected, actual.keys())
            if resolved is None:
                return False
        else:
            resolved = expected
        for sid, info in actual.items():
            prior = resolved[sid]
            assert info[:2] == prior[:2] and info[3:] == prior[3:], info
            if allow_deletes and sid not in expected:
                assert info[2] <= prior[2], info
            else:
                assert info[2] == prior[2], info
        return True
    history = _mix_read(observer.list_compaction_tasks, name, deadline).plans
    owners = {source: p.plan_id for p in producers.values() for source in p.sources}
    for task in history:
        if task.state.name in {"Completed", "Cleaned"} and not task.failure_reason and task.targets:
            for source in set(task.sources) - set(task.targets):
                assert owners.setdefault(source, task.plan_id) == task.plan_id, task
    seen = set()
    for seg in segments:
        sid = seg.segment_id
        if sid not in expected:
            if len(seg.compaction_from) != 1:
                return False
            [sid] = seg.compaction_from
        if sid not in expected or sid in seen:
            return False
        seen.add(sid)
        route = (seg.partition_id, seg.insert_channel)
        assert expected[sid][:2] == route, seg
        if sid == seg.segment_id and sorted(seg.compaction_from) == sorted(producers[sid].sources):
            assert not any(p.compaction_type.name == "SortCompaction" and sid in p.targets for p in history), seg
            if expected[sid][2]:
                assert not seg.is_sorted, seg
            continue
        assert len(seg.compaction_from) == 1, seg
        [parent] = seg.compaction_from
        assert parent > 0 and parent not in current, seg
        if sid == seg.segment_id:
            assert parent not in expected and all(parent not in p.sources for p in producers.values()), seg
        rewrites = [
            p
            for p in history
            if p.compaction_type.name == "SortCompaction"
            and seg.segment_id in p.targets
            and seg.segment_id not in p.sources
        ]
        if not rewrites:
            return False
        [rewrite] = rewrites
        if rewrite.state.name == "MetaSaved" and not rewrite.failure_reason:
            return False
        assert rewrite.state.name in ("Completed", "Cleaned") and not rewrite.failure_reason, rewrite
        assert rewrite.plan_id > 0 and rewrite.trigger_id > 0 and rewrite.collection_id == seg.collection_id, rewrite
        assert (rewrite.partition_id, rewrite.channel) == route and list(rewrite.sources) == [parent], rewrite
        assert rewrite.target == seg.segment_id and list(rewrite.targets) == [seg.segment_id], rewrite
        assert seg.is_sorted, seg
    return True


def _mix_serving(loaded, physical):
    rows = {s.segment_id: (s.num_rows, s.is_sorted) for s in physical if s.state_name == "Flushed"}
    sealed = [s for s in loaded if s.state_name == "Sealed"]
    for segment in sealed:
        if segment.segment_id in rows:
            assert (segment.num_rows, segment.is_sorted) == rows[segment.segment_id], segment
    return {(s.collection_id, s.partition_id, s.segment_id) for s in sealed}


def _wait_mix_scope(
    case,
    name,
    cid,
    deadline,
    expected=None,
    *,
    minimum=1,
    allow_new=False,
    allow_deletes=False,
    producers=None,
    expected_rows=None,
):
    observer = case._mix_observer(timeout=_mix_timeout(deadline))
    try:
        previous = None
        stable_since = 0.0
        current, serving = {}, set()
        while time.monotonic() < deadline:
            physical = _mix_segments(observer, name, deadline)
            segments = [s for s in physical if s.level_name == "L1"]
            assert all(s.collection_id == cid and s.partition_id > 0 and s.insert_channel for s in segments)
            current = {s.segment_id: (s.partition_id, s.insert_channel) for s in segments}
            loaded = _mix_read(observer.list_loaded_segments, name, deadline)
            serving = _mix_serving(loaded, segments)
            if (
                len(current) >= minimum
                and all(s.state_name == "Flushed" for s in segments)
                and serving == {(cid, s.partition_id, s.segment_id) for s in segments}
            ):
                sample = _mix_snapshot(segments)
                matches = True
                if expected:
                    # Read task history only once the same output has been observed twice.
                    matches = (producers and sample != previous) or _manual_outputs(
                        observer,
                        name,
                        deadline,
                        expected,
                        segments,
                        producers,
                        allow_new=allow_new,
                        allow_deletes=allow_deletes,
                    )
                    if matches and expected_rows is not None and (sample == previous or current == expected):
                        assert len(physical) == len(segments) and sum(s.num_rows for s in physical) == expected_rows, (
                            physical
                        )
                if not matches:
                    previous = None
                elif sample == previous:
                    assert len(set(current.values())) == 1 and time.monotonic() < deadline
                    # REST cannot pin source IDs. An unsorted L1 may still lack its private PK index.
                    if (allow_new or allow_deletes) and not all(s.is_sorted for s in segments):
                        left = stable_since + 20 - time.monotonic()
                        if left > 0:
                            time.sleep(min(2, left, max(0, deadline - time.monotonic())))
                            continue
                    return sample
                else:
                    previous = sample
                    stable_since = time.monotonic()
            else:
                previous = None
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
        if producers:
            phase = "publish"
        elif allow_deletes:
            phase = "delete inputs"
        elif allow_new:
            phase = "append inputs" if expected else "initial inputs"
        else:
            phase = "reload"
        raise _MixScopeTimeout(phase, expected or (), current, (sid for _, _, sid in serving))
    finally:
        observer.close()


def _observe_mix(case, name, collection_id, job, completed, merge_targets, deadline, expected_rows=None):
    # REST exposes aggregate counters only. Read the same job and its persisted outputs via gRPC.

    deadline = min(deadline, case.collection_client.case_deadline or deadline)

    def remaining():
        budget = deadline - time.monotonic()
        assert budget > 0, (job, "Mix observation timed out")
        return budget

    client = case._mix_observer(timeout=remaining())
    try:
        result = _mix_read(client.get_compaction_plans, job, deadline)
        assert result.state.name == "Completed" and len(result.plans) == completed > 0, result
        actual = {sid for p in result.plans for sid in p.sources}
        inputs = merge_targets
        if actual != inputs.keys():
            assert len(actual) == len(inputs), result
            # Observe a racing rewrite without ever resubmitting a successful Compact.
            rewrite_deadline = min(deadline, time.monotonic() + 10)
            identities, terminal = {}, {}
            while True:
                plans = _observe_mix_plans(
                    _mix_read(client.list_compaction_tasks, name, rewrite_deadline).plans, identities, terminal
                )
                inputs = _manual_rewrites(plans, collection_id, merge_targets, actual)
                if inputs is not None:
                    break
                left = rewrite_deadline - time.monotonic()
                assert left > 0, (job, "Unconfirmed Mix input replacement", actual)
                time.sleep(min(0.25, left))
    finally:
        client.close()
    remaining()
    plan_ids = {plan.plan_id for plan in result.plans}
    assert len(plan_ids) == completed, result
    sources, targets = set(), set()
    for plan in result.plans:
        assert plan.plan_id > 0 and plan.trigger_id == job and plan.collection_id == collection_id, plan
        assert plan.compaction_type.name == "MixCompaction" and plan.partition_id > 0 and plan.channel, plan
        assert plan.state.name in {"Completed", "Cleaned"} and not plan.failure_reason, plan
        # A delete adds no L1 segment. A single-source rewrite must consume the previous Mix output.
        assert len(plan.sources) >= 2 or (len(plan.sources) == 1 and set(plan.sources) == inputs.keys()), plan
        assert plan.targets and plan.target == plan.targets[0], plan
        assert set(plan.sources) <= inputs.keys(), plan
        for sid in plan.sources:
            assert inputs[sid][:2] == (plan.partition_id, plan.channel), plan
        for ids, seen in ((plan.sources, sources), (plan.targets, targets)):
            assert len(set(ids)) == len(ids) and seen.isdisjoint(ids) and min(ids) > 0, plan
            seen.update(ids)
    assert targets.isdisjoint(inputs) and sources == inputs.keys(), (inputs, sources, targets)
    if expected_rows is not None:
        assert len(targets) == 1, targets
    producers = {sid: plan for plan in result.plans for sid in plan.targets}
    scope = {
        sid: (p.partition_id, p.channel, any(not inputs[src][4] for src in p.sources)) for sid, p in producers.items()
    }
    current = _wait_mix_scope(
        case, name, collection_id, deadline, scope, producers=producers, expected_rows=expected_rows
    )
    assert current.keys().isdisjoint(sources), (current, sources)
    merge_targets.clear()
    merge_targets.update(current)
    return plan_ids


class TestVectorlessRestContract:
    def _compact_mix(self, name, collection_id, compaction_ids, merge_targets, *, expected_rows=None):
        deadline = time.monotonic() + 90
        reply = _single_send(self.collection_client, deadline=deadline).compact(name)
        assert time.monotonic() < deadline, (name, "Late Mix submission reply")
        _require_success(reply)
        job = reply["data"]["compactionID"]
        assert type(job) is int, reply
        assert job > 0 and job not in compaction_ids, (job, compaction_ids)
        reader = _read_client(self.collection_client, deadline=deadline)
        while True:
            reply = reader.get_compaction_state(job)
            assert time.monotonic() < deadline, job
            _require_success(reply)
            data = reply["data"]
            assert type(data["compactionID"]) is int and data["compactionID"] == job, data
            assert all(
                type(data[k]) is int for k in ("completedPlanNumber", "executingPlanNumber", "timeoutPlanNumber")
            ), data
            assert data["timeoutPlanNumber"] == 0, data
            if data["state"] == "Completed":
                assert data["completedPlanNumber"] > 0 and data["executingPlanNumber"] == 0, data
                plan_ids = _observe_mix(
                    self, name, collection_id, job, data["completedPlanNumber"], merge_targets, deadline, expected_rows
                )
                assert all(plan_ids.isdisjoint(previous) for previous in compaction_ids.values()), (job, plan_ids)
                compaction_ids[job] = plan_ids
                return
            assert data["state"] == "Executing", data
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))

    @pytest.fixture(autouse=True)
    @_safe_report
    def init_client(self, request):
        # Keep credentials out of pytest fixture arguments printed by --full-trace --showlocals.
        endpoint = request.config.getoption("--endpoint")
        token = request.config.getoption("--token")
        # Shared POST and TestBase teardown log request headers. _create owns cleanup.
        try:
            parsed = urlsplit(endpoint)
            port = parsed.port
        except ValueError:
            pytest.fail("REST requires a valid HTTP or HTTPS endpoint", pytrace=False)
        if (
            parsed.scheme not in ("http", "https")
            or port == 0
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
            or "\\" in endpoint
        ):
            pytest.fail("REST requires a valid HTTP or HTTPS endpoint", pytrace=False)
        self.endpoint = endpoint.rstrip("/")
        # Leave time for ownership checks, Drop and reconciliation before pytest kills the worker.
        manager = getattr(request.config, "pluginmanager", None)
        plugin = (manager.get_plugin("timeout") or manager.get_plugin("pytest_timeout")) if manager else None
        # Use the effective pytest-timeout setting, including per-item overrides.
        if plugin:
            # The shared Python image pins pytest-timeout 1.3.3, while REST pins 2.3.1.
            get_settings = getattr(plugin, "_get_item_settings", None) or plugin.get_params
            settings = get_settings(request.node)
        else:
            settings = getattr(request.config, "option", None)
        timeout = getattr(settings, "timeout", None)
        end = time.monotonic() + timeout if timeout else None
        deadline = end - min(120, timeout / 3) if end else None

        def reader(client):
            # Install both deadlines before the send closure captures the case budget.
            client.case_deadline = deadline
            client.cleanup_deadline = end - min(5, timeout / 10) if end else None
            return _read_client(client)

        self.vector_client = reader(VectorClient(self.endpoint, token))
        self.collection_client = reader(CollectionClient(self.endpoint, token))
        self.index_client = reader(IndexClient(self.endpoint, token))

    def wait_collection_load_completed(self, name, collection_id, timeout=60):
        deadline = time.monotonic() + timeout
        reader = _read_client(self.collection_client, deadline=deadline)
        while time.monotonic() < deadline:
            reply = reader.collection_describe(name)
            assert time.monotonic() < deadline, (name, "Load completed after the deadline")
            code = _code(reply)
            if not _service_busy(reply, code):
                _require_success(reply)
                data = reply["data"]
                assert data["collectionName"] == name, data
                assert type(data["collectionID"]) is int and data["collectionID"] == collection_id, data
                if data["load"] == "LoadStateLoaded":
                    return reply
                # Describe can succeed while the nested load-state RPC is unavailable.
                if data["load"] == "":
                    # Describe emits the load, index and alias errors in this order.
                    assert "message" in reply, reply
                    load_error, separator, rest = _error_message(reply).partition(";")
                    assert separator and load_error.endswith("service not ready"), reply
                    index_error, separator, alias_error = rest.partition(";")
                    if separator:
                        assert index_error.endswith(("service not ready", f"index not found[collection={name}]")), reply
                    else:
                        alias_error = index_error
                    assert not alias_error or (";" not in alias_error and alias_error.endswith("service not ready.")), (
                        reply
                    )
                else:
                    assert data["load"] in ("LoadStateLoading", "LoadStateNotLoad"), reply
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        pytest.fail(f"Collection {name} did not reach LoadStateLoaded within {timeout}s")

    @pytest.fixture
    @_safe_report
    def writer(self, init_client):
        return _single_send(self.vector_client)

    def _create(self, request, payload):
        pending = request.node.stash.setdefault(_pending_rest_drop, {})
        owner = uuid4().hex

        def track_create():
            # A deadline reached during request preparation leaves nothing to reconcile.
            pending.update(name=payload["collectionName"], owner=owner, create_deadline=time.monotonic() + 120)
            request.addfinalizer(cleanup_collection)

        # Classify a late Create reply before enforcing the deadline. A definitive rejection
        # must not be treated as a lost response during cleanup.
        client = _single_send(self.collection_client, preserve_reply=True, before_send=track_create)
        assert client.db_name in (None, "default") and payload.get("dbName", "default") == "default"

        def owned(*, cleanup=False, allow_late=False):
            start = time.monotonic()
            deadline = start + 30
            end = getattr(client, "cleanup_deadline" if cleanup else "case_deadline", None)
            if cleanup and "id" not in pending and not pending.get("settled"):
                # A lost Create reply can precede publication. Use the spare cleanup
                # budget while reserving one Drop and one independent absence check.
                if end is not None:
                    deadline = max(deadline, end - 60)
                else:
                    # Without pytest-timeout, an early disconnect can leave the 120s Create in flight.
                    deadline = max(deadline, pending["create_deadline"])
            if end is not None:
                deadline = min(deadline, end)
            reader = _single_send(client, deadline=deadline, cleanup=cleanup)
            final_read = False
            while True:
                # If there is no spare final-read window, count the RPC toward the retry interval.
                sent = time.monotonic()
                poll_start = sent if cleanup and deadline == end else None
                try:
                    reply = reader.collection_describe(pending["name"], db_name="default")
                except (requests.exceptions.SSLError, requests.exceptions.JSONDecodeError):
                    raise
                except (_RestHTTPStatusError, RequestException) as exc:
                    if isinstance(exc, _RestHTTPStatusError) and (not cleanup or exc.status_code != 408):
                        raise
                    if final_read:
                        raise
                    now = time.monotonic()
                    if now < deadline:
                        wake = (poll_start if poll_start is not None else now) + 0.25
                        time.sleep(max(0, min(wake, deadline) - now))
                        now = time.monotonic()
                        if now < deadline:
                            continue
                    # A reset can interrupt either the headers or the response body.
                    if not cleanup or not isinstance(
                        exc,
                        (
                            _RestHTTPStatusError,
                            requests.Timeout,
                            requests.ConnectionError,
                            requests.exceptions.ChunkedEncodingError,
                        ),
                    ):
                        raise
                else:
                    code = _code(reply)
                    expired = time.monotonic() >= deadline
                    if code == 100:
                        # A miss for a different target cannot settle cleanup, even on a late reply.
                        _assert_missing_collection(_error_message(reply), pending["name"])
                    absent = code == 100 and ("id" in pending or pending.get("settled"))
                    retryable = _service_busy(reply, code) or code in (2, 8, 100, 1807, 10000, 10001, 65535)
                    if expired and not (allow_late and code == 0):
                        if cleanup and absent:
                            pending.clear()
                        elif allow_late and not final_read and retryable:
                            # A late miss cannot settle an ambiguous Create. Recheck
                            # before cleanup and still report the missed deadline.
                            return None
                        raise AssertionError("Ownership check timed out")
                    if code == 0:
                        info = reply["data"]
                        assert info["collectionName"] == pending["name"], info
                        assert info["description"] == pending["owner"], info
                        cid = info["collectionID"]
                        assert type(cid) is int and cid > 0, info
                        expected = pending.setdefault("id", cid)
                        assert cid == expected, info
                        # A late identity can pin the ID but cannot authorize Drop.
                        return None if expired else True
                    if absent:
                        return False
                    # A missing collection is inconclusive until an ambiguous Create has become visible.
                    assert not final_read, "Ownership unconfirmed after cleanup timeout"
                    if not retryable:
                        raise AssertionError({"code": code})
                    interval = 1 if time.monotonic() - start >= 120 else 0.25
                    wake = (poll_start if poll_start is not None else time.monotonic()) + interval
                    time.sleep(max(0, min(wake, deadline) - time.monotonic()))
                    now = time.monotonic()
                    if now < deadline:
                        continue
                    assert cleanup, "Ownership check timed out"
                # A timeout or the last polling interval can exhaust the observation
                # window just as Create becomes visible. Only use spare cleanup time.
                deadline = min(now + 10, end) if end is not None else now + 10
                # The observation window may end just after the last Describe.
                earliest = sent + 0.1
                assert earliest < deadline, "No time left to confirm ownership"
                if earliest > now:
                    time.sleep(earliest - now)
                assert time.monotonic() < deadline, "No time left to confirm ownership"
                reader = _single_send(client, deadline=deadline, cleanup=True)
                final_read = True

        def reconcile_invalid_drop(acknowledgement):
            # Preserve both failures without reporting either raw response.
            try:
                if not owned(cleanup=True):
                    pending.clear()
            except (Exception, pytest.fail.Exception) as verification:
                raise _DropReconciliationError(acknowledgement, verification) from None

        @_safe_report
        def cleanup_collection():
            if not pending:
                return
            lost_reply = False
            late = False
            late_owner = False
            retry_at = None
            throttle_retry = None
            for attempt in range(3):
                if retry_at is not None:
                    time.sleep(max(0, retry_at - time.monotonic()))
                present = owned(cleanup=True, allow_late=not late_owner)
                if present is None:
                    late_owner = True
                    present = owned(cleanup=True)
                if not present:
                    break
                # A pytest rerun may reconcile absence, but must not replay a denied Drop.
                assert "drop_denied" not in pending and "drop_invalid" not in pending, pending
                try:
                    # The REST helper sleeps before Drop. Keep the ownership check next to the send.
                    started = time.monotonic()
                    drop_deadline = started + 30
                    end = getattr(client, "cleanup_deadline", None)
                    if end is not None:
                        drop_deadline = min(drop_deadline, end)
                    # Reserve time for the identity check, Drop and absence check.
                    retry_at = started + min(2, (drop_deadline - started) * 2 / 3)
                    dropped = self._post(
                        _single_send(client, deadline=drop_deadline, cleanup=True),
                        "collections/drop",
                        {"collectionName": pending["name"], "dbName": "default"},
                    )
                except _RestHTTPStatusError as exc:
                    if exc.status_code != 408:
                        # A rerun cannot fix the same rejected route, method or request body.
                        if 300 <= exc.status_code < 400 or exc.status_code in (400, 401, 403, 404, 405, 407, 415, 422):
                            pending["drop_denied"] = exc.status_code
                        elif 500 <= exc.status_code < 600:
                            # A server error can follow a committed Drop. Preserve the failure.
                            reconcile_invalid_drop(exc)
                        raise
                    # A 408 can follow a committed Drop. The next iteration checks
                    # owner and ID before resending. After the last send only verify.
                    lost_reply = True
                    if attempt:
                        if owned(cleanup=True):
                            raise
                        break
                except requests.exceptions.SSLError:
                    pending["drop_denied"] = "TLS"
                    raise
                except requests.exceptions.JSONDecodeError as exc:
                    # Reconcile the side effect without treating a malformed reply as success.
                    pending["drop_invalid"] = True
                    reconcile_invalid_drop(exc)
                    raise
                except RequestException as exc:
                    lost_reply = not isinstance(exc, requests.exceptions.ConnectTimeout)
                    if attempt:
                        if owned(cleanup=True):
                            raise
                        break
                else:
                    # A malformed acknowledgement must not authorize another name-based Drop on rerun.
                    pending["drop_invalid"] = True
                    try:
                        code = _code(dropped)
                        # REST wraps both rate limiting and a database DDL force-deny in 1807.
                        if code in (9, 1400, 1401) or (code == 1807 and "quota exceeded" in _error_message(dropped)):
                            pending["drop_denied"] = code
                            del pending["drop_invalid"]
                            raise AssertionError({"code": code})
                        initializing = False
                        if code in (8, 1807):
                            message = _error_message(dropped)
                            # Only a positive rate-limit classification permits another Drop.
                            if code == 1807:
                                prefix = "request is rejected by limiter, error: "
                                if not message.startswith(prefix):
                                    raise AssertionError({"code": code})
                                message = message.removeprefix(prefix)
                            message = message.removeprefix(
                                "request is rejected by grpc RateLimiter middleware, please retry later: "
                            )
                            initializing = (
                                code == 1807 and message == "quota baseline has not been installed: service not ready"
                            )
                            if not initializing and message != "rate limit exceeded":
                                # A zero rate is a quota denial. Never replay a Drop on a partial limiter message.
                                rate = re.fullmatch(
                                    r"rate limit exceeded\[rate=([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\]", message
                                )
                                if not rate or not 0 < float(rate[1]) < math.inf:
                                    raise AssertionError({"code": code})
                        retryable = _service_busy(dropped, code) or code in (2, 8, 1807, 10000, 10001, 65535)
                        if not retryable and code not in (0, 100):
                            raise AssertionError({"code": code})
                    except (AssertionError, KeyError, TypeError, pytest.fail.Exception) as exc:
                        # Reconcile malformed acknowledgements without masking the protocol failure.
                        if "drop_invalid" in pending:
                            reconcile_invalid_drop(exc)
                        raise
                    del pending["drop_invalid"]
                    # Reconcile the side effect before failing a late acknowledgement.
                    late = late or time.monotonic() >= drop_deadline
                    throttled = code in (8, 1807) and not initializing
                    if not attempt and retryable:
                        lost_reply = code in (2, 10000, 10001, 65535)
                        if throttled:
                            # Keep a one-second throttle interval if the observed latency
                            # still leaves room for Describe, Drop and confirmation.
                            reserve = 3 * (time.monotonic() - started)
                            if started + 1 + reserve < drop_deadline:
                                retry_at = max(retry_at, started + 1)
                            elif retry_at < started + 1 < drop_deadline:
                                throttle_retry = started + 1
                        continue
                    # Only two explicit refusals permit a third send. Never extend
                    # the original window or replay an ambiguous second Drop.
                    if attempt == 1 and throttled and throttle_retry is not None:
                        now = time.monotonic()
                        if now < throttle_retry and throttle_retry + 3 * (now - started) < drop_deadline:
                            retry_at = throttle_retry
                            continue
                    if retryable and (lost_reply or code in (2, 10000, 10001, 65535)) and not owned(cleanup=True):
                        break
                    if code not in (0, 100):
                        raise AssertionError({"code": code})
                    assert not owned(cleanup=True), pending["name"]
                    break
            pending.clear()
            assert not late_owner, "Ownership check timed out"
            assert not late, "Drop acknowledgement timed out"

        if pending:
            cleanup_collection()
        time.sleep(1)  # Match CollectionClient.collection_create rate-limit pacing.
        if getattr(client, "case_deadline", None) is not None:
            assert time.monotonic() < client.case_deadline, "REST deadline exceeded before Create"
        try:
            response = self._post(client, "collections/create", {**payload, "description": owner})
        except _RestHTTPStatusError as exc:
            if pending and exc.status_code in (401, 403, 407):
                # REST v2 checkAuthorizationV2 maps 1400/1401 to HTTP 401/403 (handler_v2.go:815,823).
                pending["settled"] = True
            raise
        code = _code(response)
        if code == 1807:  # REST limiter rejected the request before Create.
            pending.clear()
        elif _service_busy(response, code) or code in _SETTLED_CREATE_CODES:
            # Index creation can fail after Create. Check ownership, but accept the first confirmed absence.
            pending["settled"] = True
        _require_success(response)
        if getattr(client, "case_deadline", None) is not None:
            assert time.monotonic() < client.case_deadline, "REST case deadline exceeded after Create"
        assert owned(), pending["name"]
        return pending["id"]

    def _release(self, name):
        reply = _single_send(self.collection_client).collection_release(collection_name=name)
        _require_success(reply)
        self._assert_not_loaded(name)

    def _assert_not_loaded(self, name):
        state = self.collection_client.collection_load_state(collection_name=name)
        _require_success(state)
        assert state["data"]["loadState"] == "LoadStateNotLoad", state

    def _load_and_wait(self, name, collection_id):
        reply = _single_send(self.collection_client).collection_load(collection_name=name)
        _require_success(reply)
        self.wait_collection_load_completed(name, collection_id)

    def _post(self, client, route, data):
        url = f"{self.endpoint}/v2/vectordb/{route}"
        if "collectionName" in data:
            data = {"dbName": "default", **data}
        expected = json.dumps(data, sort_keys=True, allow_nan=False)
        response = client.post(url, data=data)
        assert response.status_code == 200, response.text
        assert response.request.method == "POST" and response.request.url == Request("POST", url).prepare().url
        assert json.dumps(json.loads(response.request.body), sort_keys=True, allow_nan=False) == expected
        result = response.json()
        if route in {"entities/get", "entities/query"} and _code(result) == 0:
            assert type(result["data"]) is list, result
        return result

    def _insert_during_query(self, target, sentinel, expected):
        deadline = min(time.monotonic() + 30, self.vector_client.case_deadline or float("inf"))
        barrier = threading.Barrier(2)
        write, read = [], []
        writer = _single_send(self.vector_client, deadline=deadline, overlap=(barrier, write))
        reader = _single_send(self.vector_client, deadline=deadline, overlap=(barrier, read))

        def insert():
            result = writer.vector_insert({**target, "data": [sentinel.copy()]})
            _verify_write(result, "insert", [sentinel["id"]])

        def query():
            data = {**target, "filter": "id >= 0", "outputFields": ["id", "score"], "consistencyLevel": "Strong"}
            result = self._post(reader, "entities/query", data)
            _require_success(result)
            assert all(set(row) == {"id", "score"} for row in result["data"]), result
            assert sorted(map(_row_values, result["data"])) in (expected, expected + [_row_values(sentinel)]), result

        def attempt(operation):
            try:
                operation()
            except BaseException as exc:
                barrier.abort()
                if not isinstance(exc, (Exception, pytest.fail.Exception)):
                    raise
                return f"{operation.__name__} {_failure_location(exc)}"
            return None

        # Submit only the read. A scheduling failure must leave the collection unchanged.
        with ThreadPoolExecutor(max_workers=1) as pool:
            snapshot = pool.submit(attempt, query)
            errors = (attempt(insert), snapshot.result())
        if any(errors):
            raise _ConcurrentRequestError(" and ".join(error for error in errors if error))
        assert time.monotonic() < deadline
        assert len(write) == len(read) == 2 and max(write[0], read[0]) < min(write[1], read[1]), (write, read)

    def _search_added_field(self, search, *, wait_for_index=True):
        deadline = time.monotonic() + 60
        reader = _read_client(self.vector_client, deadline=deadline)
        while True:
            assert time.monotonic() < deadline, "Search index readiness timed out"
            result = self._post(reader, "entities/search", search)
            assert time.monotonic() < deadline, result
            if not wait_for_index or _code(result) != 2027:
                return result
            assert _has_reason(_error_message(result), "field index of the field: emb is not loaded"), result
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))

    def _check_index_definition(self, name, field, index_type, metric, *, physical_rows=0):
        deadline = time.monotonic() + 120
        reader = _read_client(self.vector_client, deadline=deadline)
        while True:
            assert time.monotonic() < deadline, (name, field)
            result = self._post(reader, "indexes/describe", {"collectionName": name, "indexName": field})
            assert time.monotonic() < deadline, result
            _require_success(result)
            [index] = result["data"]
            assert index["fieldName"] == index["indexName"] == field, index
            assert index["indexType"] == index_type, index
            if metric is not None:
                assert index["metricType"] == metric, index
            if index_type == "IVF_FLAT":
                [params] = [item["value"] for item in index["indexParams"] if item["key"] == "params"]
                assert json.loads(params)["nlist"] == "1", index
            if index["indexState"] == "Finished":
                if not physical_rows:
                    return
                total, built, pending, version = (
                    index[key] for key in ("totalRows", "indexedRows", "pendingRows", "maxIndexVersion")
                )
                assert all(type(v) is int for v in (total, built, pending, version)), index
                if total == built and built >= physical_rows and pending == 0 and version > 0:
                    return
                time.sleep(min(0.5, max(0, deadline - time.monotonic())))
                continue
            assert index["indexState"] in ("Unissued", "InProgress", "Retry"), index
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))

    def _assert_count(self, target, expected):
        result = self._post(
            self.vector_client,
            "entities/query",
            {**target, "filter": "", "outputFields": ["count(*)"], "consistencyLevel": "Strong"},
        )
        _require_success(result)
        assert result["data"] == [{"count(*)": expected}] and type(result["data"][0]["count(*)"]) is int, result

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("with_vector", [False, True], ids=["scalar", "vector_control"])
    @_safe_report
    def test_query_search_hybrid(self, with_vector, request, writer):
        """
        target: verify REST query and search contracts with and without a vector field
        method: compare search routes and add then drop a nullable vector on indexed scalar data
        expected: every scalar row survives reload and each search follows the current schema
        """
        name = gen_collection_name(prefix="vectorless_rest")
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "score", "dataType": "Int32", "nullable": True},
        ]
        payload = {
            "collectionName": name,
            "schema": {"autoId": False, "enableDynamicField": False, "fields": fields},
            "params": {"consistencyLevel": "Strong", "shardsNum": 1},
        }
        rows = [{"id": i, "score": 100 + i} for i in range(10)]
        if with_vector:
            fields.append({"fieldName": "emb", "dataType": "FloatVector", "elementTypeParams": {"dim": "2"}})
            payload["indexParams"] = [{"fieldName": "emb", "indexName": "emb", "indexType": "FLAT", "metricType": "L2"}]
            for row in rows:
                row["emb"] = [20.0 + row["id"], 0.0]

        collection_id = self._create(request, payload)

        target = {"collectionName": name}

        if not with_vector:
            changed = _single_send(self.collection_client).alter_collection_properties(
                name, {"collection.autocompaction.enabled": "false"}
            )
            _require_success(changed)

        compaction_ids = {}

        merge_targets = {}

        def scope(*, reload=False, minimum=1, allow_deletes=False):
            deadline = min(time.monotonic() + 60, self.collection_client.case_deadline or float("inf"))
            return _wait_mix_scope(
                self,
                name,
                collection_id,
                deadline,
                merge_targets,
                minimum=minimum,
                allow_new=not reload and not allow_deletes,
                allow_deletes=allow_deletes,
            )

        def compact(*, after_delete=False):
            self._check_index_definition(name, "score", "INVERTED", None)
            if merge_targets and not after_delete:
                self._check_index_definition(name, "emb", "FLAT", "L2")
            sources = scope(minimum=1 if after_delete else 2, allow_deletes=after_delete)
            merge_targets.clear()
            merge_targets.update(sources)
            self._compact_mix(name, collection_id, compaction_ids, merge_targets)

        def wait_loaded():
            deadline = time.monotonic() + 60
            self.wait_collection_load_completed(name, collection_id, timeout=deadline - time.monotonic())
            reader = _read_client(self.collection_client, deadline=deadline)
            while time.monotonic() < deadline:
                state = reader.collection_load_state(collection_name=name)
                assert time.monotonic() < deadline, "Load progress check exceeded the readiness deadline"
                code = _code(state)
                if not _service_busy(state, code):
                    _require_success(state)
                    data = state["data"]
                    if data["loadState"] == "LoadStateLoaded":
                        assert type(data.get("loadProgress")) is int and data["loadProgress"] >= 100, state
                        return
                    # A nested GetLoadingProgress error is reported as Loading/-1 with code 0.
                    assert (
                        data["loadState"] == "LoadStateLoading"
                        and type(data.get("loadProgress")) is int
                        and data["loadProgress"] == -1
                        and "message" in state
                        and _error_message(state).endswith("service not ready.")
                    ), state
                time.sleep(min(1, max(0, deadline - time.monotonic())))
            pytest.fail("Load progress did not become ready before the original deadline")

        def load():
            resp = _single_send(self.collection_client).collection_load(collection_name=name)
            _require_success(resp)
            wait_loaded()

        def post(route, data, *, mutate=False):
            client = writer if mutate else self.vector_client
            return self._post(client, route, {**target, **data})

        def get(ids):
            result = post("entities/get", {"id": ids, "outputFields": ["id", "score"], "consistencyLevel": "Strong"})
            _require_success(result)
            rows = result["data"]
            assert all(set(row) == {"id", "score"} for row in rows), result
            return sorted(_row_values(row) for row in rows)

        padding = 0

        def verify_padding(*, check_null_vectors=False):
            fields = ["id", "score", "emb"] if check_null_vectors else ["id", "score"]
            stop = 12 + padding
            for start in range(12, stop, 1024):
                end = min(start + 1024, stop)
                page = post(
                    "entities/query",
                    {
                        "filter": f"id >= {start} and id < {end}",
                        "outputFields": fields.copy(),
                        "consistencyLevel": "Strong",
                        "limit": end - start + 1,
                    },
                )
                _require_success(page)
                assert all(set(row) == set(fields) for row in page["data"]), page
                actual = sorted(_row_values(row) for row in page["data"])
                assert actual == [(pk, 11 - pk) for pk in range(start, end)], (start, end)
                if check_null_vectors:
                    assert all(row["emb"] is None for row in page["data"]), (start, end)

        def verify_rows(expected):
            scope = {"consistencyLevel": "Strong", "filter": "id >= 0 and id < 12"}

            def query(**options):
                result = post("entities/query", {**scope, "outputFields": ["id", "score"], **options})
                _require_success(result)
                assert all(set(row) == {"id", "score"} for row in result["data"]), result
                return [_row_values(row) for row in result["data"]]

            filtered = query(filter="score >= 105")
            assert sorted(filtered) == [(pk, value) for pk, value in expected if value is not None and value >= 105]
            nulls = query(filter="score IS NULL")
            assert sorted(nulls) == [(pk, None) for pk, value in expected if value is None]
            self._assert_count(target, len(expected) + padding)
            if padding:
                hit = query(filter=f"score == {-padding}")
                assert hit == [(11 + padding, -padding)], hit
                verify_padding()
            for order, ordered in (("id:asc", expected), ("id:desc", expected[::-1])):
                for offset in range(0, len(ordered) + 3, 3):
                    actual = query(offset=offset, limit=3, orderByFields=[order])
                    assert actual == ordered[offset : offset + 3], (order, offset, actual)
            assert get(list(range(12))) == expected
            if expected:
                subset = [0, 7, 10, 11]
                assert get(subset) == [(pk, score) for pk, score in expected if pk in subset]

        expected_index = "emb" if with_vector else None

        def snapshot():
            body = self._post(self.vector_client, "collections/describe", {"collectionName": name})
            _require_success(body)
            desc = body["data"]
            assert desc["load"] == "LoadStateLoaded", desc
            actual = _checked_fields(desc, name)
            assert {key: field["type"] for key, field in actual.items()} == {
                field["fieldName"]: field["dataType"] for field in fields
            }
            assert type(desc["collectionID"]) is int and desc["collectionID"] == collection_id, (collection_id, desc)
            for field in fields:
                item = actual[field["fieldName"]]
                assert item["nullable"] is field.get("nullable", False), item
                if "elementTypeParams" in field:
                    _assert_dimension(item, field["elementTypeParams"]["dim"])
            assert type(desc["indexes"]) is list, desc
            indexes = [(index["indexName"], index["fieldName"]) for index in desc["indexes"]]
            assert indexes == ([(expected_index, expected_index)] if expected_index else []), desc
            return {key: desc[key] for key in ("collectionID", "fields", "indexes")}

        def search_contract():
            before = snapshot()
            requests = []
            field_options = ({}, {"annsField": "emb"})
            for field in field_options:
                search = {"data": [[27.25, 0.0]], "limit": 3, **field}
                # A non-default k makes dropped rerank parameters visible on both routes.
                hybrid = {"search": [search], "rerank": {"strategy": "rrf", "params": {"k": 31}}, "limit": 1}
                requests.extend([("search", search), ("hybrid_search", hybrid), ("advanced_search", hybrid)])
            for field in field_options:
                requests.append(("search", {"ids": [7], "limit": 3 if with_vector else 1, **field}))
            for route, options in requests:
                body = {**options, "outputFields": ["score"]} if with_vector else options
                payload = {**body, "collectionName": name, "consistencyLevel": "Strong"}
                result = self._post(self.vector_client, f"entities/{route}", payload)
                if with_vector:
                    actual = _score_hits(result, [3 if route == "search" else 1])
                    if "ids" in body:
                        # An ID echo cannot supply both neighbors. Only their order may vary.
                        assert len(actual) == 3 and actual[0] == (7, 107), result
                        assert sorted(actual[1:], key=lambda row: row[0]) == [(6, 106), (8, 108)], result
                        scores = [0.0, 1.0, 1.0]
                    elif route == "search":
                        assert actual == [(7, 107), (8, 108), (6, 106)], result
                        scores = [0.0625, 0.5625, 1.5625]
                    else:
                        assert actual == [(7, 107)], result
                        # One RRF branch contributes 1 / (k + rank) for the first hit.
                        scores = [1 / 32]
                    distances = [hit["distance"] for hit in result["data"]]
                    assert distances == scores, result
                else:
                    _require_code(result, 1100)
                    assert _has_reason(
                        _error_message(result), f"collection {name} has no vector field, search is not supported"
                    )
                assert snapshot() == before, (route, body)

            if with_vector:
                filtered = post(
                    "entities/search",
                    {
                        "data": [[27.25, 0.0]],
                        "filter": "id != 7",
                        "limit": 1,
                        "outputFields": ["score"],
                        "consistencyLevel": "Strong",
                    },
                )
                assert _score_hits(filtered, [1]) == [(8, 108)], filtered
                assert filtered["data"][0]["distance"] == 0.5625, filtered

        expected = [(i, 100 + i) for i in range(10)]
        if with_vector:
            wait_loaded()
        else:
            self._assert_not_loaded(name)
            load()
        initial = snapshot()
        verify_rows([])
        # REST validates the collection before checking whether exactly one search input was supplied.
        for invalid, code, reason in (
            (
                {"ids": [7], "data": [[1.0, 0.0]]},
                1100,
                "primary keys (ids) and query vectors (data) are mutually exclusive",
            ),
            ({"ids": []}, 1802, "either 'ids' (for primary key search) or 'data' (for vector search) must be provided"),
            ({"ids": [7, 7.5]}, 1100, "invalid int64 id at index 1: 7.5 is not an integer in the int64 range"),
        ):
            reply = post("entities/search", {**invalid, "limit": 1})
            _require_code(reply, code if with_vector else 1100)
            expected_reason = (
                reason if with_vector else f"collection {name} has no vector field, search is not supported"
            )
            assert _has_reason(_error_message(reply), expected_reason), reply
        assert snapshot() == initial
        if with_vector:
            self._assert_count(target, 0)
        else:
            probe = {"data": [[1.0, 0.0]], "limit": 1}
            hybrid = {"search": [probe], "rerank": {"strategy": "rrf", "params": {"k": 60}}, "limit": 1}
            for route, body in (
                ("search", probe),
                ("search", {"ids": [7], "limit": 1}),
                ("hybrid_search", hybrid),
                ("advanced_search", hybrid),
            ):
                for invalid, code in (
                    (body, 1802),
                    ({**body, "collectionName": name, "limit": "invalid"}, 1801),
                    ({**body, "collectionName": name + "_absent"}, 100),
                ):
                    payload = self._post(self.vector_client, f"entities/{route}", invalid)
                    _require_code(payload, code)
                    message = _error_message(payload)
                    assert "has no vector field" not in message, (route, payload)
                    if code == 1802:
                        assert _has_reason(message, "missing required parameters") and _has_reason(
                            message, "CollectionName"
                        ), payload
                    elif code == 1801:
                        assert _has_reason(message, "can only accept json format request") and _has_reason(
                            message.lower(), "limit"
                        ), payload
                    else:
                        _assert_missing_collection(message, invalid["collectionName"])
            search_contract()
            verify_rows([])
        resp = writer.vector_insert({"collectionName": name, "data": rows})
        _verify_write(resp, "insert", list(range(10)))
        verify_rows(expected)
        if not with_vector:
            sentinel = {"id": 10, "score": None}
            self._insert_during_query(target, sentinel, expected)
            expected.append((10, None))
            verify_rows(expected)

        def verify_stage():
            if with_vector:
                self._check_index_definition(name, "emb", "FLAT", "L2")
                fetched = post(
                    "entities/query",
                    {"filter": "id >= 0", "outputFields": ["id", "score", "emb"], "consistencyLevel": "Strong"},
                )
                _check_vector_rows(fetched, {pk: (score, [20.0 + pk, 0.0]) for pk, score in expected})
            search_contract()
            verify_rows(expected)
            if not with_vector:
                # Keep the changed value across the next flush/reload to expose stale versions.
                score = expected[7][1] + 1
                result = writer.vector_upsert({**target, "data": [{"id": 7, "score": score}]})
                _verify_write(result, "upsert", [7])
                expected[7] = (7, score)
                verify_rows(expected)

        next_flush = 0

        def flush():
            nonlocal next_flush
            # Respect the default per-collection Flush quota across reloads.
            delay = next_flush - time.monotonic()
            if delay > 0:
                deadline = self.collection_client.case_deadline
                assert deadline is None or next_flush < deadline, "REST deadline exhausted before Flush"
                time.sleep(delay)
            next_flush = time.monotonic() + 1
            reply = _single_send(self.collection_client).flush(name)
            _require_success(reply)

        verify_stage()
        flush()
        verify_stage()
        for indexed in (False,) if with_vector else (False, True):
            if indexed:
                threshold = int(os.getenv("MILVUS_INDEX_MIN_ROWS", "3000"))
                assert threshold > 0, threshold
                padding = max(3000, threshold) + 1
                _verify_write(
                    writer.vector_insert(
                        {**target, "data": [{"id": 11 + i, "score": -i} for i in range(1, padding + 1)]}
                    ),
                    "insert",
                    list(range(12, 12 + padding)),
                )
                self._assert_count(target, len(expected) + padding)
            flush()
            self._release(name)
            if indexed:
                spec = {"fieldName": "score", "indexName": "score", "indexType": "INVERTED"}
                resp = post("indexes/create", {"indexParams": [spec]}, mutate=True)
                _require_success(resp)
                expected_index = "score"
                deadline = time.monotonic() + 120
                reader = _read_client(self.index_client, deadline=deadline)
                while True:
                    assert time.monotonic() < deadline, (name, "score")
                    reply = reader.index_describe(collection_name=name, index_name="score")
                    assert time.monotonic() < deadline, reply
                    _require_success(reply)
                    [info] = reply["data"]
                    assert all(info[k] == v for k, v in spec.items()), info
                    assert info["indexState"] != "Failed", info
                    total, built, pending, version = (
                        info[k] for k in ("totalRows", "indexedRows", "pendingRows", "maxIndexVersion")
                    )
                    assert all(type(v) is int for v in (total, built, pending, version)), info
                    # Tiny segments may report Finished without a scalar index build.
                    if (
                        info["indexState"] == "Finished"
                        and built == total >= len(expected) + padding
                        and pending == 0
                        and version > 0
                    ):
                        break
                    time.sleep(min(0.5, max(0, deadline - time.monotonic())))
            load()
            verify_stage()
        if with_vector:

            def reject_ids(ids, reason, **options):
                result = post("entities/search", {"ids": ids, "limit": 1, "consistencyLevel": "Strong", **options})
                _require_code(result, 1100)
                assert _has_reason(_error_message(result), reason), result

            ordered = post(
                "entities/search", {"ids": [9, 0], "limit": 2, "outputFields": ["score"], "consistencyLevel": "Strong"}
            )
            assert _score_hits(ordered, [2, 2]) == [(9, 109), (8, 108), (0, 100), (1, 101)], ordered
            assert [hit["distance"] for hit in ordered["data"]] == [0.0, 1.0, 0.0, 1.0], ordered
            reject_ids([7, 7], "duplicate IDs found in search request")
            reject_ids([7], "field (score) to search is not of vector data type", annsField="score")
            reject_ids([7, 99999], "field (score) to search is not of vector data type", annsField="score")
            reject_ids([7, 99999], "missing IDs = [99999]")
            # Keep the original single-vector controls intact before making inference ambiguous.
            second = {
                "fieldName": "alternate",
                "dataType": "FloatVector",
                "nullable": True,
                "elementTypeParams": {"dim": "2"},
            }
            added = post("collections/fields/add", {"schema": second.copy()}, mutate=True)
            _require_success(added)
            fields.append(second)
            dual = snapshot()
            # Once REST accepts the IDs, the proxy checks duplicates before inferring the vector field.
            reject_ids([7, 7], "duplicate IDs found in search request")
            reject_ids([7], "multiple vector fields exist, please specify anns_field in search_params")
            assert snapshot() == dual
            self._assert_count(target, len(expected))
            assert get(list(range(10))) == expected
        else:
            invalid_field = {
                "fieldName": "emb",
                "dataType": "FloatVector",
                "nullable": False,
                "elementTypeParams": {"dim": "2"},
            }
            before = snapshot()
            indexed_rows = len(expected) + padding
            for route, options, reason in (
                ("add", {"schema": invalid_field}, "added field must be nullable, please check it, field name = emb"),
                ("drop", {"fieldName": "id"}, "cannot drop primary key field: id"),
            ):
                rejection = post(f"collections/fields/{route}", options, mutate=True)
                _assert_field_rejection(rejection, reason)
                assert snapshot() == before
                verify_rows(expected)
            flush()
            self._release(name)
            load()
            verify_rows(expected)
            result = writer.vector_delete({"collectionName": name, "filter": "id == 7"})
            _require_success(result)
            deleted = result["data"]["deleteCount"]
            assert type(deleted) is int and deleted == 1, result
            assert get([7]) == []
            verify_rows(expected[:7] + expected[8:])
            result = writer.vector_insert({"collectionName": name, "data": [{"id": 7, "score": None}]})
            _verify_write(result, "insert", [7])
            expected[7] = (7, None)
            verify_rows(expected)
            flush()
            self._release(name)
            load()
            verify_rows(expected)
            search_contract()

            added = post("collections/fields/add", {"schema": {**invalid_field, "nullable": True}}, mutate=True)
            _require_success(added)
            desc = post("collections/describe", {})
            _require_success(desc)
            assert desc["data"]["load"] == "LoadStateLoaded", desc
            assert (
                type(desc["data"]["collectionID"]) is int and desc["data"]["collectionID"] == before["collectionID"]
            ), desc
            after = desc["data"]
            scalar_fields = _checked_fields(after, name)
            emb = scalar_fields.pop("emb")
            assert scalar_fields == {field["name"]: field for field in before["fields"]}, after
            assert emb["type"] == "FloatVector" and emb["nullable"] is True, emb
            _assert_dimension(emb, invalid_field["elementTypeParams"]["dim"])
            old = post(
                "entities/query",
                {"filter": "id < 12", "outputFields": ["id", "score", "emb"], "consistencyLevel": "Strong"},
            )
            _require_success(old)
            assert sorted(_row_values(row) for row in old["data"]) == expected, old
            assert all(set(row) == {"id", "score", "emb"} and row["emb"] is None for row in old["data"]), old
            verify_padding(check_null_vectors=True)
            vector = [27.25, 0.0]
            search = {
                "annsField": "emb",
                "data": [vector],
                "limit": 2,
                "outputFields": ["score"],
                "consistencyLevel": "Strong",
            }
            pending_search = post("entities/search", search)
            _require_code(pending_search, 2027)
            assert _has_reason(_error_message(pending_search), "field index of the field: emb is not loaded"), (
                pending_search
            )
            compact()
            verify_rows(expected)
            old = post(
                "entities/query",
                {"filter": "id < 12", "outputFields": ["id", "score", "emb"], "consistencyLevel": "Strong"},
            )
            _require_success(old)
            assert sorted(_row_values(row) for row in old["data"]) == expected, old
            assert all(set(row) == {"id", "score", "emb"} and row["emb"] is None for row in old["data"]), old
            verify_padding(check_null_vectors=True)
            spec = {"fieldName": "emb", "indexName": "emb", "indexType": "FLAT", "metricType": "L2"}
            created = post("indexes/create", {"indexParams": [spec]}, mutate=True)
            _require_success(created)
            row = {"id": 11, "score": 111, "emb": [27.0, 0.0]}
            _verify_write(writer.vector_insert({**target, "data": [row]}), "insert", [11])
            expected.append((11, 111))

            def verify_added_vector(*, wait_for_index):
                verify_rows(expected)
                result = self._search_added_field({**target, **search}, wait_for_index=wait_for_index)
                assert _score_hits(result, [1]) == [(11, 111)], result
                assert result["data"][0]["distance"] == 0.0625, result
                projected = post(
                    "entities/query",
                    {"filter": "id < 12", "outputFields": ["id", "score", "emb"], "consistencyLevel": "Strong"},
                )
                _require_success(projected)
                assert sorted(_row_values(item) for item in projected["data"]) == expected, projected
                for item in projected["data"]:
                    assert set(item) == {"id", "score", "emb"}, item
                    vector = item["emb"]
                    if _row_values(item)[0] == 11:
                        assert isinstance(vector, list) and all(type(value) in (float, int) for value in vector), item
                        assert vector == [27.0, 0.0], item
                    else:
                        assert vector is None, item
                verify_padding(check_null_vectors=True)

            verify_added_vector(wait_for_index=True)
            self._check_index_definition(name, "emb", "FLAT", "L2")
            flush()
            compact()
            verify_added_vector(wait_for_index=False)
            self._release(name)
            load()
            merge_targets = scope(reload=True)
            verify_added_vector(wait_for_index=False)
            dropped = post("collections/fields/drop", {"fieldName": "emb"}, mutate=True)
            _require_success(dropped)
            for reload in (False, True):
                if reload:
                    self._release(name)
                    load()
                    merge_targets = scope(reload=True)
                assert snapshot() == before
                missing = post(
                    "entities/query",
                    {"filter": "id == 11", "outputFields": ["id", "emb"], "consistencyLevel": "Strong"},
                )
                _assert_field_rejection(missing, "field emb not exist")
                verify_rows(expected)
                search_contract()
            # REST cannot request L0 compaction. Check logical deletion across Mix and reload.
            result = writer.vector_delete({**target, "filter": "id == 11"})
            _require_success(result)
            assert type(result["data"]["deleteCount"]) is int and result["data"]["deleteCount"] == 1, result
            expected.pop()
            flush()
            compact(after_delete=True)
            for reload in (False, True):
                if reload:
                    self._release(name)
                    load()
                    scope(reload=True)
                assert snapshot() == before
                assert get([11]) == []
                verify_rows(expected)
            # REST DescribeIndex omits the index ID. Correlate the only scalar index by collection.
            request.node.user_properties.append(
                ("vectorless_index", f"VECTORLESS_INDEX collectionID={collection_id} indexID=0 rows={indexed_rows}")
            )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kind,dim,index,metric,vector",
        [
            (None, None, None, None, None),
            ("FloatVector", 4, "FLAT", "L2", [1.0, 0.0, 0.0, 0.0]),
            ("FloatVector", 4, "IVF_FLAT", "L2", [1.0, 0.0, 0.0, 0.0]),
            ("BinaryVector", 8, "BIN_FLAT", "HAMMING", "AQ=="),
            ("SparseFloatVector", 0, "SPARSE_INVERTED_INDEX", "IP", {"1": 1.0}),
        ],
        ids=["rejections", "float", "ivf", "binary", "sparse"],
    )
    @_safe_report
    def test_first_vector(self, request, writer, kind, dim, index, metric, vector):
        """Check field admission and the visibility of historical rows before and after reload."""
        name = gen_collection_name(prefix="first_vector")
        target = {"collectionName": name}
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "score", "dataType": "Int32"},
        ]
        collection_id = self._create(
            request,
            {
                **target,
                "schema": {"autoId": False, "enableDynamicField": False, "fields": fields},
                "params": {"consistencyLevel": "Strong"},
            },
        )

        def metadata():
            reply = self.collection_client.collection_describe(name)
            _require_success(reply)
            assert type(reply["data"]["collectionID"]) is int, reply
            desc = reply["data"]
            assert desc["collectionID"] == collection_id, desc
            assert desc["load"] == "LoadStateLoaded", desc
            checked = _checked_fields(desc, name)
            desc["fields"] = [checked[key] for key in sorted(checked)]
            return desc

        def read_old():
            reply = self._post(
                self.vector_client,
                "entities/query",
                {
                    **target,
                    "filter": "id == 1",
                    "outputFields": list(expected),
                    "consistencyLevel": "Strong",
                },
            )
            _require_success(reply)
            assert reply["data"] == [expected], reply
            _row_values(reply["data"][0])

        self._load_and_wait(name, collection_id)
        row = {"id": 1, "score": 42}
        ack = writer.vector_insert({**target, "data": [row.copy()]})
        _verify_write(ack, "insert", [1])
        self._assert_count(target, 1)
        before = metadata()
        assert len(before["fields"]) == 2
        assert all(f["nullable"] is False for f in before["fields"]), before["fields"]
        assert {f["name"]: f["type"] for f in before["fields"]} == {"id": "Int64", "score": "Int32"}

        def add_field(field_name, data_type, dimension):
            schema = {"fieldName": field_name, "dataType": data_type, "nullable": True}
            if dimension:
                schema["elementTypeParams"] = {"dim": str(dimension)}
            return self._post(writer, "collections/fields/add", {**target, "schema": schema})

        if kind is None:
            # Only reuse the scalar table after proving each rejected DDL left it intact.
            expected = row
            for field, invalid_kind, invalid_dim, reason in (
                ("score", "FloatVector", 4, "duplicated field name score"),
                # Name conflicts take precedence over dimension validation.
                ("score", "FloatVector", 1, "duplicated field name score"),
                ("emb", "FloatVector", 0, "vector field must have dimension specified, field name = emb"),
                ("emb", "FloatVector", 1, "invalid dimension: 1. should be in range 2 ~"),
                (
                    "emb",
                    "BinaryVector",
                    7,
                    "invalid dimension: 7 of field emb. binary vector dimension should be multiple of 8",
                ),
                ("emb", "SparseFloatVector", 8, "dim should not be specified for sparse vector field emb"),
            ):
                reply = add_field(field, invalid_kind, invalid_dim)
                _assert_field_rejection(reply, reason)
                if field == "emb" and invalid_dim == 1:
                    assert re.search(r"(?<!\w)" + re.escape(reason) + r" [1-9][0-9]*(?!\w)", _error_message(reply))
                after = metadata()
                assert after["fields"] == before["fields"], (field, invalid_kind, invalid_dim, after)
                assert after["indexes"] == before["indexes"] == [], after
                # DescribeCollection also reports [] when its internal index lookup fails.
                listed = self._post(self.vector_client, "indexes/list", target)
                _require_success(listed)
                assert listed["data"] == [], listed
                self._assert_count(target, 1)
                read_old()
            return

        reply = add_field("emb", kind, dim)
        _require_success(reply)
        after = metadata()
        expected = {**row, "emb": None}
        [added] = [f for f in after["fields"] if f["name"] == "emb"]
        assert added["nullable"] is True and added["type"] == kind, added
        assert [f for f in after["fields"] if f["name"] != "emb"] == before["fields"]
        _assert_dimension(added, str(dim) if dim else None)
        read_old()
        spec = {"fieldName": "emb", "indexName": "emb", "indexType": index, "metricType": metric}
        if index == "IVF_FLAT":
            spec["params"] = {"nlist": "1"}
        created = self._post(writer, "indexes/create", {**target, "indexParams": [spec]})
        _require_success(created)
        ack = writer.vector_insert({**target, "data": [{"id": 2, "score": 43, "emb": copy(vector)}]})
        _verify_write(ack, "insert", [2])

        def check_vectors(start, end):
            fetched = self._post(
                self.vector_client,
                "entities/query",
                {
                    **target,
                    "filter": f"id >= {start} and id < {end}",
                    "outputFields": ["id", "score", "emb"],
                    "consistencyLevel": "Strong",
                    "limit": end - start + 1,
                },
            )
            expected_rows = {
                pk: (43, vector) if pk == 2 else (100 + pk, [float(pk), 0.0, 0.0, 0.0]) for pk in range(start, end)
            }
            _check_vector_rows(fetched, expected_rows)

        # Both probes hit the same row. Reverse them after reload to detect stale or reordered results.
        other, distances = {
            "L2": ([3.0, 0.0, 0.0, 0.0], [0, 4]),
            "HAMMING": ("Aw==", [0, 1]),
            "IP": ({"1": 0.5}, [1, 0.5]),
        }[metric]
        for reload in (False, True):
            if reload:
                _require_success(_single_send(self.collection_client).flush(name))
                self._release(name)
                self._load_and_wait(name, collection_id)
                reloaded = metadata()
                assert reloaded["fields"] == after["fields"]
            self._check_index_definition(name, "emb", index, metric)
            self._assert_count(target, 2)
            hits = self._search_added_field(
                {
                    **target,
                    "annsField": "emb",
                    "data": [other, vector] if reload else [vector, other],
                    "limit": 2,
                    "consistencyLevel": "Strong",
                    "outputFields": ["score"],
                },
                wait_for_index=not reload,
            )
            assert _score_hits(hits, [1, 1]) == [(2, 43), (2, 43)], hits
            actual = [hit["distance"] for hit in hits["data"]]
            assert actual == (distances[::-1] if reload else distances), hits
            check_vectors(2, 3)
            read_old()

        if index == "IVF_FLAT":
            # Keep the tiny-segment control above, then force a physical build in a new batch.
            threshold = int(os.getenv("MILVUS_INDEX_MIN_ROWS", "3000"))
            assert threshold > 0
            size = max(3000, threshold) + 1
            ids = list(range(3, size + 3))
            batch = [{"id": pk, "score": pk + 100, "emb": [float(pk), 0.0, 0.0, 0.0]} for pk in ids]
            _verify_write(writer.vector_insert({**target, "data": batch}), "insert", ids)
            _require_success(_single_send(self.collection_client).flush(name))
            self._check_index_definition(name, "emb", index, metric, physical_rows=size + 2)
            self._release(name)
            self._load_and_wait(name, collection_id)
            self._assert_count(target, size + 2)
            read_old()
            for start in range(2, size + 3, 4096):
                check_vectors(start, min(start + 4096, size + 3))
            result = self._search_added_field(
                {
                    **target,
                    "annsField": "emb",
                    "data": [[7.25, 0.0, 0.0, 0.0]],
                    "limit": 2,
                    "outputFields": ["score"],
                    "consistencyLevel": "Strong",
                },
                wait_for_index=False,
            )
            assert _score_hits(result, [2]) == [(7, 107), (8, 108)], result
            assert [hit["distance"] for hit in result["data"]] == [0.0625, 0.5625], result

    @pytest.mark.tags(CaseLabel.L1)
    @_safe_report
    def test_generated_bm25_search_order(self, request, writer):
        """Load requires a generated-field index. Each input must retrieve its own document."""
        name = gen_collection_name(prefix="generated_bm25")
        target = {"collectionName": name}
        schema = {
            "autoId": False,
            "enableDynamicField": False,
            "fields": [
                {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                {
                    "fieldName": "doc",
                    "dataType": "VarChar",
                    "elementTypeParams": {"max_length": "512", "enable_analyzer": "true"},
                },
                {"fieldName": "generated", "dataType": "SparseFloatVector"},
            ],
            "functions": [
                {
                    "name": "embed",
                    "type": "BM25",
                    "inputFieldNames": ["doc"],
                    "outputFieldNames": ["generated"],
                    "params": {},
                }
            ],
        }
        collection_id = self._create(request, {**target, "schema": schema, "params": {"consistencyLevel": "Strong"}})

        def describe_generated(*, indexed):
            result = self._post(self.vector_client, "collections/describe", target)
            _require_success(result)
            desc = result["data"]
            assert type(desc["collectionID"]) is int and desc["collectionID"] == collection_id, desc
            fields = _checked_fields(desc, name, function_output="generated")
            assert {key: item["type"] for key, item in fields.items()} == {
                "id": "Int64",
                "doc": "VarChar",
                "generated": "SparseFloatVector",
            }
            for item in fields.values():
                assert item["nullable"] is False, item
            pairs = fields["doc"]["params"]
            params = {pair["key"]: pair["value"] for pair in pairs}
            assert len(params) == len(pairs) and params["max_length"] == "512", params
            assert params["enable_analyzer"] == "true", params
            [function] = desc["functions"]
            assert function["name"] == "embed" and type(function["type"]) is int and function["type"] == 1, function
            assert function["inputFieldNames"] == ["doc"] and function["outputFieldNames"] == ["generated"], function
            if indexed:
                assert desc["load"] == "LoadStateLoaded", desc
                [index] = desc["indexes"]
                assert index["fieldName"] == index["indexName"] == "generated" and index["metricType"] == "BM25", index
            else:
                assert desc["load"] == "LoadStateNotLoad", desc
                assert desc["indexes"] == [], desc
                # Collection description can also return an empty list when its index lookup fails.
                listed = self._post(self.vector_client, "indexes/list", target)
                _require_success(listed)
                assert listed["data"] == [], listed
            ids = {key: item["id"] for key, item in fields.items()}
            assert type(function["id"]) is int and function["id"] > 0, function
            return ids, function["id"]

        identity = describe_generated(indexed=False)
        missing = _single_send(self.collection_client).collection_load(collection_name=name)
        _require_code(missing, 700)
        assert _has_reason(_error_message(missing), f"index not found[collection={name}]"), missing
        assert describe_generated(indexed=False) == identity
        spec = {
            "fieldName": "generated",
            "indexName": "generated",
            "metricType": "BM25",
            "indexType": "SPARSE_INVERTED_INDEX",
        }
        reply = self._post(writer, "indexes/create", {**target, "indexParams": [spec]})
        _require_success(reply)
        rows = [{"id": 1, "doc": "snowy mountain mountain"}, {"id": 2, "doc": "software database mountain"}]
        ack = self._post(writer, "entities/insert", {**target, "data": [row.copy() for row in rows]})
        _verify_write(ack, "insert", [1, 2])
        for reload, expected in [(False, rows[::-1]), (True, rows)]:
            if reload:
                _require_success(_single_send(self.collection_client).flush(name))
                self._release(name)
            self._load_and_wait(name, collection_id)
            assert describe_generated(indexed=True) == identity
            self._check_index_definition(name, "generated", "SPARSE_INVERTED_INDEX", "BM25")
            self._assert_count(target, len(rows))
            hits = self._post(
                self.vector_client,
                "entities/search",
                {
                    **target,
                    "annsField": "generated",
                    "data": [row["doc"] for row in expected],
                    "limit": 1,
                    "outputFields": ["doc"],
                    "searchParams": {"metricType": "BM25"},
                    "consistencyLevel": "Strong",
                },
            )
            _require_success(hits)
            _assert_int_list(hits["topks"], [1, 1])
            _assert_int_list([hit["id"] for hit in hits["data"]], [row["id"] for row in expected])
            assert [hit["doc"] for hit in hits["data"]] == [row["doc"] for row in expected], hits
            ranked = self._post(
                self.vector_client,
                "entities/search",
                {
                    **target,
                    "annsField": "generated",
                    "data": ["mountain"],
                    "limit": 2,
                    "outputFields": ["doc"],
                    "searchParams": {"metricType": "BM25"},
                    "consistencyLevel": "Strong",
                },
            )
            _require_success(ranked)
            _assert_int_list(ranked["topks"], [2])
            _assert_int_list([hit["id"] for hit in ranked["data"]], [1, 2])
            assert [hit["doc"] for hit in ranked["data"]] == [row["doc"] for row in rows], ranked
            assert ranked["data"][0]["distance"] > ranked["data"][1]["distance"], ranked
            for hit in hits["data"] + ranked["data"]:
                assert set(hit) == {"id", "doc", "distance"}, hit
                score = hit["distance"]
                assert type(score) in (int, float) and math.isfinite(score) and score > 0, hit

    def _mix_observer(self, *, timeout=10):
        from pymilvus import MilvusClient

        # Dedicated clients connect eagerly. Leave the teardown reserve untouched.
        deadline = self.collection_client.case_deadline
        if deadline is not None:
            timeout = min(timeout, deadline - time.monotonic())
        assert timeout > 0, "Mix observer connection deadline expired"

        # Requests defaults HTTP to port 80, while PyMilvus would silently select 19530.
        endpoint = urlsplit(self.endpoint)
        if endpoint.scheme == "http" and endpoint.port is None:
            endpoint = endpoint._replace(netloc=endpoint.netloc.rstrip(":") + ":80")
        return MilvusClient(
            uri=endpoint.geturl(),
            token=self.collection_client.api_key,
            db_name="default",
            dedicated=True,
            timeout=timeout,
        )
