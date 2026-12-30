"""Running-request REST lifecycle, filtering, and wire contracts."""

import errno
import json
import logging
import os
import re
import traceback
from base64 import b64encode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, LOCK_UN, flock
from math import isfinite
from pathlib import Path
from ssl import SSLCertVerificationError
from time import monotonic, sleep, time
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import numpy as np
import pytest
import requests
from pymilvus import MilvusClient, MilvusException
from urllib3 import exceptions as urllib3_errors
from urllib3.util.ssl_match_hostname import CertificateError
from utils.constant import CaseLabel

WORKLOAD_ROWS = 30_000
NQ = 16_384
TOPK = 10


class _PrivateArgument(str):
    def __repr__(self):
        return "<redacted>"


def rest_endpoint(endpoint):
    endpoint = _PrivateArgument(endpoint)
    try:
        parsed = urlsplit(endpoint)
        # A split token can look like a bare host. Allow proxy segments like /@team,
        # but reject embedded userinfo and /@host:port before sending the token.
        if "@" in parsed.query or "@" in parsed.fragment or re.search(r"(?<!/)@|@[^/]*:", parsed.path):
            raise ValueError
        parsed = parsed._replace(netloc=parsed.netloc.rsplit("@", 1)[-1], query="", fragment="")
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.port == 0:
            raise ValueError
        if re.search(r"\s", parsed.hostname) or re.search(r"[\x00-\x1f\x7f]", endpoint):
            raise ValueError
    except ValueError:
        # A malformed address can put credentials in the path shown by --showlocals.
        parsed = None
        raise ValueError("Invalid REST endpoint, scheme or port. Escape reserved characters or use --token.") from None
    return parsed.geturl()


@pytest.fixture(scope="module")
def rest(pytestconfig):
    return running_requests_rest_client(pytestconfig.getoption("--endpoint"), pytestconfig.getoption("--token"))


def check_request_id(request_id, proxy_id):
    # Only observed requests have server-generated IDs. Unknown IDs are echoed verbatim.
    assert type(proxy_id) is int and 0 < proxy_id < 2**63, proxy_id
    assert isinstance(request_id, str), request_id
    match = re.fullmatch(rf"{proxy_id}-([1-9a-z][0-9a-z]{{0,12}})-([1-9a-z][0-9a-z]{{0,12}})", request_id)
    # Proxy start uses Unix seconds, so the 13-digit millisecond ceiling becomes 10 digits.
    assert match and int(match[1], 36) < 10**10 and int(match[2], 36) < 2**64, (request_id, proxy_id)


def check_queue_time(queued_ms, elapsed_ms, started):
    # A task can start after the Proxy samples elapsed time but before it
    # locks the entry. Allow only the duration of this List or Cancel call.
    if queued_ms > elapsed_ms:
        window_ms = int((monotonic() - started) * 1000) + 1
        assert queued_ms - elapsed_ms <= window_ms, (queued_ms, elapsed_ms, window_ms)


def encode_payload(payload):
    # Keep the wire format and Sonic's byte offsets in sync, including escaped Unicode.
    return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))


class _Authorization(bytes):
    """Send the same UTF-8 bytes as PyMilvus without exposing them in pytest."""

    def __repr__(self):
        return "<redacted>"


def _post_with_status(url, **kwargs):
    # The response hook runs before Requests reads a potentially truncated body.
    http_status = None

    def record_status(response, **options):
        nonlocal http_status
        # Even with redirects disabled, Requests reads the body to prepare Response.next.
        # A timeout there must not turn a rejected redirect into a retried Drop.
        if 300 <= response.status_code < 400:
            response.close()
            raise requests.HTTPError(f"Unexpected HTTP {response.status_code}", response=response)
        http_status = response.status_code

    try:
        return requests.post(url, hooks={"response": record_status}, **kwargs)
    except requests.RequestException as error:
        if type(http_status) is int and 100 <= http_status < 600 and http_status != 200:
            error._running_request_http_status = http_status
            if hasattr(error, "add_note"):
                error.add_note(f"HTTP {http_status}")
        raise


def binding_failure(message):
    # Body read failures and JSON syntax errors can also return 1801 before field binding.
    return any(
        marker in message.lower()
        for marker in (
            "request body should be nil",
            "i/o timeout",
            "unexpected eof",
            "invalid character",
            "unexpected end of json",
        )
    )


def running_requests_rest_client(endpoint, token):
    # Keep ownership across List and Cancel responses for this client's private workload.
    endpoint = _PrivateArgument(endpoint)
    token = _PrivateArgument(token or "")
    endpoint = rest_endpoint(endpoint)
    request_traces = {}
    task_owners = {}
    headers = {"Authorization": _Authorization(f"Bearer {token}", "utf-8")} if token else {}

    def echoes_credentials(message):
        password = token.partition(":")[2]
        values = (token, password if len(password) >= 8 else "")
        detail = message
        # Check the original text and up to two layers of URL escaping.
        for depth in range(3):
            if depth:
                if "%" not in detail:
                    break
                detail = unquote(detail)
            for value in values:
                if not value:
                    continue
                if value in detail or json.dumps(value)[1:-1] in detail:
                    return True
                # Match standard and URL-safe Base64, including omitted padding.
                encoded = b64encode(value.encode("utf-8")).decode("ascii")
                if len(encoded) >= 8:
                    encoded = encoded.rstrip("=")
                if encoded in detail or encoded.replace("+", "-").replace("/", "_") in detail:
                    return True
                if password and value == token:
                    # A permission error may name the caller without exposing a password.
                    if len(token) >= 12 and (token[-12:] in detail or (":" in token[:11] and token[:12] in detail)):
                        return True
                    continue
                if len(value) >= 12 and (value[:12] in detail or value[-12:] in detail):
                    return True
                # Require an explicit truncation marker for short fragments.
                if "..." not in detail and "…" not in detail:
                    continue
                marked = detail.replace("…", "...")
                for size in range(4, min(12, len(value))):
                    if re.search(r"(?<!\w)" + re.escape(value[:size]) + r"\.\.\.", marked) or re.search(
                        r"\.\.\." + re.escape(value[-size:]) + r"(?!\w)", marked
                    ):
                        return True
        return False

    def sanitize_reply(reply, path, payload):
        if not token or not isinstance(reply, dict) or reply.get("code") == 0:
            return reply
        message = reply.get("message")
        if not isinstance(message, str) or not echoes_credentials(message):
            return reply
        # Keep only the original decisions, never a second copy of the raw message.
        reply = _RedactedReply(reply)
        if type(reply.get("code")) is int:
            if path in ("collections/describe", "collections/drop"):
                reply.transient = is_transient_cleanup_error(MilvusException(reply["code"], message))
            elif path == "collections/create":
                reply.phase = create_rejection_phase(reply, payload.get("description", ""))
            if reply["code"] == 1801:
                reply.binding_failure = binding_failure(message)
        # Preserve adjacent cancellation reasons even when no whitespace separates them.
        safe = message.replace(token, "<redacted>")
        password = token.partition(":")[2]
        if len(password) >= 8:
            safe = safe.replace(password, "<redacted>")
        if echoes_credentials(safe):
            safe = re.sub(r"[^\s,;]+", lambda m: "<redacted>" if echoes_credentials(m[0]) else m[0], safe)
        reply["message"] = "<redacted>" if echoes_credentials(safe) else safe
        return reply

    def post(path, payload, timeout=10, *, allow_int64=False, trace_id=None, initial_list=False):
        trace_headers = {"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-00"} if trace_id else {}
        started = monotonic()
        cleanup = path in ("collections/describe", "collections/drop")
        try:
            response = _post_with_status(
                f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
                data=encode_payload(payload),
                headers={
                    "Content-Type": "application/json",
                    **headers,
                    **trace_headers,
                    "Accept-Type-Allow-Int64": str(allow_int64).lower(),
                },
                timeout=timeout,
                # Preserve the configured identity even when Requests finds netrc credentials.
                auth=lambda request: request,
                allow_redirects=False,
                # Keep the setup status available to setup_failure if reading the body fails.
                stream=path.startswith("collections/") or path == "entities/insert",
            )
            received = monotonic()
            # Classify a refusal before a truncated body can turn it into a transient read error.
            if cleanup and response.status_code >= 400:
                response.close()
                if response.status_code == 408:
                    raise requests.Timeout(f"{path} returned HTTP 408", response=response)
                response.raise_for_status()
            if path == "collections/create" and response.status_code in (401, 403):
                # Index and Load authorization can fail after the same HTTP request has created the table.
                try:
                    denial = response.json()
                except requests.exceptions.JSONDecodeError:
                    denial = None
                if isinstance(denial, dict) and type(denial.get("code")) is int:
                    # REST resolves opaque API keys to a username before checking privileges.
                    user = explicit_user(token)
                    principal = re.escape(user) if user else r"[A-Za-z][A-Za-z0-9_.-]*"
                    database = re.escape(payload.get("dbName") or "default")
                    message = denial.get("message")
                    if (
                        response.status_code == 401
                        and denial["code"] == 1800
                        and message == "user hasn't authenticated"
                    ) or (
                        response.status_code == 403
                        and token
                        and (user or ":" not in token)
                        and denial["code"] == 65535
                        and isinstance(message, str)
                        and re.fullmatch(
                            r"rpc error: code = PermissionDenied desc = PrivilegeCreateCollection: "
                            rf"permission deny to {principal} in the `{database}` database",
                            message,
                        )
                    ):
                        del message
                        raise CollectionCreateRejected(sanitize_reply(denial, path, payload), "auth_denied")
                    del message
                del denial
            # A gateway error page can echo the request's Authorization header.
            assert response.status_code == 200, (path, response.status_code)
            body = sanitize_reply(response.json(), path, payload)
        except requests.RequestException as error:
            # HTTP frames can expose raw Authorization bytes in pytest and JUnit.
            raise error.with_traceback(None) from None
        assert isinstance(body, dict) and type(body.get("code")) is int, (path, body)
        if body["code"] != 0:
            message = body.get("message")
            assert isinstance(message, str) and message.strip(), (path, body)
            if body["code"] == 1801:
                invalid = body.binding_failure if isinstance(body, _RedactedReply) else binding_failure(message)
                assert not invalid, (path, body)
        arrays = {
            "requests/running/list": ("requests", "nodeResults"),
            "requests/running/cancel": ("canceled", "notFound", "undetermined", "nodeResults"),
        }.get(path)
        if arrays and body["code"] == 0:
            data = body["data"]
            assert isinstance(data, dict), (path, data)
            for field in arrays:
                assert isinstance(data.get(field), list), (path, field, data)
            rows = data["requests"] if path == "requests/running/list" else data["canceled"]
            node_ids = {answered_node_id(node) for node in data["nodeResults"]}
            assert node_ids and len(node_ids) == len(data["nodeResults"]), data
            seen = set()
            for row in rows:
                for field in (
                    "type",
                    "dbName",
                    "collectionName",
                    "user",
                    "clientAddr",
                    "expr",
                    "state",
                    "traceId",
                ):
                    assert isinstance(row.get(field), str), (path, field, row)
                assert type(row.get("cancellable")) is bool, (path, row)
                for field in ("nq", "topk", "queuedMs"):
                    assert type(row.get(field)) is int and row[field] >= 0, (path, field, row)
                assert type(row.get("elapsedMs")) is int, (path, row)
                if row["elapsedMs"] < 0:
                    # List samples the clock before walking the registry. Only a new registration can race it.
                    assert (
                        initial_list and path == "requests/running/list" and row["requestId"] not in request_traces
                    ), row
                    assert -row["elapsedMs"] <= (received - started) * 1000, row
                # Live Unix milliseconds have 13 digits. Both snapshots can agree on the wrong unit.
                assert type(row.get("startTimeMs")) is int and 10**12 <= row["startTimeMs"] < 10**13, (path, row)
                check_queue_time(row["queuedMs"], row["elapsedMs"], started)
                check_request_id(row["requestId"], row["proxyId"])
                assert row["proxyId"] in node_ids, (path, row)
                original_trace = request_traces.setdefault(row["requestId"], row["traceId"])
                assert original_trace == row["traceId"], (path, original_trace, row)
                if path == "requests/running/list":
                    assert row["requestId"] not in seen, row
                    seen.add(row["requestId"])
                    for field in ("collectionName", "dbName", "user"):
                        if payload.get(field):
                            assert row[field] == payload[field], (field, row)
                    if (payload.get("minElapsedMs") or 0) > 0:
                        assert row["elapsedMs"] >= payload["minElapsedMs"], row
                if row["state"] == "Queued":
                    assert row["queuedMs"] == 0, (path, row)
                tasks = row["taskIds"]
                assert isinstance(tasks, list), (path, row)
                for task in tasks:
                    if allow_int64:
                        assert type(task) is int and 0 < task < 2**63, (path, task)
                    else:
                        assert isinstance(task, str) and re.fullmatch(r"[1-9][0-9]{0,18}", task), (path, task)
                        assert int(task) < 2**63, (path, task)
                    key = (row["proxyId"], int(task))
                    owner = task_owners.setdefault(key, row["requestId"])
                    assert owner == row["requestId"], (path, key, owner, row["requestId"])
                assert len(tasks) == len(set(tasks)), (path, "duplicate task IDs", tasks)
                if row["state"] == "Running":
                    assert tasks, (path, row)
        return body

    return post


def sdk_endpoint_for_rest(endpoint):
    """Use the REST origin. PyMilvus interprets a proxy path as a database or a local .db file."""
    parsed = urlsplit(endpoint)
    netloc = parsed.netloc
    if parsed.port is None:
        port = 443 if parsed.scheme == "https" else 80
        netloc = f"{netloc.removesuffix(':')}:{port}"
    return parsed._replace(netloc=netloc, path="").geturl()


def successful(post, path, payload, timeout=10):
    body = post(path, payload, timeout)
    assert body["code"] == 0, body
    return body["data"]


@pytest.fixture(scope="module")
def single_proxy_id(rest):
    data = successful(rest, "requests/running/list", {"collectionName": f"missing_{uuid4().hex}"})
    assert data["requests"] == []
    if len(data["nodeResults"]) > 1:
        pytest.skip("Requires a single Proxy")
    return single_node_id(data)


def single_node_id(data):
    nodes = data["nodeResults"]
    assert len(nodes) == 1, data
    return nodes[0]["nodeId"]


def answered_node_id(node):
    assert type(node["code"]) is int and node["code"] == 0 and node["message"] == "", node
    assert node["unimplemented"] is False, node
    assert type(node["nodeId"]) is int and node["nodeId"] > 0, node
    return node["nodeId"]


def search_summary(outcome):
    # A successful response can contain over 160,000 hits.
    return {
        "code": outcome["code"],
        "hits": len(outcome["data"]) if isinstance(outcome.get("data"), list) else None,
        "groups": len(outcome["topks"]) if isinstance(outcome.get("topks"), list) else None,
        "message": str(outcome.get("message", ""))[:256],
    }


@contextmanager
def running_search(search, *args, **kwargs):
    # Shutdown already waits for the request. Preserve late failures alongside List/Cancel errors.
    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search, *args, **kwargs)
        try:
            yield call
        except BaseException as original:
            if not call.cancelled():
                error = call.exception()
                if error is not None and error is not original:
                    if hasattr(original, "add_note"):
                        status = getattr(error, "_running_request_http_status", None)
                        detail = f"HTTP {status}" if status is not None else str(error)[:256]
                        original.add_note(f"Concurrent Search: {type(error).__name__}: {detail}")
                elif error is None:
                    reply = call.result()
                    if (
                        isinstance(reply, dict)
                        and "code" in reply
                        and (type(reply["code"]) is not int or reply["code"] != 0)
                        and hasattr(original, "add_note")
                    ):
                        original.add_note(f"Concurrent Search: {search_summary(reply)}")
            raise


def require_pending_search(call, message):
    if call.done():
        pytest.fail(f"{message}: {search_summary(call.result())}")


def explicit_user(token):
    # Opaque keys do not tell us the caller's username.
    user, _, password = (token or "").partition(":")
    return user if user and password else None


def probe_succeeded(response):
    if response.status_code != 200:
        return False
    body = response.json()
    assert isinstance(body, dict) and type(body.get("code")) is int, body
    if body["code"] != 0:
        return False
    assert body["data"]["requests"] == []
    return True


@pytest.fixture(scope="module")
def expected_request_user(pytestconfig):
    # The REST server ignores even explicit credentials when authorization is disabled.
    endpoint = rest_endpoint(pytestconfig.getoption("--endpoint"))
    probe = _post_with_status(
        f"{endpoint.rstrip('/')}/v2/vectordb/requests/running/list",
        json={"collectionName": f"missing_{uuid4().hex}"},
        timeout=10,
        auth=lambda request: request,
        allow_redirects=False,
    )
    if probe_succeeded(probe):
        return ""
    assert probe.status_code == 401, f"Unexpected unauthenticated running/list response: {probe.status_code}"
    return explicit_user(pytestconfig.getoption("--token"))


class ListPoll:
    """Poll immediately on the first three misses, then resume the normal interval."""

    def __init__(self, interval):
        self.interval = interval
        self.immediate = 3

    def pause(self, *, observed=False):
        if not observed and self.immediate:
            self.immediate -= 1
            return
        sleep(self.interval)


def initial_search_rows(rest, filters, node_id, *, confirm=True):
    body = rest("requests/running/list", filters, initial_list=True)
    assert body["code"] == 0, body
    assert single_node_id(body["data"]) == node_id
    rows = body["data"]["requests"]
    if confirm and len(rows) == 1 and rows[0]["elapsedMs"] < 0:
        first = rows[0]
        assert first["state"] in ("Queued", "Running") and first["cancellable"], first
        confirmed = successful(rest, "requests/running/list", filters)
        assert single_node_id(confirmed) == node_id
        rows = confirmed["requests"]
        check_live_snapshot(first, live_search_row(rows))
    return rows


def live_search_row(rows, call=None):
    if not rows and call is not None:
        # Unregistration can precede delivery of the original RPC failure.
        # This snapshot is mandatory, even if the response turns out to be successful.
        require_pending_search(call, "Search completed before the next snapshot")
    assert rows, "Test requires the observed Search to remain visible until Cancel"
    assert len(rows) == 1, ("Unexpected extra requests in the private collection", rows)
    return rows[0]


def check_search_identity(row, collection, node_id, expr, trace_id, expected_user, *, previous=None):
    if previous is not None:
        # The first observation pins the submitted parameters, even if the Search is still queued.
        check_live_snapshot(previous, row)
        return
    if expected_user is None:  # An API key authenticates a user without exposing its name.
        assert row["user"], row
    else:
        assert row["user"] == expected_user, row
    assert row["traceId"] == trace_id, row
    assert row["type"] == "Search" and row["expr"] == expr, row
    assert row["collectionName"] == collection and row["dbName"] == "default", row
    assert row["proxyId"] == node_id and row["cancellable"] is True, row
    assert row["state"] in ("Queued", "Running"), row
    assert (row["nq"], row["topk"]) == (NQ, TOPK), row


def check_live_snapshot(previous, current):
    # Changing the observer must not change the Search owner or reset its progress.
    for field in (
        "requestId",
        "user",
        "traceId",
        "proxyId",
        "dbName",
        "collectionName",
        "clientAddr",
        "startTimeMs",
        "type",
        "expr",
        "nq",
        "topk",
    ):
        assert type(current[field]) is type(previous[field]) and current[field] == previous[field], (
            field,
            previous,
            current,
        )
    assert current["cancellable"] is True and current["state"] in ("Queued", "Running"), current
    assert current["elapsedMs"] >= previous["elapsedMs"], (previous, current)
    # Wire types are checked when decoding. Compare exact IDs even when the int64 header changes.
    assert set(map(int, previous["taskIds"])) <= set(map(int, current["taskIds"])), (previous, current)
    if previous["state"] == "Running":
        assert current["state"] == "Running" and current["queuedMs"] == previous["queuedMs"], (previous, current)


@contextmanager
def rest_workload_slot(directory):
    # Local xdist workers share a parent basetemp even under the default scheduler.
    path = directory / "running-requests-rest-workload.lock"
    with path.open("a") as slot:
        deadline = monotonic() + 240
        while monotonic() < deadline:
            try:
                flock(slot, LOCK_EX | LOCK_NB)
            except BlockingIOError:
                sleep(0.05)
            else:
                yield
                return
        pytest.fail("Timed out waiting for the REST running-request workload slot")


class CollectionCreateRejected(AssertionError):
    """Create was rejected before execution or reached a capacity limit; teardown still checks Describe."""

    def __init__(self, reply, phase):
        super().__init__(reply)
        self.phase = phase


def create_rejection_phase(reply, owner):
    # HTTP Create also builds the index. These schema checks precede both operations.
    if reply["code"] == 1100:
        match = re.fullmatch(
            r"invalid dimension: 128 of field vector\. float vector dimension should be in range 2 ~ "
            r"([0-9]{1,3}): invalid parameter",
            reply["message"],
        )
        description_limit = re.fullmatch(
            r"the length of a collection description must not exceed ([-+]?[0-9]{1,18}) bytes: invalid parameter",
            reply["message"],
        )
        if description_limit and len(owner.encode("utf-8")) > int(description_limit[1]):
            return "description_limit"
        # The REST schema has two fields and a single vector.
        if match and int(match[1]) < 128:
            return "dimension_rejected"
        if re.fullmatch(r"maximum field's number should be limited to [01]: invalid parameter", reply["message"]):
            return "field_limit"
    # The HTTP limiter runs before dispatch. Both capacity checks precede broadcast
    # but can follow a coordinator replay, so teardown still verifies ownership.
    if reply["code"] == 102:
        return "quota_exceeded"
    if reply["code"] == 250:
        return "capacity_exceeded"
    if reply["code"] == 1807 and reply["message"].startswith("request is rejected by limiter, error: "):
        if reply["message"].startswith("request is rejected by limiter, error: quota exceeded[reason="):
            return "force_denied"
        return "limiter_rejected"
    return None


def connection_failed_before_send(error):
    # This client uses Requests' default adapter (no retries) and disables redirects.
    if isinstance(error, requests.ConnectTimeout):
        return True
    if not error.args or not isinstance(error.args[0], urllib3_errors.MaxRetryError):
        return False
    reason = error.args[0].reason
    if isinstance(reason, urllib3_errors.ProxyError):
        reason = reason.original_error
    if isinstance(reason, urllib3_errors.SSLError):
        # Only certificate verification proves a handshake failure. TLS reads can also fail.
        return bool(reason.args) and isinstance(reason.args[0], (SSLCertVerificationError, CertificateError))
    # Includes NewConnectionError and NameResolutionError, but not an interrupted write.
    return isinstance(reason, urllib3_errors.ConnectTimeoutError)


def create_outcome_uncertain(state):
    return not state["ready"] and state.get("recovery") not in (
        "created",
        "not_sent",
        "dropping",
        "dropped",
        "auth_denied",
        "quota_exceeded",
        "capacity_exceeded",
        "force_denied",
        "dimension_rejected",
        "field_limit",
        "description_limit",
        "limiter_rejected",
    )


class CleanupStopped(RuntimeError):
    """A final ownership or visibility decision that must not be retried."""


def _single_cleanup_error_summary(error):
    # HTTP exceptions can include URLs, headers and server-controlled response text.
    if isinstance(error, CleanupStopped):
        return str(error)
    if isinstance(error, (requests.HTTPError, requests.Timeout)) and error.response is not None:
        return f"HTTP {error.response.status_code}"
    if isinstance(error, MilvusException) and type(error.code) is int:
        return f"Milvus code {error.code}"
    return type(error).__name__


def cleanup_error_statuses(error):
    seen = set()
    parts = []
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        for summary in (_single_cleanup_error_summary(current), *vars(current).get("_cleanup_statuses", ())):
            if summary not in parts:
                parts.append(summary)
        current = current.__cause__
    return parts


def cleanup_error_summary(error):
    parts = cleanup_error_statuses(error)
    if len(parts) <= 1:
        return parts[0] if parts else type(error).__name__
    return f"{parts[0]} ({'; '.join(parts[1:])})"


_SETUP_FAILURE = re.compile(
    r"(?:HTTP [0-9]{3}|Milvus code [0-9]{1,10}|CollectionCreateRejected|[A-Za-z]{0,40}(?:Error|Timeout)|Failed)"
    r" at load_rest_collection:[0-9]{1,6}"
)


def setup_failure(error):
    # Keep the exact failing check and status, never the traceback, URL or response.
    line = None
    status = _single_cleanup_error_summary(error) if isinstance(error, requests.HTTPError) else type(error).__name__
    for frame, lineno in traceback.walk_tb(error.__traceback__):
        if frame.f_globals is not globals():
            continue
        if frame.f_code.co_name == "mark_created":
            return None  # Do not repeat a failed checkpoint write for diagnostics.
        if frame.f_code is load_rest_collection.__code__:
            line = lineno
        if line and frame.f_code.co_name in ("load_rest_collection", "successful", "post"):
            values = frame.f_locals
            body = values.get("reply" if frame.f_code is load_rest_collection.__code__ else "body")
            if isinstance(body, dict) and type(body.get("code")) is int and 0 < body["code"] <= 2**31 - 1:
                status = f"Milvus code {body['code']}"
            if frame.f_code.co_name == "post":
                http = getattr(values.get("response"), "status_code", None)
                if type(http) is int and 100 <= http < 600 and http != 200:
                    status = f"HTTP {http}"
    detail = f"{status} at load_rest_collection:{line}"
    return detail if _SETUP_FAILURE.fullmatch(detail) else None


def setup_failures(state):
    details = state.get("setup_failures")
    if not isinstance(details, list):
        return []
    return [detail for detail in details[:2] if isinstance(detail, str) and _SETUP_FAILURE.fullmatch(detail)]


def include_recovery_failures(error, state):
    details = setup_failures(state)
    if details and hasattr(error, "add_note"):
        error.add_note(f"Earlier setup failures: {', '.join(details)}")
    # A different worker can resume a recovery after its transient budget was exhausted.
    previous = state.get("recovery_statuses")
    if not isinstance(previous, list):
        return
    current = cleanup_error_statuses(error)
    for status in previous:
        if isinstance(status, str) and re.fullmatch(RestWorkload.transient_code, status) and status not in current:
            vars(error).setdefault("_cleanup_statuses", []).append(status)
            current.append(status)
            if hasattr(error, "add_note"):
                error.add_note(f"Earlier recovery failure: {status}")


class _RedactedReply(dict):
    """Keep validation and recovery decisions separate from printable diagnostics."""

    transient = None
    phase = None
    binding_failure = False


def is_transient_cleanup_error(error):
    if isinstance(error, requests.HTTPError):
        return error.response is not None and error.response.status_code in (502, 503, 504)
    if isinstance(error, MilvusException):
        if hasattr(error, "_cleanup_transient"):
            return error._cleanup_transient
        code = error.code
        # HTTP 1807 covers both transient admission failures and permanent quota denials.
        if code == 1807:
            if error.message == (
                "request is rejected by limiter, error: quota baseline has not been installed: service not ready"
            ):
                return True
            return isinstance(error.message, str) and error.message.startswith(
                "request is rejected by limiter, error: request is rejected by grpc RateLimiter middleware, "
                "please retry later: rate limit exceeded[rate="
            )
        # REST omits the legacy status and retry flag. Match the Proxy admission errors exactly.
        if code == 4:
            return (
                isinstance(error.message, str)
                and re.fullmatch(r"too many concurrent requests, queue is full\[limit=[0-9]+\]", error.message)
                is not None
            )
        if code == 1:
            return (
                isinstance(error.message, str)
                and re.fullmatch(
                    r"(?:state code: (?:Initializing|Abnormal|StandBy|Stopping): )?service not ready", error.message
                )
                is not None
            )
        return code in (2, 10001)
    return isinstance(
        error,
        (
            requests.Timeout,
            requests.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            TimeoutError,
            ConnectionError,
        ),
    )


def is_terminal_cleanup_error(error):
    seen = set()
    current = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, CleanupStopped) or not is_transient_cleanup_error(current):
            return True
        current = current.__cause__
    return False


def valid_ownership_record(state):
    return (
        isinstance(state, dict)
        and isinstance(state.get("collection"), str)
        and isinstance(state.get("owner"), str)
        and re.fullmatch(r"running_requests_[0-9a-f]{32}", state["collection"]) is not None
        and re.fullmatch(r"[0-9a-f]{32}", state["owner"]) is not None
    )


def save_workload_state(record, state):
    pending = record.with_suffix(".tmp")
    pending.write_text(json.dumps(state))
    pending.replace(record)


def reconcile_rest_workload(directory, config):
    """Recover only this run's abandoned collection after xdist teardown."""
    with (directory / "running-requests.users").open("a") as lease:
        # A terminated worker can still hold the lease briefly after xdist returns.
        release_deadline = monotonic() + 3
        while True:
            try:
                flock(lease, LOCK_EX | LOCK_NB)
                break
            except BlockingIOError:
                if monotonic() >= release_deadline:
                    return ["Refusing cleanup while a REST worker still holds the lease"]
                sleep(0.05)
        client = None
        deadline = monotonic() + 95

        def bounded_call(path, payload, timeout):
            nonlocal client
            if client is None:
                client = running_requests_rest_client(config.getoption("--endpoint"), config.getoption("--token"))
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise CleanupStopped("REST controller cleanup budget exhausted")
            return client(path, payload, timeout=min(timeout, remaining))

        failures = []
        saw_record = False
        for name in ("running-requests.json", "running-requests.failed"):
            record = directory / name
            try:
                try:
                    raw = record.read_text()
                except FileNotFoundError:
                    continue
                except OSError as error:
                    if error.errno != errno.EIO:
                        raise
                    # Recover the worker verdict after one local I/O fault. Never replay cleanup itself.
                    failures.append(f"{name}: initial read failed (EIO)")
                    raw = record.read_text()
                saw_record = True
                state = json.loads(raw)
                if valid_ownership_record(state) and state.get("cleanup_stopped"):
                    state["cleanup_reported"] = getattr(config, "_running_request_cleanup", None) == state["collection"]
                RestWorkload.cleanup_state(record, bounded_call, state)
            except Exception as error:
                failures.append(f"{name}: {cleanup_error_summary(error)}")
        if not saw_record and not failures:
            # A quarantined checkpoint predates the failed Drop. Never replay it.
            previous, detail = RestWorkload.quarantined_error(directory)
            acknowledged = getattr(config, "_running_request_cleanup", None)
            if detail and (previous is None or previous["collection"] != acknowledged):
                failures.append(detail)
        return failures


class RestWorkload:
    """One private collection per pytest run, including local xdist workers."""

    # Each recovery can exhaust lookup, Drop or confirmation. Carry distinct
    # statuses across both recoveries and final cleanup, even if a write fails.
    transient_code = (
        r"(?:Milvus code [0-9]{1,10}|HTTP (?:408|50[234])|Timeout|TimeoutError|ReadTimeout|ConnectTimeout|"
        r"ConnectionError|ProxyError|SSLError|ChunkedEncodingError)"
    )
    stop_code = re.compile(
        rf"(?:Milvus code [0-9]{{1,10}}|HTTP [0-9]{{3}})(?: \(({transient_code}(?:; {transient_code}){{0,13}})\))?"
    )

    @classmethod
    def valid_stop_code(cls, detail):
        if not isinstance(detail, str) or len("running-requests.stopped-") + len(detail) > 255:
            return False
        match = cls.stop_code.fullmatch(detail)
        if not match:
            return False
        statuses = match[1].split("; ") if match[1] else []
        return len(statuses) == len(set(statuses))

    def __init__(self, directory, *, failfast_module=None, config=None):
        self.failfast_module = failfast_module
        self.config = config
        self.in_use = False
        self.cleanup_handed_off = False
        self.recovery_report = None
        self.stopping = directory / "running-requests.stopping"
        self.directory = directory
        self.state = directory / "running-requests.json"
        # A crash releases flock before xdist's replacement collects its queued tests.
        # Append one byte per worker entry and exit under the shared lease.
        self.lease = None
        self.lease_error = None
        try:
            self.lease = (directory / "running-requests.users").open("a+b", buffering=0)
            flock(self.lease, LOCK_SH)
            if config is not None:
                self.lease.write(b"+")
        except OSError as error:
            # Do not hold the lock through a traceback or fail collection of unrelated tests.
            if self.lease is not None:
                self.lease.close()
            self.lease_error = f"Cannot register REST workload lease: {error}"

    def save(self, state):
        try:
            save_workload_state(self.state, state)
        except OSError:
            if state.get("cleanup_stopped"):
                # Never leave a terminal denial queued for another worker or the controller.
                # A rerun can replace the original failure. Preserve the sanitized
                # verdict in the rename when the filesystem cannot accept a write.
                detail = state.get("cleanup_error", "")
                suffix = ".stopped"
                if self.valid_stop_code(detail):
                    suffix += f"-{detail}"
                try:
                    self.state.replace(self.state.with_suffix(suffix))
                    self.cleanup_handed_off = self.config is not None
                except OSError:
                    logging.warning("Failed to quarantine REST cleanup record for %s", state["collection"])
            raise

    def save_setup_outcome(self, state):
        try:
            self.save(state)
        except OSError:
            # No consumer received the workload. Preserve the outcome for the next
            # worker without repeating setup or hiding the original write failure.
            try:
                self.save(dict(state, active=False))
            except OSError:
                logging.warning("Failed to persist REST setup outcome for %s", state["collection"])
            raise

    def cleanup(self, rest):
        self.cleanup_handed_off = False
        # Keep the verified state under the lease. A second read after a permanent
        # denial can fail and leave the controller an obsolete Drop checkpoint.
        state = json.loads(self.state.read_text())
        if self.config is not None and valid_ownership_record(state) and state.get("cleanup_stopped"):
            # Only the controller knows whether the recovery report was delivered.
            return
        try:
            self.cleanup_state(self.state, rest, state)
        except Exception as error:
            terminal = is_terminal_cleanup_error(error)
            if not terminal:
                try:
                    pending = self.state.exists()
                except OSError as io_error:
                    raise io_error from error
                if not pending:
                    # Reconciliation already removed the record. Report the original error locally.
                    raise
            if valid_ownership_record(state):
                if terminal:
                    state["cleanup_stopped"] = True
                    state["cleanup_error"] = cleanup_error_summary(error)
                else:
                    state["worker_error"] = cleanup_error_summary(error)
                try:
                    self.save(state)
                except OSError:
                    logging.warning("Failed to persist REST cleanup state for %s", state["collection"])
                else:
                    self.cleanup_handed_off = True
            else:
                # The controller also rejects invalid ownership records without sending a Drop.
                self.cleanup_handed_off = True
            failed = self.state.with_suffix(".failed")
            try:
                if not failed.exists():
                    self.state.replace(failed)
            except OSError:
                # The controller also reads the original .json record.
                logging.warning("Failed to move REST cleanup state to %s", failed.name)
            raise

    @staticmethod
    def cleanup_state(record, rest, state):
        if not valid_ownership_record(state):
            raise CleanupStopped("Invalid REST running-request ownership record")
        phase = state.get("recovery")
        uncertain = create_outcome_uncertain(state)
        if state.get("cleanup_stopped"):
            if state.get("cleanup_reported"):
                try:
                    record.unlink(missing_ok=True)
                except OSError:
                    logging.warning("Failed to remove reported REST cleanup record %s", record.name)
                return
            detail = state.get("cleanup_error")
            if isinstance(detail, str) and detail:
                raise CleanupStopped(detail)
            raise CleanupStopped(f"Worker could not verify creation or ownership of {state['collection']}")
        if uncertain and state.get("check_until") is None:
            # A killed worker and its controller share one visibility window.
            state["check_until"] = monotonic() + 60
            try:
                save_workload_state(record, state)
            except OSError:
                logging.warning("Failed to persist REST visibility deadline for %s", state["collection"])
        worker_error = state.get("worker_error")

        def mark_owned():
            # Even a ready collection can have an in-flight Drop when the controller takes over.
            if state.get("recovery") not in ("dropping", "dropped"):
                state.update(ready=False, recovery="dropping")
                try:
                    save_workload_state(record, state)
                except OSError:
                    # Checkpoint failures must not prevent cleanup of a verified collection.
                    logging.warning("Failed to persist REST Drop checkpoint for %s", state["collection"])

        try:
            drop_rest_collection(
                rest,
                state["collection"],
                state["owner"],
                uncertain=uncertain,
                phase=phase,
                create_deadline=state.get("check_until"),
                on_cleaned=record.unlink,
                on_owned=mark_owned,
            )
        except Exception as error:
            # The worker summary already includes recovery history. Append only the controller's own error.
            controller_error = cleanup_error_summary(error)
            include_recovery_failures(error, state)
            if isinstance(worker_error, str) and worker_error:
                if cleanup_error_summary(error) != worker_error:
                    raise CleanupStopped(f"{worker_error}; {controller_error}") from None
            raise
        if isinstance(worker_error, str) and worker_error:
            raise CleanupStopped(worker_error)

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_logreport(self, report):
        recovery = self.recovery_report if report.when == "setup" else None
        self.recovery_report = None
        if not self.lease_error and report.failed and report.nodeid.split("::", 1)[0] == self.failfast_module:
            self.drain_on_failure(report, recovery)
        if recovery and report.failed and self.config is not None:
            report.running_request_cleanup = recovery
        result = yield
        if recovery and report.failed and self.config is None:
            try:
                with rest_workload_slot(self.directory):
                    try:
                        state = self.read_verdict(self.state)
                    except FileNotFoundError:
                        state, _ = self.quarantined_error(self.directory)
                    if state and state.get("collection") == recovery and state.get("cleanup_stopped"):
                        state["cleanup_reported"] = True
                        self.save(state)
            except (OSError, ValueError, pytest.fail.Exception):
                logging.warning("Failed to acknowledge REST recovery error for %s", recovery)
        return result

    @staticmethod
    def read_verdict(record):
        try:
            raw = record.read_text()
        except OSError as error:
            if error.errno != errno.EIO:
                raise
            # A missed acknowledgment would make the controller report the same failure again.
            logging.warning("Initial read of REST cleanup verdict failed for %s (EIO)", record.name)
            raw = record.read_text()
        return json.loads(raw)

    @classmethod
    def quarantined_error(cls, directory):
        # A directory read failure must not look like an empty recovery queue.
        try:
            records = list(directory.iterdir())
        except OSError as error:
            if error.errno != errno.EIO:
                raise
            records = list(directory.iterdir())
        for record in records:
            if record.name != "running-requests.stopped" and not record.name.startswith("running-requests.stopped-"):
                continue
            try:
                previous = cls.read_verdict(record)
            except (OSError, ValueError):
                previous = None
            if not valid_ownership_record(previous):
                previous = None
            detail = record.name.partition(".stopped-")[2]
            if cls.valid_stop_code(detail):
                message = f"Shared REST collection cleanup stopped: {detail}"
            else:
                message = "Shared REST collection cleanup stopped before its verdict could be saved"
            if previous is not None:
                previous.update(cleanup_stopped=True, cleanup_error=message)
            return previous, message
        return None, None

    def drain_on_failure(self, report, recovery):
        # With -x, xdist can terminate workers during sessionfinish. Drain this
        # module's workload before forwarding a final failure (never a rerun).
        state = None
        try:
            try:
                self.stopping.touch(exist_ok=False)
            except FileExistsError:
                return
            if recovery:
                return
            # Without rerunfailures, call reports precede fixture teardown.
            with nullcontext() if self.in_use else rest_workload_slot(self.directory):
                if self.state.exists():
                    state = json.loads(self.state.read_text())
                    # Leave the terminal verdict in place for the controller.
                    if state.get("cleanup_stopped"):
                        return
                    option = self.config.getoption
                    self.cleanup(running_requests_rest_client(option("--endpoint"), option("--token")))
        except (Exception, pytest.fail.Exception) as error:
            detail = cleanup_error_summary(error)
            report.sections.append(("REST running-request cleanup", detail))
            if self.cleanup_handed_off:
                return
            # A reconciled Drop may already have removed the record. xdist can
            # discard later worker reports under -x, so delegate just the error.
            failed = self.state.with_suffix(".failed")
            if valid_ownership_record(state) and not self.state.exists() and not failed.exists():
                try:
                    save_workload_state(failed, dict(state, cleanup_stopped=True, cleanup_error=detail))
                    return
                except OSError:
                    logging.warning("Failed to persist REST cleanup report for %s", state["collection"])
            if hasattr(report.longrepr, "addsection"):
                report.longrepr.addsection("REST running-request cleanup", detail)

    @staticmethod
    def report_cleanup_error(config, detail):
        config.hook.pytest_collectreport(
            report=pytest.CollectReport(
                nodeid="REST running-request cleanup", outcome="failed", result=None, longrepr=detail
            )
        )

    def pytest_sessionfinish(self, session):
        if self.lease_error:
            return
        with self.lease:
            try:
                if self.config is not None:
                    self.lease.write(b"-")
                flock(self.lease, LOCK_UN)
                flock(self.lease, LOCK_EX | LOCK_NB)
                if self.config is not None:
                    # After a crash only the controller knows that all replacements have finished.
                    self.lease.seek(0)
                    events = self.lease.read()
                    if events.count(b"+") != events.count(b"-"):
                        return
            except BlockingIOError:
                return
            except OSError:
                if self.config is None:
                    raise
                logging.warning("Cannot verify REST worker exits, deferring cleanup to the controller")
                return
            if self.state.exists():
                option = session.config.getoption
                try:
                    self.cleanup(running_requests_rest_client(option("--endpoint"), option("--token")))
                except Exception as error:
                    if hasattr(session.config, "workerinput") and self.cleanup_handed_off:
                        # The controller reports this persisted failure once, including in JUnit.
                        return
                    if session.exitstatus == pytest.ExitCode.OK:
                        session.exitstatus = pytest.ExitCode.TESTS_FAILED
                    # xdist can discard sessionfinish exceptions. This worker may have no
                    # current test, so send a failure independent of any test item.
                    self.report_cleanup_error(session.config, cleanup_error_summary(error))


def pytest_generate_tests(metafunc):
    config = metafunc.config
    if "rest_search_workload" not in metafunc.fixturenames or not hasattr(config, "workerinput"):
        return
    plugins = config.pluginmanager
    if not plugins.hasplugin("running-requests-workload"):
        directory = Path(config.getoption("basetemp")).parent
        module = metafunc.definition.nodeid.split("::", 1)[0] if config.getoption("maxfail") == 1 else None
        plugins.register(RestWorkload(directory, failfast_module=module, config=config), "running-requests-workload")


@pytest.fixture(scope="module")
def rest_workload(request, tmp_path_factory):
    plugins = request.config.pluginmanager
    shared = plugins.getplugin("running-requests-workload")
    if shared is None:
        shared = RestWorkload(tmp_path_factory.mktemp("running-requests"))
        plugins.register(shared, "running-requests-workload")
    return shared


@pytest.fixture
def rest_search_workload(rest, single_proxy_id, rest_workload):
    shared = rest_workload
    if shared.lease_error:
        pytest.fail(shared.lease_error)
    with rest_workload_slot(shared.directory):
        if shared.stopping.exists():
            pytest.skip("REST workload is shutting down after a final failure with -x")
        previous, detail = shared.quarantined_error(shared.directory)
        if detail:
            error = pytest.fail.Exception(detail)
            if previous is not None:
                shared.recovery_report = previous["collection"]
                include_recovery_failures(error, previous)
            raise error
        state = json.loads(shared.state.read_text()) if shared.state.exists() else None
        recovered_state = None
        if state is not None and not state["ready"]:
            if state.get("cleanup_stopped"):
                shared.recovery_report = state["collection"]
                error = pytest.fail.Exception(
                    f"Shared REST collection cleanup stopped: {state.get('cleanup_error') or state['collection']}"
                )
                include_recovery_failures(error, state)
                raise error
            rejection = {
                "auth_denied": "Shared REST collection creation denied by authentication or authorization",
                "quota_exceeded": "Shared REST collection creation rejected by the collection limit (102)",
                "capacity_exceeded": "Shared REST collection creation rejected by the general capacity limit (250)",
                "description_limit": "Shared REST collection description exceeds the Proxy limit (1100)",
                "field_limit": "Shared REST collection exceeds the Proxy field limit (1100)",
                "dimension_rejected": "Shared REST collection dimension exceeds the Proxy limit (1100)",
                "force_denied": "Shared REST collection creation denied by the DDL quota (1807)",
            }.get(state.get("recovery"))
            if rejection or state.get("rebuilt"):
                error = pytest.fail.Exception(rejection or "Shared REST collection setup failed after recovery")
                include_recovery_failures(error, state)
                raise error
            # Share one recovery and one interrupted recovery's resume across
            # workers. Later items must not restart the entire timeout budget.
            if state.get("recovery_attempts", 0) >= 2:
                error = pytest.fail.Exception("Shared REST collection recovery exhausted")
                include_recovery_failures(error, state)
                raise error
            state["recovery_attempts"] = state.get("recovery_attempts", 0) + 1
            # Resume a dead worker's cleanup without treating a missing, unconfirmed Create as success.
            phase = state.get("recovery")
            if phase is None:
                state["recovery"] = "checking"
                state.setdefault("check_until", monotonic() + 60)
            try:
                shared.save(state)
            except OSError as error:
                include_recovery_failures(error, state)
                raise

            interrupted_phase = None

            def mark_recovery_drop(status):
                nonlocal interrupted_phase
                interrupted_phase = state["recovery"] if status == "dropping" else None
                state["recovery"] = status
                shared.save(state)
                interrupted_phase = None

            try:
                recovered = drop_rest_collection(
                    rest,
                    state["collection"],
                    state["owner"],
                    uncertain=create_outcome_uncertain(state),
                    phase=phase,
                    create_deadline=state.get("check_until"),
                    mark_recovery_drop=mark_recovery_drop,
                )
            except Exception as error:
                # If the pre-Drop write failed, no RPC was sent. Keep the existing
                # ownership record so teardown can verify the owner and clean up.
                include_recovery_failures(error, state)
                if interrupted_phase is not None:
                    # A rerun can replace this report. Carry earlier RPC failures
                    # without advancing the checkpoint for the unsent Drop.
                    statuses = [
                        status
                        for status in cleanup_error_statuses(error)
                        if re.fullmatch(RestWorkload.transient_code, status)
                    ]
                    if not statuses or statuses == state.get("recovery_statuses"):
                        raise
                    state.update(recovery=interrupted_phase, recovery_statuses=statuses)
                elif is_terminal_cleanup_error(error):
                    state["cleanup_stopped"] = True
                    state["cleanup_error"] = cleanup_error_summary(error)
                    shared.recovery_report = state["collection"]
                else:
                    state["recovery_statuses"] = cleanup_error_statuses(error)
                try:
                    if interrupted_phase is not None or state.get("cleanup_stopped"):
                        shared.save(state)
                    else:
                        # Persist transient diagnostics without repeating any recovery RPC.
                        shared.save_setup_outcome(state)
                except OSError:
                    logging.warning("REST recovery checkpoint write raised an error for %s", state["collection"])
                raise
            if recovered:
                previous = state.get("recovery_statuses")
                if isinstance(previous, list):
                    recovered.extend(item for item in previous if isinstance(item, str) and item not in recovered)
                state["recovery_statuses"] = recovered
                recovered_state = state
        previous_statuses = state.get("recovery_statuses") if state else None
        previous_setup = setup_failures(state) if state else []
        if state is None or not state["ready"]:
            state = {
                "rebuilt": state is not None,
                "collection": f"running_requests_{uuid4().hex}",
                "owner": uuid4().hex,
                "ready": False,
            }
            if previous_setup:
                state["setup_failures"] = previous_setup
            if previous_statuses:
                state["recovery_statuses"] = previous_statuses
        if state.get("active"):
            # The previous worker died while holding the slot. Its Search may still be live.
            listed = successful(rest, "requests/running/list", {"collectionName": state["collection"]})
            assert single_node_id(listed) == single_proxy_id and not listed["requests"], listed

        create_recorded = False

        def mark_creating():
            # Finish local vector allocation before recording a potentially in-flight Create.
            nonlocal create_recorded
            shared.save(state)
            create_recorded = True

        def mark_created():
            state["recovery"] = "created"
            shared.save(state)

        # Share the collection, but keep the large query payload local to this item.
        try:
            workload = prepare_rest_search_workload(
                rest, single_proxy_id, state, on_creating=mark_creating, on_created=mark_created
            )
        except (Exception, pytest.fail.Exception) as error:
            # Another worker may report the final recovery guard before either
            # builder reruns. Share diagnostics under the existing workload lock.
            if state["ready"]:
                raise
            # This builder may be the final attempt, with no later recovery guard.
            include_recovery_failures(error, state)
            if not create_recorded:
                if recovered_state is not None:
                    # No new Create was sent. Keep the old generation's diagnostics for the next worker.
                    try:
                        shared.save(recovered_state)
                    except OSError:
                        logging.warning("Failed to persist REST recovery history for %s", recovered_state["collection"])
                raise
            detail = setup_failure(error)
            if detail and detail not in previous_setup:
                state["setup_failures"] = [*previous_setup, detail]
            if isinstance(error, CollectionCreateRejected):
                state["recovery"] = error.phase
                if error.phase == "limiter_rejected":
                    state["recovery_statuses"] = ["Milvus code 1807", *(previous_statuses or [])]
            elif (
                isinstance(error, requests.ConnectionError)
                and "recovery" not in state
                and connection_failed_before_send(error)
            ):
                state["recovery"] = "not_sent"
                state["recovery_statuses"] = [type(error).__name__, *(previous_statuses or [])]
            else:
                if detail:
                    try:
                        shared.save(state)
                    except OSError:
                        logging.warning("Failed to persist REST setup failure for %s", state["collection"])
                raise
            # A rerun can replace both setup reports. Keep only sanitized failure classes.
            try:
                shared.save_setup_outcome(state)
            except OSError as write_error:
                raise error from write_error
            raise
        state.pop("recovery_statuses", None)
        state.pop("setup_failures", None)
        state.pop("recovery", None)
        state.update(ready=True, active=True)
        try:
            shared.save_setup_outcome(state)
        except OSError as error:
            # The workload was never handed out. Keep prior failures on this report only.
            include_recovery_failures(error, {"setup_failures": previous_setup, "recovery_statuses": previous_statuses})
            raise
        shared.in_use = True
        try:
            yield workload
        finally:
            shared.in_use = False
            # Fail-fast cleanup can have persisted a newer terminal verdict.
            if shared.state.exists() and not shared.stopping.exists():
                state["active"] = False
                shared.save(state)


def drop_owned_resource(
    lookup,
    drop,
    *,
    resource,
    uncertain,
    drop_timeout,
    mark_recovery_drop=None,
    phase=None,
    create_deadline=None,
    on_cleaned=None,
):
    """Recheck ownership before each Drop, including after a lost response."""
    if uncertain and create_deadline is None:
        create_deadline = monotonic() + drop_timeout
    resumed_drop = phase == "dropping"
    pending = resumed_drop
    phase = "confirm" if phase == "dropped" else "lookup"

    def attempt():
        nonlocal uncertain, phase, pending
        recheck_lookup = bool(retried["lookup"])
        recheck_drop = bool(retried["drop"])
        if phase != "confirm":
            phase = "lookup"
        deadline = create_deadline if uncertain else monotonic() + (5 if recheck_lookup else 10)
        while True:
            remaining = deadline - monotonic()
            if lookup(max(5 if recheck_lookup else 0.5, remaining)):
                break
            if not uncertain:
                return
            if remaining <= 0:
                raise CleanupStopped(f"Create outcome unresolved for collection {resource}")
            sleep(min(0.5, max(0, deadline - monotonic())))
        uncertain = False
        if phase == "confirm":
            raise CleanupStopped(f"Collection {resource} still exists after acknowledged Drop")
        if pending:
            # A lost reply can precede the original Drop becoming visible.
            sleep(0.5)
            if not lookup(5):
                return
        if mark_recovery_drop is not None:
            mark_recovery_drop("dropping")
        pending = True
        phase = "drop"
        drop(5 if recheck_drop or resumed_drop else drop_timeout)
        if mark_recovery_drop is not None:
            phase = "confirm"
            mark_recovery_drop("dropped")
            assert not lookup(10), "Previous REST collection was not confirmed absent"

    # Bound recovery independently at lookup, Drop and confirmation.
    retried = Counter()
    first_error = None
    while True:
        try:
            attempt()
            break
        except Exception as error:
            if not is_transient_cleanup_error(error) or retried[phase] >= 2:
                if first_error is not None:
                    if mark_recovery_drop is not None:
                        # Preserve the final recovery decision and the failure that triggered reconciliation.
                        raise error from first_error
                    raise first_error from error
                raise
            if first_error is None:
                first_error = error
            else:
                # Keep intermediate verdicts for JUnit without retaining their tracebacks.
                statuses = vars(first_error).setdefault("_cleanup_statuses", [])
                status = _single_cleanup_error_summary(error)
                if status != _single_cleanup_error_summary(first_error) and status not in statuses:
                    statuses.append(status)
                    if hasattr(first_error, "add_note"):
                        first_error.add_note(f"Additional cleanup failure: {status}")
            retried[phase] += 1
            logging.warning("Rechecking REST cleanup after transient %s failure for %s", phase, resource)
            sleep(0.1 * retried[phase])
    if on_cleaned is not None:
        # A recovered RPC error still fails the test, but no Drop remains pending.
        try:
            on_cleaned()
        except OSError as error:
            if first_error is not None:
                raise error from first_error
            raise
    if first_error is not None and mark_recovery_drop is None:
        raise first_error
    # A successful reconciliation can still precede a failed rebuild.
    return cleanup_error_statuses(first_error)


def drop_rest_collection(
    rest,
    collection,
    owner,
    *,
    uncertain,
    mark_recovery_drop=None,
    phase=None,
    create_deadline=None,
    on_cleaned=None,
    on_owned=None,
):
    filters = {"collectionName": collection}

    def collection_call(action, timeout):
        reply = rest(f"collections/{action}", filters, timeout=timeout)
        if reply["code"] not in (0, 100):
            error = MilvusException(reply["code"], reply["message"])
            if isinstance(reply, _RedactedReply) and reply.transient is not None:
                error._cleanup_transient = reply.transient
            raise error
        return reply

    def owned_collection_exists(timeout):
        info = collection_call("describe", timeout)
        if info["code"] == 100:
            return False
        if info["data"].get("description") != owner:
            raise CleanupStopped(f"Refusing to drop collection {collection} without its test owner marker")
        if on_owned is not None:
            on_owned()
        return True

    return drop_owned_resource(
        owned_collection_exists,
        lambda timeout: collection_call("drop", timeout),
        resource=collection,
        uncertain=uncertain,
        drop_timeout=60,
        mark_recovery_drop=mark_recovery_drop,
        phase=phase,
        create_deadline=create_deadline,
        on_cleaned=on_cleaned,
    )


def prepare_rest_search_workload(rest, node_id, state, *, on_creating, on_created):
    collection = state["collection"]
    filters = {"collectionName": collection}
    generator = np.random.default_rng(1113)
    inserted_vectors = generator.random((WORKLOAD_ROWS, 128), dtype=np.float32)
    batch_size = 5000
    try:
        if not state["ready"]:
            on_creating()
            load_rest_collection(rest, filters, state["owner"], inserted_vectors, batch_size, on_created=on_created)

        vectors = generator.random((NQ, 128), dtype=np.float32).astype("float64").round(6).tolist()
        probe = np.asarray(vectors[0], dtype=np.float32).astype(np.float64)
        distances = np.empty(len(inserted_vectors), dtype=np.float64)
        for start in range(0, len(inserted_vectors), batch_size):
            batch = slice(start, start + batch_size)
            differences = inserted_vectors[batch] - probe
            distances[batch] = np.einsum("ij,ij->i", differences, differences)
        top_ids = np.argsort(distances)[:TOPK]
        expected = ([str(pk) for pk in top_ids], distances[top_ids])
    finally:
        del inserted_vectors
    return filters, node_id, vectors, expected


def load_rest_collection(rest, filters, owner, inserted_vectors, batch_size, *, on_created):
    collection = filters["collectionName"]
    try:
        reply = rest(
            "collections/create",
            {
                "collectionName": collection,
                "description": owner,
                "consistencyLevel": "Strong",
                "schema": {
                    "autoId": False,
                    "enableDynamicField": False,
                    "fields": [
                        {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                        {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "128"}},
                    ],
                },
                "indexParams": [
                    {"fieldName": "vector", "indexName": "vector_index", "indexType": "FLAT", "metricType": "L2"},
                ],
            },
            timeout=120,
        )
        phase = reply.phase if isinstance(reply, _RedactedReply) else create_rejection_phase(reply, owner)
        if phase is not None:
            raise CollectionCreateRejected(reply, phase)
        assert reply["code"] == 0, reply
        # A failed Insert or a worker exit must not turn an acknowledged Create into an unknown one.
        on_created()
        for start in range(0, len(inserted_vectors), batch_size):
            stop = min(start + batch_size, len(inserted_vectors))
            payload = {
                **filters,
                "data": [{"id": start + i, "vector": v} for i, v in enumerate(inserted_vectors[start:stop].tolist())],
            }
            try:
                inserted = successful(rest, "entities/insert", payload, timeout=60)
            finally:
                # This private, synchronous request can also be held by HTTP traceback frames.
                payload.pop("data", None)
            assert type(inserted["insertCount"]) is int and inserted["insertCount"] == stop - start, start
            # The fixture sends Accept-Type-Allow-Int64=false. Do not require insertion order.
            ids = inserted["insertIds"]
            assert isinstance(ids, list) and len(ids) == stop - start, start
            assert set(ids) == {str(pk) for pk in range(start, stop)}, start
    finally:
        del inserted_vectors
    successful(rest, "collections/flush", filters, timeout=120)
    successful(rest, "collections/load", filters, timeout=120)
    deadline = monotonic() + 120
    while True:
        status = successful(rest, "collections/get_load_state", filters)
        state = status["loadState"]
        progress = status.get("loadProgress")
        if state == "LoadStateLoaded":
            assert type(progress) is int and progress == 100, status
            break
        if state == "LoadStateLoading":
            # Proxy reports -1 while its internal progress lookup is unavailable.
            assert type(progress) is int and -1 <= progress < 100, status
        else:
            assert state == "LoadStateNotLoad" and "loadProgress" not in status, status
        if monotonic() >= deadline:
            if progress == -1:
                pytest.fail("Collection did not load: GetLoadingProgress failed")
            pytest.fail(f"Collection did not load: {state}, progress={progress}")
        sleep(0.5)


@pytest.mark.tags(CaseLabel.L1)
def test_list_empty_result_and_cancel_unknown_id(rest, single_proxy_id):
    missing = f"unknown_{uuid4().hex}"
    listed = successful(rest, "requests/running/list", {"collectionName": missing})
    assert listed["requests"] == [], listed
    node_id = single_proxy_id
    assert single_node_id(listed) == node_id
    canceled = successful(rest, "requests/running/cancel", {"requestIds": [missing]})
    assert single_node_id(canceled) == node_id
    assert canceled["notFound"] == [missing], canceled
    assert canceled["canceled"] == canceled["undetermined"] == [], canceled


def invalid_request_id_span(ids):
    start = 1  # Skip the opening bracket.
    for item in ids:
        end = start + len(encode_payload(item))
        if not isinstance(item, str):
            return start, end
        start = end + 1  # Skip the comma.
    pytest.fail("Expected a non-string request ID")


def assert_binding_error(result, invalid_field, payload):
    assert result["code"] == 1801, result
    # Some JSON decoders give a generic error. If they name a field, it must be the one under test.
    field = re.search(r"Go struct field [^. ]+\.(\w+) of type", result["message"])
    if field:
        assert field[1].lower() == invalid_field.lower(), result
        return

    # Sonic identifies a mismatch by its destination type and byte offset.
    mismatch = re.search(r"Mismatch type (\S+) with value", result["message"])
    if mismatch:
        value = payload[invalid_field]
        if invalid_field == "requestIds" and not isinstance(value, list):
            # The requestIds decoder uses []*string to detect null elements.
            assert mismatch[1] in ("[]string", "[]*string"), (invalid_field, result)
        else:
            expected_type = "int64" if invalid_field == "minElapsedMs" else "string"
            assert mismatch[1] == expected_type, (invalid_field, result)
        position = re.search(r"at index (\d+):", result["message"])
        if position:
            key = f'"{invalid_field}":'
            field_start = encode_payload(payload).index(key) + len(key)
            # Sonic can report offsets in the full request or in requestIds decoded on its own.
            bases = (field_start, 0) if invalid_field == "requestIds" else (field_start,)
            if invalid_field == "requestIds" and isinstance(value, list):
                start, end = invalid_request_id_span(value)
            else:
                start, end = 0, len(encode_payload(value))
            index = int(position[1])
            assert any(start <= index - base < end for base in bases), (invalid_field, result)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    ("method", "payload", "code", "invalid_field"),
    [
        pytest.param("list", {"collectionName": {}}, 1801, "collectionName", id="list-collection-type"),
        pytest.param("list", {"minElapsedMs": "1"}, 1801, "minElapsedMs", id="list-elapsed-type"),
        pytest.param("cancel", {}, 1802, "requestIds", id="cancel-missing-ids"),
        pytest.param("cancel", {"requestIds": []}, 1101, "requestIds", id="cancel-empty-ids"),
        pytest.param("cancel", {"requestIds": [123]}, 1801, "requestIds", id="cancel-id-type"),
        pytest.param("cancel", {"requestIds": None}, 1802, "requestIds", id="cancel-null-ids"),
        pytest.param("cancel", {"requestIds": "id"}, 1801, "requestIds", id="cancel-non-array-ids"),
        pytest.param("cancel", {"requestIds": ["unknown"], "reason": 123}, 1801, "reason", id="cancel-numeric-reason"),
        pytest.param("cancel", {"requestIds": ["unknown"], "user": {}}, 1801, "user", id="cancel-object-user"),
    ],
)
def test_list_cancel_invalid_input(rest, method, payload, code, invalid_field):
    result = rest(f"requests/running/{method}", payload)
    if code == 1801:
        assert_binding_error(result, invalid_field, payload)
    else:
        assert result["code"] == code, result
        assert invalid_field.lower() in result["message"].replace("_", "").lower(), result


@pytest.mark.tags(CaseLabel.L0)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_search_cancel_lifecycle(rest, rest_search_workload, expected_request_user):
    filters, node_id, vectors, expected = rest_search_workload
    collection = filters["collectionName"]
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"rest-cancel-{uuid4().hex}"

    def search(data, trace_id=None):
        return rest(
            "entities/search",
            {**filters, "data": data, "annsField": "vector", "filter": expr, "limit": TOPK},
            timeout=90,
            trace_id=trace_id,
        )

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    trace_id = uuid4().hex
    with running_search(search, vectors, trace_id) as call:
        deadline = monotonic() + 30
        poll = ListPoll(0.01)
        while monotonic() < deadline:
            rows = initial_search_rows(rest, filters, node_id)
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, collection, node_id, expr, trace_id, expected_request_user)
                break
            require_pending_search(call, "Search completed before List captured it")
            poll.pause()
        else:
            pytest.fail("List did not capture REST Search")
        require_pending_search(call, "Search completed before Cancel")
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [row["requestId"]], "reason": reason})
        assert single_node_id(canceled) == node_id
        snapshot = live_search_row(canceled["canceled"], call)
        check_live_snapshot(row, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        assert not records()

    result = search(vectors[:1])
    assert result["code"] == 0, search_summary(result)
    assert result["topks"] == [TOPK] and type(result["topks"][0]) is int
    hits = result["data"]
    assert isinstance(hits, list) and len(hits) == TOPK
    assert all(hit.keys() == {"id", "distance"} for hit in hits), "Unexpected Search fields"
    expected_ids, distances = expected
    assert [hit["id"] for hit in hits] == expected_ids
    assert [hit["distance"] for hit in hits] == pytest.approx(distances, abs=1e-4)
    assert not records()


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("invalid_first", [False, True], ids=["valid-first", "invalid-first"])
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_malformed_cancel_batch_preserves_live_request(
    rest, rest_search_workload, invalid_first, expected_request_user
):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"

    def records():
        listed = successful(rest, "requests/running/list", filters)
        assert single_node_id(listed) == node_id
        return listed["requests"]

    with running_search(
        rest,
        "entities/search",
        {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
        trace_id=trace_id,
        timeout=90,
    ) as call:
        deadline = monotonic() + 30
        poll = ListPoll(0.01)
        while monotonic() < deadline:
            rows = initial_search_rows(rest, filters, node_id)
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
                request_id = row["requestId"]
                break
            require_pending_search(call, "Search completed before List captured it")
            poll.pause()
        else:
            pytest.fail("List did not capture REST Search")

        ids = [123, request_id] if invalid_first else [request_id, 123]
        require_pending_search(call, "Search completed before malformed batch Cancel")
        payload = {"requestIds": ids, "reason": f"malformed-{uuid4().hex}"}
        rejected = rest("requests/running/cancel", payload)
        assert_binding_error(rejected, "requestIds", payload)
        still_running = live_search_row(records(), call)
        check_live_snapshot(row, still_running)
        require_pending_search(call, "Search completed during malformed batch validation")

        reason = f"valid-cancel-{uuid4().hex}"
        canceled = successful(rest, "requests/running/cancel", {"requestIds": [request_id], "reason": reason})
        assert single_node_id(canceled) == node_id
        snapshot = live_search_row(canceled["canceled"], call)
        check_live_snapshot(still_running, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        assert payload["reason"] not in outcome["message"]
    remaining = records()
    assert not remaining, remaining


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    "payload",
    [{"dbName": 1}, {"user": 1}],
    ids=["database-type", "user-type"],
)
def test_rest_list_rejects_additional_invalid_filter_types(rest, payload):
    (invalid_field,) = payload
    assert_binding_error(rest("requests/running/list", payload), invalid_field, payload)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_list_live_request_snapshot_and_elapsed_filter(rest, rest_search_workload, expected_request_user):
    # The lifecycle case cancels immediately. Here allow elapsedMs to advance,
    # shortening the interval once only if this Search demonstrably succeeded.
    request_users = {}
    missed_reasons = []
    for interval in (0.02, 0.002):
        if cancel_after_filter_checks(
            rest, rest_search_workload, expected_request_user, interval, request_users, missed_reasons
        ):
            return
    pytest.fail("Search completed normally before the snapshot checks finished on both attempts")


def check_completed_search(outcome, vectors):
    nq = len(vectors)
    assert type(outcome["code"]) is int and outcome["code"] == 0, search_summary(outcome)
    topks = outcome["topks"]
    assert isinstance(topks, list) and len(topks) == nq, search_summary(outcome)
    assert all(type(k) is int and k == TOPK for k in topks), search_summary(outcome)
    data = outcome["data"]
    assert isinstance(data, list) and len(data) == TOPK * nq, search_summary(outcome)
    try:
        ids = np.empty((nq, TOPK), dtype=np.int64)
        scores = np.empty((nq, TOPK), dtype=np.float64)
        expected_fields = {"id", "distance"}
        for start in range(0, len(data), TOPK):
            seen = set()
            previous = 0
            for rank, hit in enumerate(data[start : start + TOPK]):
                assert isinstance(hit, dict), (start, hit)
                assert hit.keys() == expected_fields, (start, hit.keys())
                pk = hit["id"]
                assert isinstance(pk, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", pk), hit
                pk = int(pk)
                assert pk < WORKLOAD_ROWS and pk not in seen, hit
                seen.add(pk)
                score = hit["distance"]
                assert type(score) in (int, float) and isfinite(score) and score >= previous, hit
                previous = score
                ids[start // TOPK, rank] = pk
                scores[start // TOPK, rank] = score

        # Bound the distance matrix to one batch. Mask returned IDs so a tied
        # cutoff is legal but a missing nearer neighbor cannot authorize a retry.
        stored = np.random.default_rng(1113).random((WORKLOAD_ROWS, 128), dtype=np.float32)
        stored -= 0.5
        norms = np.einsum("ij,ij->i", stored, stored)
        block = np.empty((64, WORKLOAD_ROWS), dtype=np.float32)
        for start in range(0, nq, len(block)):
            batch = slice(start, start + len(block))
            probes = np.asarray(vectors[batch], dtype=np.float32) - 0.5
            distances = block[: len(probes)]
            np.dot(probes, stored.T, out=distances)
            distances *= -2
            distances += norms
            distances += np.einsum("ij,ij->i", probes, probes)[:, None]
            expected = np.take_along_axis(distances, ids[batch], axis=1)
            # A failed comparison can retain its inputs in NumPy's traceback.
            np.testing.assert_allclose(
                scores[batch].copy(), expected, rtol=1e-5, atol=1e-5, err_msg=f"probe batch {start}"
            )
            np.put_along_axis(distances, ids[batch], np.inf, axis=1)
            cutoff = expected.max(axis=1)
            # Compare reconstructed ranks with float32 rounding slack, not wire score tolerance.
            assert np.all(np.maximum.accumulate(expected, axis=1) <= expected + 64 * np.spacing(expected)), (
                f"L2 rank inversion in batch {start}"
            )
            slack = 64 * np.spacing(cutoff)
            missing = np.flatnonzero(distances.min(axis=1) < cutoff - slack)
            assert not missing.size, f"Search omitted a closer row for probes {start + missing[:10]}"
    finally:
        # A retained pytest traceback must not pin the distance buffers, including views.
        ids = scores = stored = norms = block = distances = probes = expected = None


def cancel_after_filter_checks(
    rest, rest_search_workload, expected_request_user, interval, request_users, missed_reasons
):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = "id >= 0"

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"]

    rejected_reason = f"wrong-user-{trace_id}"

    search_timeout = 90

    def search():
        outcome = rest(
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            trace_id=trace_id,
            timeout=search_timeout,
        )
        # A completed Future ignores result(timeout=0). Check delivery before a slow List can mask a late reply.
        if outcome["code"] == 0 and monotonic() > search_deadline:
            raise TimeoutError("Search completed after its original deadline")
        return outcome

    submitted_ms = time() * 1000
    submitted = monotonic()
    search_deadline = submitted + search_timeout
    with running_search(search) as call:

        def require_normal_completion():
            # A successful Search may still be in transit after unregistration.
            # Recheck the private collection without the filters under test first.
            remaining = records()
            assert not remaining, ("Search still registered", remaining)
            remaining_time = max(0, search_deadline - monotonic())
            check_completed_search(call.result(timeout=remaining_time), vectors)

        def check_snapshot(row, previous, previous_begin, previous_end, begin, end):
            check_live_snapshot(previous, row)
            assert row["elapsedMs"] <= (end - submitted) * 1000 + 1, row
            # Each snapshot is taken within its RPC. Pre-registration work cannot extend this interval.
            delta = row["elapsedMs"] - previous["elapsedMs"]
            assert (begin - previous_end) * 1000 - 10 <= delta <= (end - previous_begin) * 1000 + 10, (previous, row)

        skew = float(os.getenv("MILVUS_CLOCK_SKEW_MAX_MS", "5000"))
        assert 0 <= skew <= 60_000
        deadline = monotonic() + 30
        observed = None
        poll = ListPoll(0.02)
        while monotonic() < deadline:
            begin = monotonic()
            # Keep the first sample in this loop so its identity and elapsed delta
            # are checked even when the confirmation finds a completed Search.
            rows = initial_search_rows(rest, filters, node_id, confirm=False) if observed is None else records()
            end = monotonic()
            wall_ms = time() * 1000
            if not rows and observed is not None:
                require_normal_completion()
                return False
            if rows:
                row = live_search_row(rows)
                if observed is None:
                    check_search_identity(
                        row, filters["collectionName"], node_id, expr, trace_id, expected_request_user
                    )
                    assert row["requestId"] not in request_users, (row, request_users)
                    # Even an opaque key must identify the same caller on both attempts.
                    assert all(user == row["user"] for user in request_users.values()), (request_users, row)
                    request_users[row["requestId"]] = row["user"]
                    assert row["elapsedMs"] <= (end - submitted) * 1000 + 1, row
                else:
                    check_snapshot(row, *observed, begin, end)
                # Registration starts the clock even if Search completes before we observe Running.
                assert int(submitted_ms - skew) <= row["startTimeMs"] <= wall_ms + skew, row
                assert abs(wall_ms - row["startTimeMs"] - row["elapsedMs"]) <= skew + (end - begin) * 1000 + 100, row
                observed = row, begin, end
                if row["elapsedMs"] < 0:
                    continue
                if row["state"] == "Running":
                    break
            if call.done():
                require_normal_completion()
                return False
            poll.pause(observed=observed is not None)
        else:
            pytest.fail("List did not capture a Search in the Running state")

        first, first_begin, first_end = observed
        request_id = first["requestId"]
        sleep(interval)
        next_begin = monotonic()
        matches = records(dbName=first["dbName"], user=first["user"], minElapsedMs=max(1, first["elapsedMs"]))
        next_end = monotonic()
        if not matches:
            require_normal_completion()
            return False
        second = live_search_row(matches)
        check_snapshot(second, first, first_begin, first_end, next_begin, next_end)
        assert second["elapsedMs"] > first["elapsedMs"], (first, second)
        # Change one filter at a time while the same Search remains visible.
        assert records(dbName=f"missing_{uuid4().hex}") == []
        assert records(collectionName=f"missing_{uuid4().hex}") == []
        assert records(minElapsedMs=120_000) == []
        assert records(minElapsedMs=10**9) == []
        assert records(minElapsedMs=2**63 - 1) == []
        payload = {**filters, "minElapsedMs": 2**63}
        overflow = rest("requests/running/list", payload)
        assert_binding_error(overflow, "minElapsedMs", payload)
        # Only the authenticated RBAC suite controls the grants of non-root users.
        if expected_request_user in ("", "root"):
            wrong_user = f"missing_{uuid4().hex}"
            assert records(user=wrong_user) == []
            missed = successful(
                rest,
                "requests/running/cancel",
                {"requestIds": [request_id], "user": wrong_user, "reason": rejected_reason},
            )
            assert single_node_id(missed) == node_id
            assert missed["notFound"] == [request_id] and missed["canceled"] == missed["undetermined"] == [], missed
            missed_reasons.append(rejected_reason)
        # The same request must survive the negative filters.
        last_begin = monotonic()
        still_running = records(user=first["user"], minElapsedMs=-1)
        last_end = monotonic()
        if not still_running:
            require_normal_completion()
            return False
        last = live_search_row(still_running)
        check_snapshot(last, second, next_begin, next_end, last_begin, last_end)
        if call.done():
            require_normal_completion()
            return False
        reason = f"reason-start-{trace_id}-" + "cancelreason" * 1024 + "-reason-end"
        cancel_begin = monotonic()
        result = successful(
            rest, "requests/running/cancel", {"requestIds": [request_id], "user": first["user"], "reason": reason}
        )
        cancel_end = monotonic()
        assert single_node_id(result) == node_id
        if result["notFound"] == [request_id] and result["canceled"] == result["undetermined"] == []:
            require_normal_completion()
            missed_reasons.append(reason)
            return False
        canceled = live_search_row(result["canceled"], call)
        check_snapshot(canceled, last, last_begin, last_end, cancel_begin, cancel_end)
        assert result["notFound"] == result["undetermined"] == []
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        for excluded in missed_reasons:
            assert excluded not in outcome["message"]
    remaining = records()
    assert not remaining, remaining
    return True


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_optional_list_and_cancel_fields(rest, rest_search_workload, expected_request_user):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"

    def records(payload):
        result = successful(rest, "requests/running/list", payload)
        assert single_node_id(result) == node_id
        return result["requests"]

    with running_search(
        rest,
        "entities/search",
        {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
        trace_id=trace_id,
        timeout=90,
    ) as call:
        deadline = monotonic() + 30
        poll = ListPoll(0.02)
        while monotonic() < deadline:
            rows = initial_search_rows(rest, filters, node_id)
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
                request_id = row["requestId"]
                break
            require_pending_search(call, "Search completed before List captured it")
            poll.pause()
        else:
            pytest.fail("List did not capture the live Search")

        for defaults in (
            {"dbName": "", "user": "", "minElapsedMs": 0},
            {"dbName": None, "user": None, "minElapsedMs": None},
        ):
            rows = records({**filters, **defaults})
            current = live_search_row(rows, call)
            check_live_snapshot(row, current)
            row = current
        require_pending_search(call, "Search completed while applying optional List fields")
        canceled = successful(
            rest,
            "requests/running/cancel",
            {
                "requestIds": [request_id],
                "reason": None,
                "user": None,
            },
        )
        assert single_node_id(canceled) == node_id
        snapshot = live_search_row(canceled["canceled"], call)
        check_live_snapshot(row, snapshot)
        assert canceled["notFound"] == canceled["undetermined"] == [], canceled
        response = call.result(timeout=95)
        assert response["code"] == 3002, search_summary(response)
        assert re.fullmatch(r"request canceled(?:\[operator=[^\]]+\])?", response["message"]), response
    assert not records(filters)


@pytest.mark.tags(CaseLabel.L1)
def test_rest_cancel_unknown_id_boundaries(rest, single_proxy_id):
    for ids in ([""], [f"missing_{uuid4().hex}_{i}" for i in range(1024)]):
        result = successful(rest, "requests/running/cancel", {"requestIds": ids})
        assert single_node_id(result) == single_proxy_id
        assert sorted(result["notFound"]) == sorted(ids)
        assert result["canceled"] == result["undetermined"] == []


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.xdist_group("test_running_requests_workload")
def test_rest_exact_running_id_and_task_id_wire_types(rest, rest_search_workload, pytestconfig, expected_request_user):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = "id >= 0"
    reason = f"rest-id-{uuid4().hex}\nsecond line of cancellation reason"

    def records(*, allow_int64=False):
        body = rest("requests/running/list", filters, allow_int64=allow_int64)
        assert body["code"] == 0, body
        data = body["data"]
        assert single_node_id(data) == node_id
        return data["requests"]

    endpoint = rest_endpoint(pytestconfig.getoption("--endpoint"))
    token = _PrivateArgument(pytestconfig.getoption("--token") or "")
    sdk = MilvusClient(uri=sdk_endpoint_for_rest(endpoint), token=token, dedicated=True)
    try:
        with running_search(
            rest,
            "entities/search",
            {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
            trace_id=trace_id,
            timeout=90,
        ) as call:
            deadline = monotonic() + 30
            snapshot = None
            poll = ListPoll(0.02)
            while monotonic() < deadline:
                rows = initial_search_rows(rest, filters, node_id) if snapshot is None else records()
                if rows or snapshot is not None:
                    row = live_search_row(rows, call)
                    check_search_identity(
                        row,
                        filters["collectionName"],
                        node_id,
                        expr,
                        trace_id,
                        expected_request_user,
                        previous=snapshot,
                    )
                    snapshot = row
                    if snapshot["state"] == "Running":
                        break
                require_pending_search(call, "Search completed before List observed a Running task")
                poll.pause(observed=snapshot is not None)
            else:
                pytest.fail("List did not capture a Running Search with a task ID")

            request_id = snapshot["requestId"]
            numeric = live_search_row(records(allow_int64=True), call)
            check_live_snapshot(snapshot, numeric)

            assert any(int(value) > 2**53 for value in snapshot["taskIds"]), snapshot
            started = monotonic()
            sdk_result = sdk.list_running_requests(collection_name=filters["collectionName"], timeout=10)
            assert sdk_result.complete is True and isinstance(sdk_result.node_results, list), sdk_result
            (sdk_node,) = sdk_result.node_results
            assert type(sdk_node.node_id) is int and sdk_node.node_id == node_id, sdk_node
            assert sdk_node.answered is True and sdk_node.unimplemented is False, sdk_node
            assert isinstance(sdk_result.requests, list), sdk_result
            sdk_row = live_search_row(sdk_result.requests, call)
            check_request_id(sdk_row.request_id, sdk_row.proxy_id)
            assert isinstance(sdk_row.task_ids, list), sdk_row
            assert type(sdk_row.queued_ms) is int and sdk_row.queued_ms >= 0, sdk_row
            assert type(sdk_row.elapsed_ms) is int and sdk_row.elapsed_ms >= 0, sdk_row
            check_queue_time(sdk_row.queued_ms, sdk_row.elapsed_ms, started)
            assert all(type(value) is int and 0 < value < 2**63 for value in sdk_row.task_ids)
            assert len(sdk_row.task_ids) == len(set(sdk_row.task_ids)), sdk_row.task_ids
            sdk_snapshot = {
                "requestId": sdk_row.request_id,
                "proxyId": sdk_row.proxy_id,
                "type": sdk_row.type,
                "dbName": sdk_row.db_name,
                "collectionName": sdk_row.collection_name,
                "user": sdk_row.user,
                "clientAddr": sdk_row.client_addr,
                "expr": sdk_row.expr,
                "traceId": sdk_row.trace_id,
                "startTimeMs": sdk_row.start_time_ms,
                "nq": sdk_row.nq,
                "topk": sdk_row.topk,
                "state": sdk_row.state,
                "cancellable": sdk_row.cancellable,
                "queuedMs": sdk_row.queued_ms,
                "elapsedMs": sdk_row.elapsed_ms,
                "taskIds": sdk_row.task_ids,
            }
            check_live_snapshot(numeric, sdk_snapshot)

            nonmatching = {f"unknown_{uuid4().hex}", str(uuid4().int), request_id.upper(), f"{request_id}-typo"}
            nonmatching.discard(
                request_id
            )  # A request ID containing digits only in its varying fields may have no case variant.
            require_pending_search(call, "Search completed before wrong-ID Cancel")
            rejected_reason = f"wrong-id-{uuid4().hex}"
            missed = successful(
                rest,
                "requests/running/cancel",
                {"requestIds": sorted(nonmatching), "reason": rejected_reason},
            )
            assert single_node_id(missed) == node_id
            assert sorted(missed["notFound"]) == sorted(nonmatching), missed
            assert missed["canceled"] == missed["undetermined"] == [], missed
            still_running = live_search_row(records(), call)
            check_live_snapshot(sdk_snapshot, still_running)
            require_pending_search(call, "Search completed before exact-ID Cancel")

            # Cancel parses the int64 header independently of List. Preserve the exact IDs across both encodings.
            reply = rest("requests/running/cancel", {"requestIds": [request_id], "reason": reason}, allow_int64=True)
            assert reply["code"] == 0, reply
            result = reply["data"]
            assert single_node_id(result) == node_id
            canceled = live_search_row(result["canceled"], call)
            assert not result["notFound"] and not result["undetermined"], result
            check_live_snapshot(still_running, canceled)
            outcome = call.result(timeout=95)
            assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
            assert rejected_reason not in outcome["message"]
    finally:
        sdk.close()
    assert not records()
    repeated = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
    assert single_node_id(repeated) == node_id
    assert repeated["notFound"] == [request_id] and not repeated["canceled"] and not repeated["undetermined"], repeated
