"""Running-request REST lifecycle, filtering, and wire contracts."""

import json
import logging
import os
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, LOCK_UN, flock
from math import isfinite
from pathlib import Path
from time import monotonic, sleep, time
from urllib.parse import urlsplit
from uuid import uuid4

import numpy as np
import pytest
import requests
from pymilvus import MilvusClient, MilvusException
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
    assert type(proxy_id) is int and proxy_id > 0, proxy_id
    assert isinstance(request_id, str) and re.fullmatch(rf"{proxy_id}-[0-9a-z]+-[0-9a-z]+", request_id), (
        request_id,
        proxy_id,
    )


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


def running_requests_rest_client(endpoint, token):
    # Keep ownership across List and Cancel responses for this client's private workload.
    endpoint = _PrivateArgument(endpoint)
    token = _PrivateArgument(token or "")
    endpoint = rest_endpoint(endpoint)
    task_owners = {}
    headers = {"Authorization": _Authorization(f"Bearer {token}", "utf-8")} if token else {}

    def post(path, payload, timeout=10, *, allow_int64=False, trace_id=None):
        trace_headers = {"traceparent": f"00-{trace_id}-{uuid4().hex[:16]}-00"} if trace_id else {}
        started = monotonic()
        try:
            response = requests.post(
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
            )
        except requests.RequestException as error:
            # HTTP frames can expose raw Authorization bytes in pytest and JUnit.
            raise error.with_traceback(None) from None
        # Let cleanup recheck ownership before retrying a potentially committed Drop.
        if path in ("collections/describe", "collections/drop"):
            if response.status_code == 408:
                raise requests.Timeout(f"{path} returned HTTP 408", response=response)
            if response.status_code in (502, 503, 504):
                response.raise_for_status()
        assert response.status_code == 200, (path, response.status_code, response.text)
        body = response.json()
        assert isinstance(body, dict) and type(body.get("code")) is int, (path, body)
        if body["code"] != 0:
            message = body.get("message")
            assert isinstance(message, str) and message.strip(), (path, body)
            if body["code"] == 1801:
                # Body read failures and JSON syntax errors can also return 1801 before field binding.
                assert not any(
                    marker in message.lower()
                    for marker in (
                        "request body should be nil",
                        "i/o timeout",
                        "unexpected eof",
                        "invalid character",
                        "unexpected end of json",
                    )
                ), (path, body)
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
                for field in ("nq", "topk", "queuedMs", "elapsedMs"):
                    assert type(row.get(field)) is int and row[field] >= 0, (path, field, row)
                assert type(row.get("startTimeMs")) is int and row["startTimeMs"] > 0, (path, row)
                check_queue_time(row["queuedMs"], row["elapsedMs"], started)
                check_request_id(row["requestId"], row["proxyId"])
                assert row["proxyId"] in node_ids, (path, row)
                if path == "requests/running/list":
                    assert row["requestId"] not in seen, row
                    seen.add(row["requestId"])
                    for field in ("collectionName", "dbName", "user"):
                        if payload.get(field):
                            assert row[field] == payload[field], (field, row)
                    assert row["elapsedMs"] >= (payload.get("minElapsedMs") or 0), row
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
    """Use the REST port for SDK calls. PyMilvus defaults to 19530 for HTTP without a port."""
    parsed = urlsplit(endpoint)
    if parsed.port is not None:
        return endpoint
    port = 443 if parsed.scheme == "https" else 80
    return parsed._replace(netloc=f"{parsed.netloc}:{port}").geturl()


def successful(post, path, payload, timeout=10):
    body = post(path, payload, timeout)
    assert body["code"] == 0, body
    return body["data"]


@pytest.fixture(scope="module")
def single_proxy_id(rest):
    data = successful(rest, "requests/running/list", {"collectionName": f"missing_{uuid4().hex}"})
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
                        original.add_note(f"Concurrent Search: {type(error).__name__}: {str(error)[:256]}")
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
    return body["code"] == 0


@pytest.fixture(scope="module")
def expected_request_user(pytestconfig):
    # The REST server ignores even explicit credentials when authorization is disabled.
    endpoint = rest_endpoint(pytestconfig.getoption("--endpoint"))
    probe = requests.post(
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
    """The server rejected this request before creating a collection."""

    def __init__(self, reply):
        super().__init__(reply)
        self.phase = "quota_exceeded" if reply["code"] == 102 else "limiter_rejected"


def create_outcome_uncertain(state):
    return not state["ready"] and state.get("recovery") not in (
        "dropping",
        "dropped",
        "quota_exceeded",
        "limiter_rejected",
    )


class CleanupStopped(RuntimeError):
    """A final ownership or visibility decision that must not be retried."""


def cleanup_error_summary(error):
    # HTTP exceptions can include URLs, headers and server-controlled response text.
    if isinstance(error, CleanupStopped):
        return str(error)
    if isinstance(error, requests.HTTPError) and error.response is not None:
        return f"HTTP {error.response.status_code}"
    if isinstance(error, MilvusException) and type(error.code) is int:
        return f"Milvus code {error.code}"
    return type(error).__name__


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
                    raise RuntimeError("Refusing cleanup while a REST worker still holds the lease") from None
                sleep(0.05)
        client = running_requests_rest_client(config.getoption("--endpoint"), config.getoption("--token"))
        deadline = monotonic() + 95

        def bounded_call(path, payload, timeout):
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise RuntimeError("REST controller cleanup budget exhausted")
            return client(path, payload, timeout=min(timeout, remaining))

        failures = []
        for name in ("running-requests.json", "running-requests.failed"):
            record = directory / name
            if not record.exists():
                continue
            try:
                RestWorkload.cleanup_state(record, bounded_call)
            except Exception as error:
                failures.append(f"{name}: {cleanup_error_summary(error)}")
        return failures


class RestWorkload:
    """One private collection per pytest run, including local xdist workers."""

    def __init__(self, directory, *, failfast_module=None, config=None):
        self.failfast_module = failfast_module
        self.config = config
        self.in_use = False
        self.stopping = directory / "running-requests.stopping"
        self.directory = directory
        self.state = directory / "running-requests.json"
        # All workers collect before scheduling. Even a late user needs a lease.
        self.lease = (directory / "running-requests.users").open("a")
        flock(self.lease, LOCK_SH)

    def save(self, state):
        save_workload_state(self.state, state)

    def cleanup(self, rest):
        try:
            self.cleanup_state(self.state, rest)
        except Exception as error:
            if isinstance(error, CleanupStopped) or isinstance(error.__cause__, CleanupStopped):
                # Hand off the verdict, not another round of lookups, to xdist.
                state = json.loads(self.state.read_text())
                state["cleanup_stopped"] = True
                save_workload_state(self.state, state)
            failed = self.state.with_suffix(".failed")
            if self.state.exists() and not failed.exists():
                self.state.replace(failed)
            raise

    @staticmethod
    def cleanup_state(record, rest):
        if not record.exists():
            return
        state = json.loads(record.read_text())
        if not re.fullmatch(r"running_requests_[0-9a-f]{32}", state["collection"]) or not re.fullmatch(
            r"[0-9a-f]{32}", state["owner"]
        ):
            raise ValueError("Invalid REST running-request ownership record")
        phase = state.get("recovery")
        uncertain = create_outcome_uncertain(state)
        if state.get("cleanup_stopped"):
            raise CleanupStopped(f"Worker could not verify creation or ownership of {state['collection']}")
        if uncertain and state.get("check_until") is None:
            # A killed worker and its controller share one visibility window.
            state["check_until"] = monotonic() + 60
            save_workload_state(record, state)
        drop_rest_collection(
            rest,
            state["collection"],
            state["owner"],
            uncertain=uncertain,
            phase=phase,
            create_deadline=state.get("check_until"),
            on_cleaned=record.unlink,
        )

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_logreport(self, report):
        # With -x, xdist can terminate workers during sessionfinish. Drain this
        # module's workload before forwarding a final failure (never a rerun).
        if not report.failed or report.nodeid.split("::", 1)[0] != self.failfast_module:
            return
        try:
            self.stopping.touch()
            # Without rerunfailures, call reports precede fixture teardown.
            with nullcontext() if self.in_use else rest_workload_slot(self.directory):
                if self.state.exists():
                    option = self.config.getoption
                    self.cleanup(running_requests_rest_client(option("--endpoint"), option("--token")))
        except (Exception, pytest.fail.Exception) as error:
            report.sections.append(("REST running-request cleanup", cleanup_error_summary(error)))

    def pytest_sessionfinish(self, session):
        # An item's teardown can precede its retry. Only the last session
        # releasing its lease knows that no consumer can still use the table.
        with self.lease:
            flock(self.lease, LOCK_UN)
            try:
                flock(self.lease, LOCK_EX | LOCK_NB)
            except BlockingIOError:
                return
            if self.state.exists():
                option = session.config.getoption
                try:
                    self.cleanup(running_requests_rest_client(option("--endpoint"), option("--token")))
                except Exception as error:
                    if hasattr(session.config, "workerinput") and (
                        isinstance(error, CleanupStopped) or isinstance(error.__cause__, CleanupStopped)
                    ):
                        # The controller reports this persisted failure once, including in JUnit.
                        return
                    if session.exitstatus == pytest.ExitCode.OK:
                        session.exitstatus = pytest.ExitCode.TESTS_FAILED
                    # xdist can discard sessionfinish exceptions. This worker may have no
                    # current test, so send a failure independent of any test item.
                    session.config.hook.pytest_collectreport(
                        report=pytest.CollectReport(
                            nodeid="REST running-request cleanup",
                            outcome="failed",
                            result=None,
                            longrepr=cleanup_error_summary(error),
                        )
                    )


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
    with rest_workload_slot(shared.directory):
        if shared.stopping.exists():
            pytest.skip("REST workload is shutting down after a final failure with -x")
        state = json.loads(shared.state.read_text()) if shared.state.exists() else None
        if state is not None and not state["ready"]:
            if state.get("recovery") == "quota_exceeded":
                pytest.fail("Shared REST collection creation rejected by the collection limit (102)")
            if state.get("rebuilt"):
                pytest.fail("Shared REST collection setup failed after recovery")
            # Share one recovery and one interrupted recovery's resume across
            # workers. Later items must not restart the entire timeout budget.
            if state.get("recovery_attempts", 0) >= 2:
                pytest.fail("Shared REST collection recovery exhausted")
            state["recovery_attempts"] = state.get("recovery_attempts", 0) + 1
            # Resume a dead worker's cleanup without treating a missing, unconfirmed Create as success.
            phase = state.get("recovery")
            if phase is None:
                state["recovery"] = "checking"
                state.setdefault("check_until", monotonic() + 60)
            shared.save(state)

            def mark_recovery_drop(status):
                state["recovery"] = status
                shared.save(state)

            drop_rest_collection(
                rest,
                state["collection"],
                state["owner"],
                uncertain=create_outcome_uncertain(state),
                phase=phase,
                create_deadline=state.get("check_until"),
                mark_recovery_drop=mark_recovery_drop,
            )
        if state is None or not state["ready"]:
            state = {
                "rebuilt": state is not None,
                "collection": f"running_requests_{uuid4().hex}",
                "owner": uuid4().hex,
                "ready": False,
            }
            # Persist ownership before Create so even a lost response can be reconciled.
            shared.save(state)
        if state.get("active"):
            # The previous worker died while holding the slot. Its Search may still be live.
            listed = successful(rest, "requests/running/list", {"collectionName": state["collection"]})
            assert single_node_id(listed) == single_proxy_id and not listed["requests"], listed
        # Share the collection, but keep the large query payload local to this item.
        try:
            workload = prepare_rest_search_workload(rest, single_proxy_id, state)
        except CollectionCreateRejected as error:
            state["recovery"] = error.phase
            shared.save(state)
            raise
        state.update(ready=True, active=True)
        shared.save(state)
        shared.in_use = True
        try:
            yield workload
        finally:
            shared.in_use = False
            if shared.state.exists():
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
            raise RuntimeError(f"Collection {resource} still exists after acknowledged Drop")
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

    def transient(error):
        if isinstance(error, requests.HTTPError):
            return error.response is not None and error.response.status_code in (502, 503, 504)
        if isinstance(error, MilvusException):
            code = error.code
            # HTTP 1807 also wraps quota denials. Only retry the rate limiter's transient rejection.
            if code == 1807:
                return isinstance(error.message, str) and error.message.startswith(
                    "request is rejected by limiter, error: request is rejected by grpc RateLimiter middleware, "
                    "please retry later: rate limit exceeded[rate="
                )
            # REST omits the legacy status and retry flag. Only accept the exact readiness responses.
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

    # Bound recovery independently at lookup, Drop and confirmation.
    retried = Counter()
    first_error = None
    while True:
        try:
            attempt()
            break
        except Exception as error:
            if not transient(error) or retried[phase] >= 2:
                if first_error is not None and mark_recovery_drop is None:
                    raise first_error from error
                raise
            if first_error is None:
                first_error = error
            retried[phase] += 1
            logging.warning("Rechecking REST cleanup after transient %s failure for %s", phase, resource)
            sleep(0.1 * retried[phase])
    if on_cleaned is not None:
        # A recovered RPC error still fails the test, but no Drop remains pending.
        on_cleaned()
    if first_error is not None and mark_recovery_drop is None:
        raise first_error


def drop_rest_collection(
    rest, collection, owner, *, uncertain, mark_recovery_drop=None, phase=None, create_deadline=None, on_cleaned=None
):
    filters = {"collectionName": collection}

    def collection_call(action, timeout):
        reply = rest(f"collections/{action}", filters, timeout=timeout)
        if reply["code"] not in (0, 100):
            raise MilvusException(reply["code"], reply["message"])
        return reply

    def owned_collection_exists(timeout):
        info = collection_call("describe", timeout)
        if info["code"] == 100:
            return False
        if info["data"].get("description") != owner:
            raise CleanupStopped(f"Refusing to drop collection {collection} without its test owner marker")
        return True

    drop_owned_resource(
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


def prepare_rest_search_workload(rest, node_id, state):
    collection = state["collection"]
    filters = {"collectionName": collection}
    generator = np.random.default_rng(1113)
    inserted_vectors = generator.random((WORKLOAD_ROWS, 128), dtype=np.float32)
    batch_size = 5000
    try:
        if not state["ready"]:
            load_rest_collection(rest, filters, state["owner"], inserted_vectors, batch_size)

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


def load_rest_collection(rest, filters, owner, inserted_vectors, batch_size):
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
        # Only the Create HTTP limiter runs before dispatch. Later writes can fail after creation.
        if reply["code"] == 102 or (
            reply["code"] == 1807 and reply["message"].startswith("request is rejected by limiter, error: ")
        ):
            raise CollectionCreateRejected(reply)
        assert reply["code"] == 0, reply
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
    while successful(rest, "collections/get_load_state", filters)["loadState"] != "LoadStateLoaded":
        assert monotonic() < deadline, "Collection did not load"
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
        expected_type = "int64" if invalid_field == "minElapsedMs" else "string"
        if invalid_field == "requestIds" and not isinstance(value, list):
            expected_type = "[]string"
        assert mismatch[1] == expected_type, (invalid_field, result)
        position = re.search(r"at index (\d+):", result["message"])
        if position:
            key = f'"{invalid_field}":'
            start = encode_payload(payload).index(key) + len(key)
            end = start + len(encode_payload(value))
            if isinstance(value, list):
                # Exclude both brackets when checking an array element.
                start += 1
                end -= 1
            assert start <= int(position[1]) < end, (invalid_field, result)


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
        while monotonic() < deadline:
            rows = records()
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, collection, node_id, expr, trace_id, expected_request_user)
                break
            require_pending_search(call, "Search completed before List captured it")
            sleep(0.01)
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
        while monotonic() < deadline:
            rows = records()
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
                request_id = row["requestId"]
                break
            require_pending_search(call, "Search completed before List captured it")
            sleep(0.01)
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
    for interval in (0.02, 0.002):
        if cancel_after_filter_checks(rest, rest_search_workload, expected_request_user, interval):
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
        for start in range(0, len(data), TOPK):
            seen = set()
            previous = 0
            for rank, hit in enumerate(data[start : start + TOPK]):
                assert isinstance(hit, dict), (start, hit)
                pk = hit["id"]
                assert isinstance(pk, str) and pk.isascii() and pk.isdecimal(), hit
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


def cancel_after_filter_checks(rest, rest_search_workload, expected_request_user, interval):
    filters, node_id, vectors, _ = rest_search_workload
    trace_id = uuid4().hex
    expr = "id >= 0"

    def records(**extra):
        listed = successful(rest, "requests/running/list", {**filters, **extra})
        assert single_node_id(listed) == node_id
        return listed["requests"]

    rejected_reason = f"wrong-user-{trace_id}"

    submitted_ms = time() * 1000
    submitted = monotonic()
    with running_search(
        rest,
        "entities/search",
        {**filters, "data": vectors, "annsField": "vector", "filter": expr, "limit": TOPK},
        trace_id=trace_id,
        timeout=90,
    ) as call:

        def require_normal_completion():
            # A successful Search may still be in transit after unregistration.
            # Recheck the private collection without the filters under test first.
            remaining = records()
            assert not remaining, ("Search still registered", remaining)
            check_completed_search(call.result(timeout=2), vectors)

        deadline = monotonic() + 30
        first = None
        while monotonic() < deadline:
            first_begin = monotonic()
            rows = records()
            first_end = monotonic()
            first_wall_ms = time() * 1000
            if not rows and first is not None:
                require_normal_completion()
                return False
            if rows:
                row = live_search_row(rows)
                check_search_identity(
                    row, filters["collectionName"], node_id, expr, trace_id, expected_request_user, previous=first
                )
                first = row
                if first["state"] == "Running":
                    break
            if call.done():
                require_normal_completion()
                return False
            sleep(0.02)
        else:
            pytest.fail("List did not capture a Search in the Running state")

        request_id = first["requestId"]
        assert first["elapsedMs"] <= (first_end - submitted) * 1000 + 1, first
        skew = float(os.getenv("MILVUS_CLOCK_SKEW_MAX_MS", "5000"))
        assert 0 <= skew <= 60_000
        assert submitted_ms - skew <= first["startTimeMs"] <= first_wall_ms + skew, first
        assert abs(first_wall_ms - first["startTimeMs"] - first["elapsedMs"]) <= (
            skew + (first_end - first_begin) * 1000 + 100
        ), first

        def check_snapshot(row, previous, previous_begin, previous_end, begin, end):
            check_live_snapshot(previous, row)
            assert row["elapsedMs"] <= (end - submitted) * 1000 + 1, row
            # Each snapshot is taken within its RPC. Pre-registration work cannot extend this interval.
            delta = row["elapsedMs"] - previous["elapsedMs"]
            assert (begin - previous_end) * 1000 - 10 <= delta <= (end - previous_begin) * 1000 + 10, (previous, row)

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
        reason = "reason-start-" + "cancelreason" * 1024 + "-reason-end"
        cancel_begin = monotonic()
        result = successful(
            rest, "requests/running/cancel", {"requestIds": [request_id], "user": first["user"], "reason": reason}
        )
        cancel_end = monotonic()
        assert single_node_id(result) == node_id
        if result["notFound"] == [request_id] and result["canceled"] == result["undetermined"] == []:
            require_normal_completion()
            return False
        canceled = live_search_row(result["canceled"], call)
        check_snapshot(canceled, last, last_begin, last_end, cancel_begin, cancel_end)
        assert result["notFound"] == result["undetermined"] == []
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], search_summary(outcome)
        assert rejected_reason not in outcome["message"]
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
        while monotonic() < deadline:
            rows = records(filters)
            if rows:
                row = live_search_row(rows)
                check_search_identity(row, filters["collectionName"], node_id, expr, trace_id, expected_request_user)
                request_id = row["requestId"]
                break
            require_pending_search(call, "Search completed before List captured it")
            sleep(0.02)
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
            while monotonic() < deadline:
                rows = records()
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
                sleep(0.02)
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
            missed = successful(
                rest,
                "requests/running/cancel",
                {"requestIds": sorted(nonmatching), "reason": f"wrong-id-{uuid4().hex}"},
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
    finally:
        sdk.close()
    assert not records()
    repeated = successful(rest, "requests/running/cancel", {"requestIds": [request_id]})
    assert single_node_id(repeated) == node_id
    assert repeated["notFound"] == [request_id] and not repeated["canceled"] and not repeated["undetermined"], repeated
