import os
import re
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from inspect import unwrap
from urllib.parse import urlsplit

import grpc
import requests
from pymilvus.client.call_context import _api_level_md
from pymilvus.client.grpc_handler import GrpcHandler
from pymilvus.client.prepare import Prepare
from pymilvus.client.types import CompactionTaskState, CompactionType, SegmentInfo, Status
from pymilvus.client.utils import check_status
from pymilvus.decorators import IGNORE_RETRY_CODES
from pymilvus.exceptions import ErrorCode, MilvusException
from pymilvus.grpc_gen import common_pb2, milvus_pb2

UNSUCCESSFUL_COMPACTION_STATES = frozenset({"UndefiedState", "UndefinedState"})
INITIAL_RETRY_BACKOFF = 0.01
MAX_RETRY_BACKOFF = 3
RETRY_BACKOFF_MULTIPLIER = 3


@dataclass(frozen=True)
class CompactionStateInfo:
    state: str
    executing_plan_no: int = 0
    completed_plan_no: int = 0
    failed_plan_no: int = 0
    timeout_plan_no: int = 0


def submit_compaction_once(handler, collection_name, *, timeout, context=None, segment_ids=None, is_l0=False):
    """Submit a collection-wide or source-restricted manual compaction in one RPC."""
    request = milvus_pb2.ManualCompactionRequest(collection_name=collection_name, l0Compaction=is_l0)
    if segment_ids is not None:
        request.segment_ids.extend(sorted(set(segment_ids)))
        if not request.segment_ids:
            raise ValueError("segment_ids must be nonempty for a targeted compaction")
    response = handler._stub.ManualCompaction(request, timeout=timeout, metadata=_api_level_md(context))
    # DataCoord rejects the selection if a requested segment was claimed or retired after our snapshot.
    if (
        segment_ids is not None
        and response.status.code == 5
        and "not all segment ids provided could be compacted" in response.status.reason
    ):
        return -1
    check_status(response.status)
    return response.compactionID


def reload_collection_with_deadline(client, collection_name, remaining, poll_interval=1, *, retry_progress=True):
    """Release and load once, then poll progress within the caller's remaining budget."""
    handler = client._get_connection()
    context = client._generate_call_context()
    deadline = time.monotonic() + remaining()
    # The synchronous SDK load owns its polling loop, so start asynchronously
    # and keep each progress read within the original deadline.
    unwrap(GrpcHandler.release_collection)(handler, collection_name, timeout=remaining(), context=context)
    unwrap(GrpcHandler.load_collection)(handler, collection_name, timeout=remaining(), context=context, _async=True)
    while True:
        if retry_progress:
            progress = call_compaction_rpc(
                handler, GrpcHandler.get_loading_progress, collection_name, deadline=deadline, context=context
            )
        else:
            progress = unwrap(GrpcHandler.get_loading_progress)(
                handler, collection_name, timeout=remaining(), context=context
            )
        budget = remaining()
        if progress >= 100:
            return
        time.sleep(min(poll_interval, budget))


def imported_mix_outputs(before, groups, plans):
    """Follow successful Mix plans in dependency order across both import jobs."""
    active = {sid: {sid} for sid in before}
    pending = [
        plan
        for plan in plans
        if plan.compaction_type == CompactionType.MixCompaction
        and plan.state in (CompactionTaskState.Completed, CompactionTaskState.Cleaned)
        and not plan.failure_reason
    ]
    joined = False
    retired = set()
    while pending:
        deferred = []
        for plan in pending:
            sources, targets = set(plan.sources), set(plan.targets)
            assert sources and targets, plan
            assert len(sources) == len(plan.sources), f"duplicate Mix source: {plan}"
            assert len(targets) == len(plan.targets), f"duplicate Mix target: {plan}"
            if not sources <= active.keys():
                deferred.append(plan)
                continue
            origin = set().union(*(active.pop(sid) for sid in sources))
            retired.update(sources)
            assert targets.isdisjoint(retired | active.keys()), plan
            joined |= all(origin & group for group in groups)
            active.update(dict.fromkeys(targets, origin))
        assert len(deferred) < len(pending), f"unresolved Mix inputs: {deferred}"
        pending = deferred
    assert joined, f"no successful Mix connects both import jobs: {groups}, {plans}"
    return set(active), retired


def reload_compaction_outputs(
    client,
    collection_name,
    expected_segment_ids,
    retired_segment_ids,
    timeout=180,
    poll_interval=1,
):
    """Reload a quiescent collection and verify its output topology before querying PKs.

    DataCoord completion does not imply QueryNode handoff. ReleaseCollection
    waits for the old segment/channel distribution to drain; a fresh load then
    cannot serve the old readable snapshot. GetQuerySegmentInfo alone is not
    this barrier: QueryCoord filters its result against the current target.
    """
    expected_ids = set(expected_segment_ids)
    retired_ids = set(retired_segment_ids)
    if not expected_ids or expected_ids & retired_ids:
        raise ValueError("expected segments must be nonempty and disjoint from retired segments")
    if timeout <= 0 or poll_interval <= 0:
        raise ValueError("timeout and poll_interval must be positive")

    deadline = time.monotonic() + timeout
    loaded_ids = set()
    unassigned_ids = set()

    def remaining():
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise AssertionError(
                f"{collection_name} loaded topology did not match compaction outputs within {timeout:g} seconds; "
                f"expected={sorted(expected_ids)}, loaded={sorted(loaded_ids)}, "
                f"retired={sorted(retired_ids)}, unassigned={sorted(unassigned_ids)}"
            )
        return budget

    reload_collection_with_deadline(client, collection_name, remaining, poll_interval, retry_progress=False)
    while True:
        # Bypass the SDK retry decorator so each observation has a fresh budget.
        response = client._get_connection()._stub.GetQuerySegmentInfo(
            Prepare.get_query_segment_info_request(collection_name),
            timeout=remaining(),
            metadata=_api_level_md(client._generate_call_context()),
        )
        check_status(response.status)
        loaded_ids = {segment.segmentID for segment in response.infos}
        unassigned_ids = {segment.segmentID for segment in response.infos if not segment.nodeIds}
        budget = remaining()  # A late matching response must not pass.
        if loaded_ids == expected_ids and loaded_ids.isdisjoint(retired_ids) and not unassigned_ids:
            return
        time.sleep(min(poll_interval, budget))


def call_compaction_rpc(
    handler, method, *args, deadline, context=None, retry_transport=True, timeout_message=None, **kwargs
):
    """Run single-attempt handler calls under one deadline, including retries and reconnects."""
    message = timeout_message or f"timed out calling {method.__name__} for {args}"

    def remaining():
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise TimeoutError(message)
        return budget

    attempt = unwrap(method)
    backoff = INITIAL_RETRY_BACKOFF
    while True:
        try:
            result = attempt(handler, *args, timeout=remaining(), context=context, **kwargs)
            remaining()  # A late success cannot start the next phase with a fresh budget.
            return result
        except grpc.RpcError as error:
            if not retry_transport or error.code() in IGNORE_RETRY_CODES:
                raise
            if error.code() == grpc.StatusCode.UNAVAILABLE and hasattr(handler, "reconnect"):
                try:
                    handler.reconnect(timeout=remaining())
                except MilvusException as reconnect_error:
                    if reconnect_error.code != Status.CONNECT_FAILED:
                        raise
        except MilvusException as error:
            if error.code != ErrorCode.RATE_LIMIT and error.compatible_code != common_pb2.RateLimit:
                raise
        if remaining() <= backoff:
            raise TimeoutError(message)
        time.sleep(backoff)
        backoff = min(backoff * RETRY_BACKOFF_MULTIPLIER, MAX_RETRY_BACKOFF)


def get_compaction_state_info(handler, compact_id: int, timeout: float, context=None) -> CompactionStateInfo:
    return call_compaction_rpc(
        handler,
        _get_compaction_state_info,
        compact_id,
        deadline=time.monotonic() + timeout,
        context=context,
        timeout_message=f"timed out getting state for compaction {compact_id}",
    )


def _get_compaction_state_info(handler, compact_id: int, *, timeout: float, context=None) -> CompactionStateInfo:
    # The high-level PySDK API returns only state_name and drops failedPlanNo.
    request = Prepare.get_compaction_state(compact_id)
    response = handler._stub.GetCompactionState(
        request,
        timeout=timeout,
        metadata=_api_level_md(context),
    )
    check_status(response.status)
    return CompactionStateInfo(
        state=common_pb2.CompactionState.Name(response.state),
        executing_plan_no=response.executingPlanNo,
        completed_plan_no=response.completedPlanNo,
        failed_plan_no=response.failedPlanNo,
        timeout_plan_no=response.timeoutPlanNo,
    )


def wait_for_compaction_completed(
    get_state: Callable[[int, float], CompactionStateInfo],
    compact_id: int,
    timeout: float,
    poll_interval: float = 2,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Poll a compaction job and fail with useful context when it does not finish."""
    if timeout <= 0:
        raise ValueError("timeout must be greater than zero")
    if poll_interval <= 0:
        raise ValueError("poll_interval must be greater than zero")
    if compact_id == -1:
        return True

    deadline = monotonic() + timeout
    last_state = None
    state_history = []
    while True:
        remaining = deadline - monotonic()
        if remaining <= 0:
            break

        last_state = get_state(compact_id, remaining)
        state_history.append(last_state)
        # Enforce the caller's deadline even when the RPC returns a terminal
        # response after consuming its entire timeout budget.
        if monotonic() >= deadline:
            break
        if last_state.failed_plan_no or last_state.timeout_plan_no:
            raise AssertionError(
                f"compaction {compact_id} reported unsuccessful plans in state {last_state.state}; "
                f"failed plans: {last_state.failed_plan_no}; timed out plans: {last_state.timeout_plan_no}; "
                f"state history: {state_history}"
            )
        if last_state.state == "Completed":
            return True
        if last_state.state in UNSUCCESSFUL_COMPACTION_STATES:
            raise AssertionError(
                f"compaction {compact_id} entered unsuccessful terminal state: {last_state.state}; "
                f"state history: {state_history}"
            )

        remaining = deadline - monotonic()
        if remaining > 0:
            sleep(min(poll_interval, remaining))

    raise AssertionError(
        f"compaction {compact_id} did not complete within {timeout:g} seconds; "
        f"last state: {last_state.state if last_state else None}; state history: {state_history}"
    )


def run_compaction_with_workload(trigger, get_state, operation, timeout=300, poll_interval=0.01):
    """Sustain a checked workload until compaction completes; return overlap evidence.

    Each callback accepts its remaining timeout. An Executing observation counts
    only if the same workload call spans the state RPC. Completed without such
    an observation is insufficient coverage, not evidence of a product failure.
    The caller must check final results before reporting that coverage gap.
    """
    if timeout <= 0 or poll_interval <= 0:
        raise ValueError("timeout and poll_interval must be positive")
    deadline = time.monotonic() + timeout
    stop = threading.Event()
    started = threading.Event()
    lock = threading.Lock()
    active_call = None
    observed_overlap = False

    def remaining():
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise TimeoutError("compaction workload exceeded its deadline")
        return budget

    def worker():
        nonlocal active_call
        while not stop.is_set():
            with lock:
                active_call = object()
            started.set()
            try:
                operation(remaining())
            finally:
                with lock:
                    active_call = None
            stop.wait(min(poll_interval, remaining()))

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(worker)
        try:
            while not started.wait(min(poll_interval, remaining())):
                if future.done():
                    future.result()
            if future.done():
                future.result()
            trigger(remaining())

            def observe(_compact_id, rpc_timeout):
                nonlocal observed_overlap
                if future.done():
                    future.result()
                with lock:
                    before = active_call
                state = get_state(rpc_timeout)
                with lock:
                    if before is not None and active_call is before and state.state == "Executing":
                        observed_overlap = True
                if future.done():
                    future.result()
                return state

            wait_for_compaction_completed(observe, 0, remaining(), poll_interval=poll_interval)
        finally:
            stop.set()
            # Also surface failures from the last in-flight call after the
            # terminal observation, including during cleanup of a main failure.
            future.result()
    return observed_overlap


def is_segment_not_found(error):
    return (error.code == 600 or error.compatible_code == common_pb2.SegmentNotFound) and (
        "segment not found" in error.message.lower()
    )


def list_persistent_segments_once(handler, collection_name, timeout, context=None):
    """Issue exactly one persistent-segment RPC with the supplied budget."""
    request = Prepare.get_persistent_segment_info_request(collection_name)
    response = handler._stub.GetPersistentSegmentInfo(
        request,
        timeout=timeout,
        metadata=_api_level_md(context),
    )
    check_status(response.status)
    return [
        SegmentInfo(
            info.segmentID,
            info.collectionID,
            collection_name,
            info.num_rows,
            info.is_sorted,
            info.state,
            info.level,
            info.storage_version,
        )
        for info in response.infos
    ]


def _segment_snapshot(segments):
    return tuple(sorted((s.segment_id, s.num_rows, s.state_name, s.level_name, s.is_sorted) for s in segments))


def _index_coverage(descriptions, names, required_rows, collection_name):
    progress = {}
    ready = True
    for index in descriptions:
        name = index.index_name
        if name not in names:
            continue
        if index.state == common_pb2.Failed:
            raise AssertionError(f"Index {name} for {collection_name} failed: {index.index_state_fail_reason}")
        ready = ready and (
            name not in progress
            and index.state == common_pb2.Finished
            and required_rows > 0
            and index.total_rows == required_rows
            and index.indexed_rows >= required_rows
            and index.pending_index_rows == 0
        )
        progress[name] = {
            "state": common_pb2.IndexState.Name(index.state),
            "indexed_rows": index.indexed_rows,
            "total_rows": index.total_rows,
            "pending_index_rows": index.pending_index_rows,
        }
    return ready and progress.keys() == names, progress


def is_milvus_30(handler, *, deadline, context):
    """3.0 omits QueryView storage_version and has no system PK readiness policy."""
    version = call_compaction_rpc(
        handler, GrpcHandler.get_server_version, deadline=min(deadline, time.monotonic() + 5), context=context
    )
    # Release tags and dated 3.0 branch builds only. Unknown and development
    # versions (including master builds reporting 3.0.0-beta) stay strict.
    return bool(re.fullmatch(r"v?3\.0(?:\.\d+|-\d{8}-[a-fA-F0-9]+)?", version))


def management_get(path, params, timeout, endpoint=None):
    from common.common_func import param_info

    endpoint = endpoint or os.environ.get("MILVUS_MANAGEMENT_URI")
    if not endpoint:
        uri = param_info.param_uri or f"http://{param_info.param_host}:{param_info.param_port}"
        address = urlsplit(uri if "://" in uri else f"//{uri}")
        host = address.hostname
        assert host, "Set MILVUS_MANAGEMENT_URI to the Proxy management endpoint"
        host = f"[{host}]" if ":" in host else host
        scheme = "https" if address.scheme == "https" or param_info.param_secure else "http"
        endpoint = f"{scheme}://{host}:9091"
    token = param_info.param_token
    response = requests.get(
        endpoint.rstrip("/") + path,
        params=params,
        headers={"X-Milvus-Admin-Request": "true"},
        auth=tuple(token.split(":", 1)) if token and ":" in token else None,
        allow_redirects=False,
        timeout=timeout,
    )
    response.raise_for_status()
    return response.json()


def _mixcoord_settings(keys, timeout):
    """Read requested configuration keys from the coordinator, including absent defaults."""
    endpoint = os.environ.get("MILVUS_MIXCOORD_MANAGEMENT_URI")
    if not endpoint and os.getenv("MILVUS_CLUSTER_ENABLED") == "true":
        raise AssertionError(
            "BLOCKED set MILVUS_MIXCOORD_MANAGEMENT_URI to the MixCoord management endpoint "
            "(port 9091) reachable from the test runner"
        )
    path = "/management/config/get"
    params = {"keys": ",".join(keys)}
    deadline = time.monotonic() + timeout
    try:
        payload = management_get(path, params, timeout, endpoint)
    except requests.HTTPError as exc:
        # Helm runners pass either service.namespace or the full Kubernetes DNS name.
        # Standalone serves this route itself. A distributed Proxy returns 404.
        if endpoint or os.getenv("MILVUS_MANAGEMENT_URI") or exc.response is None or exc.response.status_code != 404:
            raise
        address = urlsplit(exc.response.url)
        host = address.hostname or ""
        remaining = deadline - time.monotonic()
        match = re.fullmatch(r"([a-z0-9-]+-milvus)\.([a-z0-9-]+)(?:\.svc\.cluster\.local)?", host)
        if not match or remaining <= 0:
            raise
        service, namespace = match.groups()
        endpoint = f"{address.scheme}://{service}-mixcoord.{namespace}.svc.cluster.local:9091"
        payload = management_get(path, params, remaining, endpoint)
    return payload["configs"]


def _setting(configs, key, default=None):
    items = [item for item in configs if item["key"] == key]
    if len(items) != 1:
        raise ValueError(f"cannot verify {key}")
    item = items[0]
    # Only an explicitly absent setting permits the ParamItem default.
    if item.get("error", "").endswith("key not found"):
        return default
    if item.get("error") or not item.get("value"):
        raise ValueError(f"cannot verify {key}")
    return item["value"]


def _go_bool(key, value):
    # strconv.ParseBool accepts only these exact spellings. Fail closed
    # instead of mistaking a malformed switch for a positive PK signal.
    if value in {"1", "t", "T", "true", "True", "TRUE"}:
        return True
    if value in {"0", "f", "F", "false", "False", "FALSE"}:
        return False
    raise ValueError(f"invalid setting for {key}: {value!r}")


def is_schema_bump_enabled():
    key = "dataCoord.compaction.bumpSchemaVersion.enabled"
    configs = _mixcoord_settings([key], timeout=10)
    return _go_bool(key, _setting(configs, key))


def writes_segment_indexes_to_manifest(timeout):
    key = "dataCoord.index.writeSegmentIndexToManifest"
    return _go_bool(key, _setting(_mixcoord_settings([key], timeout), key, "true"))


def expected_pk_policy():
    """A typo in the requested policy must never disable strict import checks."""
    policy = os.getenv("MILVUS_EXPECTED_PK_POLICY", "either")
    if policy not in {"either", "sorted", "pk_indexed", "none"}:
        raise ValueError(f"invalid MILVUS_EXPECTED_PK_POLICY={policy!r}")
    return policy


def pk_ready_policy(timeout):
    """Resolve auto on MixCoord, including the deprecated sort switch fallback."""
    policy = "dataCoord.segmentPKReadyPolicy"
    compact = "dataCoord.enableCompaction"
    sort = "dataCoord.sortCompaction.enable"
    legacy = "dataCoord.statsTask.enable"
    keys = (policy, compact, sort, legacy)
    configs = _mixcoord_settings(keys, timeout)
    mode = _setting(configs, policy, "auto")
    if mode != "auto":
        return mode
    enabled = _go_bool(compact, _setting(configs, compact, "true"))
    # ParamItem.readValue checks the fallback when the primary raw value
    # equals its default, even if milvus.yaml explicitly supplied it.
    key = legacy if _setting(configs, sort, "true") == "true" else sort
    sorting = _go_bool(key, _setting(configs, key, "true"))
    return "either" if enabled and sorting else "none"


def pk_lookup_snapshot(collection_id, timeout, *, expected_rows=None):
    """Read DataCoord's PK gate for this collection. User index progress excludes system indexes."""
    segments = management_get("/api/v1/_dc/segments", {"in": "dc", "collection_id": collection_id}, timeout)
    ready, rows = {}, {}
    for s in segments:
        if (
            int(s["collection_id"]) != collection_id
            or s.get("state") != "Flushed"
            or s.get("level") != "L1"
            or s.get("is_invisible")
            or s.get("is_importing")
        ):
            continue
        sid = int(s["segment_id"])
        assert sid not in ready, f"duplicate L1 inventory entry for {sid}"
        ready[sid] = s.get("pk_lookup_ready")
        if expected_rows is not None:
            rows[sid] = int(s.get("num_of_rows", 0))
    if expected_rows is not None:
        assert rows == expected_rows, f"L1 inventory changed: expected={expected_rows}, observed={rows}"
    return ready


def _pk_sample_once(collection_id, segment_ids, deadline, expected_policy, expected_rows):
    """Bracket a positive DC sample with the refreshable MixCoord policy."""

    def read_policy():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        mode = pk_ready_policy(min(10, remaining))
        if expected_policy is not None:
            # Either mode probes only unsorted inputs. Both policies require
            # an actual index there. Still reject policy changes across a sample.
            allowed = ("either", "pk_indexed") if expected_policy == "either" else (expected_policy,)
            assert mode in allowed, f"expected {expected_policy}, MixCoord reports {mode}"
        return mode

    policy = read_policy()
    remaining = deadline - time.monotonic()
    # For manual Mix, the effective policy decides if unsorted inputs are
    # eligible. In particular, "none" can return true without a PK index.
    if policy not in ("either", "pk_indexed") or remaining <= 0:
        return policy, {}
    # Compare physical inventory and readiness from a single DataCoord response.
    kwargs = {} if expected_rows is None else {"expected_rows": expected_rows}
    ready = pk_lookup_snapshot(collection_id, min(10, remaining), **kwargs)
    if time.monotonic() >= deadline:
        return policy, {}
    malformed = [sid for sid in segment_ids if sid in ready and not isinstance(ready[sid], bool)]
    assert not malformed, f"BLOCKED missing DataCoord PK readiness for {malformed}"
    if all(ready.get(sid) is True for sid in segment_ids):
        if read_policy() != policy or time.monotonic() >= deadline:
            return policy, {}
    return policy, ready


def _pk_sample(collection_id, segment_ids, deadline, expected_policy=None, expected_rows=None):
    # Never reuse a positive DC response after a failed policy recheck.
    for attempt in range(3):
        try:
            return _pk_sample_once(collection_id, segment_ids, deadline, expected_policy, expected_rows)
        except (requests.exceptions.SSLError, requests.exceptions.ProxyError):
            raise
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 2:
                raise
            delay = 0.2 * (2**attempt)
            if time.monotonic() + delay >= deadline:
                return None, {}
            time.sleep(delay)


def strict_pk_snapshot(collection_id, segment_ids, deadline, expected_policy="pk_indexed", *, expected_rows=None):
    _, ready = _pk_sample(collection_id, segment_ids, deadline, expected_policy, expected_rows)
    return ready


def wait_for_strict_pk_indexes(collection_id, segment_ids, timeout=660):
    """Strict runs require a system lookup even for sorted segments."""
    if expected_pk_policy() != "pk_indexed":
        return
    assert segment_ids
    deadline = time.monotonic() + timeout
    ready = {}
    while time.monotonic() < deadline:
        ready = strict_pk_snapshot(collection_id, segment_ids, deadline)
        if time.monotonic() < deadline and all(ready.get(sid) is True for sid in segment_ids):
            return
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    raise AssertionError(f"collection {collection_id} expected PK indexes on {segment_ids}, observed {ready}")


def wait_for_stable_flushed_segments(
    handler, collection_name, expected_rows, timeout=120, poll_interval=2, context=None
):
    """A backup needs a stable set of flushed files, independent of asynchronous PK indexing."""
    return _wait_for_segments(
        handler, collection_name, 1, timeout, poll_interval, context, expected_rows, require_pk=False
    )


def wait_for_compaction_eligible_segments(
    handler,
    collection_name,
    minimum_segment_count,
    timeout=30,
    poll_interval=2,
    context=None,
    index_name=None,
    *,
    index_names=(),
    expected_rows=None,
):
    """Wait for stable Mix inputs and any requested user indexes under one deadline.

    For unsorted inputs, set MILVUS_MIXCOORD_MANAGEMENT_URI when MixCoord
    has a separate management endpoint. The query gate alone can pass under
    the none policy without a usable system index.
    """
    required_indexes = set(index_names)
    if index_name is not None:
        required_indexes.add(index_name)
    return _wait_for_segments(
        handler,
        collection_name,
        minimum_segment_count,
        timeout,
        poll_interval,
        context,
        expected_rows,
        require_pk=True,
        required_indexes=required_indexes,
    )


def _wait_for_segments(
    handler,
    collection_name,
    minimum_segment_count,
    timeout,
    poll_interval,
    context,
    expected_rows,
    *,
    require_pk,
    required_indexes=(),
):
    deadline = time.monotonic() + timeout
    pending_pk = set()
    policy = None
    expected_policy = expected_pk_policy()
    sort_only = None
    # DescribeIndex with an empty name returns all indexes for the same DataCoord view.
    request_name = next(iter(required_indexes)) if len(required_indexes) == 1 else ""
    previous_snapshot = None
    stable_observations = 0
    latest_segments = []
    latest_index = None
    retry_backoff = INITIAL_RETRY_BACKOFF

    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        try:
            latest_segments = list_persistent_segments_once(
                handler, collection_name, timeout=remaining, context=context
            )
            snapshot = _segment_snapshot(latest_segments)
            required_rows = sum(segment.num_rows for segment in latest_segments)
            all_segments_eligible = (
                len(snapshot) >= minimum_segment_count
                and (expected_rows is None or required_rows == expected_rows)
                and all(s.state_name == "Flushed" and s.level_name == "L1" for s in latest_segments)
            )
            # The manual selector accepts sorted inputs directly. For unsorted
            # sources, verify the exact IDs on every poll, including mixed layouts.
            pending_pk = {s.segment_id for s in latest_segments if not s.is_sorted} if require_pk else set()
            if all_segments_eligible and pending_pk:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if sort_only is None:
                    sort_only = expected_policy == "sorted" or (
                        expected_policy == "either" and is_milvus_30(handler, deadline=deadline, context=context)
                    )
                if sort_only:
                    policy = "sorted"
                else:
                    policy, ready = _pk_sample(latest_segments[0].collection_id, pending_pk, deadline)
                    pending_pk -= {sid for sid, value in ready.items() if value is True}
                all_segments_eligible = not pending_pk
            if all_segments_eligible and required_indexes:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                response = handler._stub.DescribeIndex(
                    Prepare.describe_index_request(collection_name, request_name),
                    timeout=remaining,
                    metadata=_api_level_md(context),
                )
                check_status(response.status)
                all_segments_eligible, latest_index = _index_coverage(
                    response.index_descriptions, required_indexes, required_rows, collection_name
                )
                if all_segments_eligible and len(required_indexes) > 1:
                    # Equal row totals alone cannot distinguish a replacement segment.
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    after = list_persistent_segments_once(handler, collection_name, timeout=remaining, context=context)
                    all_segments_eligible = snapshot == _segment_snapshot(after)
        except grpc.RpcError as error:
            if error.code() in IGNORE_RETRY_CODES:
                raise
            if error.code() == grpc.StatusCode.UNAVAILABLE and hasattr(handler, "reconnect"):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    handler.reconnect(timeout=remaining)
                except MilvusException as reconnect_error:
                    if reconnect_error.code != Status.CONNECT_FAILED:
                        raise
                if time.monotonic() >= deadline:
                    break
            previous_snapshot = None
            stable_observations = 0
            remaining = deadline - time.monotonic()
            if remaining <= retry_backoff:
                break
            time.sleep(retry_backoff)
            retry_backoff = min(
                retry_backoff * RETRY_BACKOFF_MULTIPLIER,
                MAX_RETRY_BACKOFF,
            )
            continue
        except MilvusException as error:
            segment_disappeared = is_segment_not_found(error)
            is_rate_limit = error.code == ErrorCode.RATE_LIMIT or error.compatible_code == common_pb2.RateLimit
            if not (segment_disappeared or is_rate_limit):
                raise
            previous_snapshot = None
            stable_observations = 0
            remaining = deadline - time.monotonic()
            delay = poll_interval if segment_disappeared else retry_backoff
            if remaining <= delay:
                break
            time.sleep(delay)
            if is_rate_limit:
                retry_backoff = min(
                    retry_backoff * RETRY_BACKOFF_MULTIPLIER,
                    MAX_RETRY_BACKOFF,
                )
            continue
        if time.monotonic() >= deadline:
            break
        retry_backoff = INITIAL_RETRY_BACKOFF
        if all_segments_eligible and snapshot == previous_snapshot:
            stable_observations += 1
            if stable_observations >= 2:
                return latest_segments
        else:
            stable_observations = 1 if all_segments_eligible else 0
        previous_snapshot = snapshot

        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(poll_interval, remaining))

    target = "compaction candidates" if require_pk else "flushed sources"
    raise AssertionError(
        f"Segments for {collection_name} did not become stable {target} "
        f"(Flushed, L1) within {timeout} seconds; "
        f"last snapshot: {previous_snapshot}"
        + (f"; pending PK lookup: {sorted(pending_pk)}, policy={policy}" if pending_pk else "")
        + (f"; expected rows: {expected_rows}" if expected_rows is not None else "")
        + (f"; index {request_name or sorted(required_indexes)}: {latest_index}" if required_indexes else "")
    )
