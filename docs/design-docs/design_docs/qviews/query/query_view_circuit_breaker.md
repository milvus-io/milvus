# QueryView client circuit breaker

## Ownership and protocol

`queryclient.QueryViewCircuitBreaker` owns bounded cross-request observations
(Tier 1) and pairs with the request-scoped `failedNodes` set in
`QueryRetryContext` (Tier 2).
It may be injected through `ViewQueryClientConfig.CircuitBreaker` to share state
across multiple clients. StreamingNode retains replica/View selection and stores
no client health state. A planning attempt carries a fresh immutable
`QueryRoutingConstraints` containing excluded QN IDs (merged from picker
unready nodes, Tier 1 gone sessions, and Tier 2 `failedNodes`) and excluded
`(replica_id, version)` identities scoped to the request's vchannel.
Versions include DataVersion. A single-shard QN overload failover adds the
original QueryView replica to `excluded_replica_ids` for that attempt only.
Phase 1 and Phase 2 WAL failover stays inside Layer 1-A (`WALReplicaExecutor`).
Neither overload nor `excluded_replica_ids` enters the shared tables.
See [four-quadrant error handling and overload policy](query_client.md#four-quadrant-error-handling-and-overload-policy).

This unpublished protocol replaces GetQueryPlanRequest.shard_id with string
vchannel at field 2. QueryPlan and execution RPCs retain actual ShardID.

SN checks the selected exact-schema Up View against the excluded View identities.
When node exclusions are present, a call reference pins the View while SN builds
the plan. After partition resolution and optimization, SN checks its actual QN
workers before inline statistics or timed lease renewal. A rejected plan releases
its reference. Selection checks the active handoff peer before moving to
another replica. Historical Views outside that window remain ineligible. Filtering
all serving candidates yields ALL_CANDIDATES_EXCLUDED, distinct from absent or
not-yet-ready Views. Its gRPC status is Aborted: neither transparent gRPC retries
nor the WAL readiness loop may resend the same exclusions. Proxy owns the bounded
wait and rebuilds constraints on each attempt. The public Milvus error remains
retriable ServiceUnavailable. No schema/data/load/MVCC or serving-lease rule is relaxed.

## Failure classes (two-tier model)

| Tier | Class | Evidence | Removal |
| --- | --- | --- | --- |
| **Tier 1 (shared)** | QN session gone | Previously observed node disappears from session discovery and the RPC picker cannot find it (`NodeSessionUnavailable{Gone: true}`) | Five-minute TTL (cap 1024); cleared immediately when `sessionChanges` observes node reappearance (ignoring stale late callbacks); no probe |
| **Tier 1 (shared)** | View unavailable | A selected QueryNode returns `ViewNotFound` or `ViewInvalidated` | One-minute TTL (cap 16384); no probe; a new version is independent |
| **Tier 2 (request-scoped)** | QN unready / remote shutdown / in-flight disconnect | Known QN has no ready SubConn (`ErrSubConnNotReady`), `NodeSessionUnavailable{Gone: false}`, remote `VIEW_CODE_ON_SHUTDOWN` (distinct from local client close), or in-flight `codes.Unavailable` (excluding clean `io.EOF`) | Cleared when the request finishes; cleared earlier when the captured QN picker revision changes |
| **One-shot soft avoidance** | Q4 single-QN transient system error | Worker-attributed retryable system error (`merr.GetErrorType == SystemError && merr.IsRetryableErr`, excluding rate limits / bare `UNKNOWN`) | Excluded only for the immediate next replan when `has_alternative_replica` is true; **never** hard-excluded when no alternative replica exists (prevents single-replica self-exclusion into a 5s `ALL_CANDIDATES_EXCLUDED` wait) |

Picker absence alone is a discovery/connection observation, not authoritative
session deletion. The existing session observer retains at most 4096 recent
deletion records; it does not create a watch or perform etcd IO per query.
Tier 2 `failedNodes` is synchronized in `QueryRetryContext` with a monotonic
version counter (checked by `stale()` alongside picker and Tier 1 revisions) so
both Layer 2 shard retries and Layer 3 whole-request retries (retained requery
or stream `Recv` restart) avoid re-hitting a recently failed QN within the same
user request. Detached background mirror warmups exit the foreground
`QueryRetryContext` domain so late failures cannot pollute active or subsequent
attempts.

Input errors (Q1), overload/backpressure (`ErrServiceTooManyRequests`, Q3),
caller deadlines/cancellation, derived fanout cancellation, clean `io.EOF`, and
local client shutdown never trip Tier 1 or Tier 2 exclusions.
Node failure does not also poison the View. View errors exclude the exact View
identity. Successful planning alone is not worker success. Raw RPC observation
precedes reduction and includes filter-first and retained execution; retained
execution updates exclusions for Layer 3 whole-request recovery and never
substitutes a new plan for the refill alone.

Phase 1 errors never create Proxy Node/View exclusions and carry no failed View
identity. SN owns selection and local resource lifetime; ordinary handoff cannot
release a View while planning holds its call reference. Planning failures keep
their existing retry/load-intent handling. Only Phase 2 QueryNode responses create
View exclusions, using the actual execution request's full identity; this also
applies to filter-first and retained execution. Inline growing statistics remains
part of Phase 1 and does not contribute to View exclusions. All StreamingNode
RPC responses bypass breaker observation, including Phase 2 and retained calls:
WAL owner handoff can recover the same View identity, so its transient errors
must not create a View tombstone.

## Recovery, concurrency and bounds

The QN balancer publishes an immutable list of known unavailable node IDs with
a revision channel after installing its picker. Membership or readiness changes
wake waiters, including reconnects at an unchanged address. Each Proxy uses the
snapshot for its own gRPC connection. In-flight `codes.Unavailable` / EOF and
`VIEW_CODE_ON_SHUTDOWN` do not create shared Tier 1 tombstones; instead they
enter Tier 2 `failedNodes` for the current request (until the request completes
or the QN picker revision advances), preventing retries from immediately
re-hitting a dead or draining node while still leaving cross-request
connectivity decisions to the picker and session discovery.

A missing target in the picker (`ErrSubConnNotReady` / `NodeSessionUnavailable{Gone: false}`)
is avoided by the affected request until the captured picker revision changes.
The separate session discovery watch supplies positive removal evidence for a
shared Tier 1 gone-session exclusion. The View and gone session tables hold at
most 16384 and 1024 records respectively. Capacity pressure evicts the oldest
View or declines a new session record. Request-scoped Tier 2 `failedNodes`
continues to protect the request in either case. Reads do not renew TTLs. Late
RPC observations beyond their exclusion lifetime are discarded.

An all-excluded QN overload failover returns the original overload immediately.
Ordinary all-excluded admission waits poll at most once per second to notice
newly published Views, and wake early on picker changes or the earliest relevant
exclusion expiry. Adding an exclusion never wakes an admission wait. New node
exclusions and new View exclusions for this VChannel trigger a plan recheck. A
locally rejected stale plan retries immediately. A shared five-second per-request
`routingWaitBudget` in `QueryRetryContext` and the caller context bound these
waits across all retry layers; they do not consume execution-attempt budgets. No
load-info request is issued for this error.

Each retry merges the picker's unavailable nodes, unexpired Tier 1 session and
exact View exclusions, Tier 2 `failedNodes`, and any one-shot Q4 soft avoidance.
Proxy rechecks a returned plan if the picker, Tier 1, or Tier 2 version changed
during planning. All-excluded responses do not add failure evidence. When the
shared `routingWaitBudget` expires, `QueryRetryContext` marks
`routingWaitExhausted` and returns `ServiceUnavailable` so Layer 3 will not
start another whole-request wait.

Configuration is immutable on the breaker. The metric
`milvus_proxy_query_view_circuit_breaker_events_total{scope,reason}` uses only
fixed labels for transitions, expiration and capacity pressure.

## Key packages and validation

- `internal/views/queryclient/circuit_breaker*.go`: state, snapshots and RPC observations.
- `internal/querynodev2/client/handler/session_changes.go`: confirmed session removal.
- `internal/streamingnode/server/wal/snview/lb`: exact View selection and admission retries.
- `internal/streamingnode/server/wal/adaptor/query_plan.go`: selected plan identity and inline boundary.
- `internal/views/viewerror`: all-candidates-excluded planning status.

Tests cover TTL and exact identity, picker-driven connectivity,
late callbacks, non-attributed planning failures, bounds, retained execution, wire status,
and SN exclusion before lease/inline execution. Unit, integration, race, coverage
and live failure/recovery runs must be reported separately; source tests alone do
not establish runtime correctness or performance.
