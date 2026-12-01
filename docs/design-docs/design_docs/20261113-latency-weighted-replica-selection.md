# Latency weighted replica selection with hedged reads

This implements the default policy for the 2.6 delegator read path, based on
[xiaofan-luan's prototype PR #55588](https://github.com/milvus-io/milvus/pull/55588).
Related issue: [#55587](https://github.com/milvus-io/milvus/issues/55587).

`proxy.replicaSelectionPolicy` (`round_robin`, `look_aside`, or `latency_weighted`;
default `latency_weighted`) is refreshable (`refreshable: true`): live changes apply to
new channel requests, while in-flight requests retain the policy and accounting
captured at entry. `proxy.hedging` (`enabled: auto`, `minDelay: 200ms`) is orthogonal to `proxy.replicaSelectionPolicy` and
applies to Search/Query regardless of which selection policy is active, sending
at most one hedge per channel request across all retry rounds (orthogonal to
`proxy.retryTimesOnReplica`). No wire protocol, storage format, persistent
metadata, or CDC state changes are involved.

## Problem and scope

A request already sent to a replica that stops answering cannot benefit from
ordinary failover until its RPC returns an error or reaches its deadline.
Fast errors also must not make a failing replica look attractive to a
latency-based selection policy.

This policy combines outcome-based replica selection with one optional hedge
per channel request. It applies to the existing proxy-to-delegator path. It does
not solve a shared WAL availability problem, guarantee zero failures, or bound
additional cluster load under every workload. Current master's QueryView path
needs a separate implementation.

## Selection and observations

Replica observations are keyed by channel, request class, and delegator node.
A request class is the request kind and its effective consistency level, such
as `search/Strong` or `query/Bounded`. Each proxy learns independently.

The weight is `1 / (effective latency * (in-flight attempts + 1))`. Effective latency is the larger of a time-decayed successful latency
mean and a decaying failure penalty. A candidate without history uses the mean
of the other candidates, or 100 microseconds when no history exists.

Every eligible replica keeps a minimum selection share, by default 0.1%, for
recovery probes. Existing serviceability and unreachable-node checks constrain
weighted selection; minimum share does not override those checks. The existing
serviceable preferred-node fast path for requery remains in effect, including
its bypass of balancer reachability checks and workload accounting.

A replica receives a penalty after three consecutive failed attempts without
a successful observation between them. The penalty uses the attempt's
remaining timeout at dispatch, defaults to 60 seconds without a deadline,
and is capped at one hour. It decays with a default time constant of 10 seconds.
Successful observations reset the consecutive failure counter; the existing
penalty continues to decay rather than disappearing immediately.

| Outcome | Observation |
|---|---|
| Success | Actual elapsed latency; reset consecutive failures |
| Late successful result discarded by `CommitAttempt` | Same successful observation |
| Input error | Ignore for replica health |
| Caller context canceled | Ignore for replica health |
| Other error, including deadline expiry | One failure |
| Primary still pending when the hedge succeeds | One failure |

An attempt can contribute at most one failure. Its completion and overtake
feedback are serialized: a later error does not double-count an earlier
overtake, and a completion already recorded is not treated as still pending
just because its result has not been consumed by the result loop. A late
success still updates the successful latency and resets consecutive failures.

## Hedge execution

Search and Query, including requery and query iterators, opt into hedging.
Other load-balancer callers receive weighted selection without hedging.

A hedge becomes eligible after the larger of the request class's p99 and
`proxy.hedging.minDelay`, which defaults to 200 milliseconds. The p99 uses successful
retry-round completion latency until the winning result, not the losing RPC's
latency or end-to-end latency across retries. Samples come from the latest
10 seconds, falling back to the latest 100 samples when fewer are recent,
with a ring capacity of 1024. Without history, the minimum delay applies.
After warmup, p99 is cached for 250 ms and recomputed using shard-local
scratch under one of 64 tracker locks. Samples use pointer-free monotonic
offsets; the hedge-outcome window and idle cleanup use the same clock.

The main result loop never performs a blocking coordinator lookup:

1. On the hedge timer, check recent hedge outcomes and start an asynchronous
   candidate lookup using the shard cache first.
2. The lookup returns a candidate snapshot only. It does not select a node,
   reserve workload, or read the main loop's mutable exclusion set.
3. The main loop filters the returned candidates using its current exclusions
   and always excludes the primary. It selects and reserves a hedge only when
   dispatching it. A single candidate does not force a coordinator refresh.
4. If alternatives exist but selection fails, a fresh lookup may run
   asynchronously. Lookup failure skips the hedge and leaves the primary
   running. An ordinary primary failure returns to the existing retry loop.
5. Completion of the round cancels the lookup. A late lookup result cannot
   dispatch a hedge in the next round or leak an in-flight reservation.

Primary and hedge share a `CommitAttempt` condition. Exactly one successful
attempt can publish a channel result and its corresponding node information;
the other returns `ErrAttemptSuperseded` and contributes only a successful
latency observation.

Dispatched attempts retain the outer request context. The loser is not
canceled immediately when one shard obtains a winner: older QueryNodes may
merge Search tasks under the leading task's context. Earlier cancellation
requires isolation on every receiving QueryNode, including during upgrades. A caller-canceled RPC does not invalidate the proxy's shard cache;
deadline expiry and transport failures with an active caller retain the
existing invalidation behavior.

Recent hedge outcomes suppress speculative traffic when it does not help.
Among the latest 128 outcomes, at least 10 within 10 seconds are required to
use the win rate. Below the default minimum win rate of 30%, only 10% of
eligible hedges are dispatched as probes. With insufficient recent outcomes,
hedging remains enabled. This is feedback control, not a hard concurrency or
request-rate budget.

## Configuration and accounting

These parameters are refreshable and apply to new channel requests.

| Key | Default | Meaning |
|---|---|---|
| `proxy.replicaSelectionPolicy` | `latency_weighted` | Selection policy |
| `proxy.latencyWeighted.decay` | `10s` | Latency and penalty decay time constant |
| `proxy.latencyWeighted.minShare` | `0.001` | Minimum candidate share |
| `proxy.hedging.enabled` | `auto` | Enable hedged Search and Query attempts |
| `proxy.hedging.minDelay` | `200ms` | Minimum hedge delay |
| `queryNode.scheduler.maxQueueWaitRatio` | `auto` | Fraction of remaining request time allowed in the read queue; `0` disables the limit |
| `queryNode.scheduler.maxQueueWait` | `1s` | Maximum queue wait when the ratio is positive, including requests without a deadline |

The hedge win-rate threshold is the internal constant
`defaultHedgeMinWinRate` (`0.3`).

The accounting owner is captured at `ExecuteWithRetry` entry. Changing
`proxy.replicaSelectionPolicy` affects later calls; in-flight calls keep their original selection,
release, and retry behavior. Weighted reservations are released when the
attempt completes, including a losing attempt. Look-aside workload is released
through the exact underlying balancer that reserved it.

Weighted retries pause for 10 ms when an untried replica remains in the
captured route. With one replica or after exhausting the route, backoff starts
at 200 ms and doubles up to 3 s. No generic retry defaults are changed.

The counter `milvus_proxy_replica_hedge_total{node_id,decision}` records `sent`,
`won`, `skipped_low_win_rate`, and `skipped_no_replica`. The node label identifies
the proxy, not every candidate; channel or collection labels are not added.

## Verification and remaining limits

Focused tests cover candidate lookup blocked while the primary succeeds or
fails, cancellation of the lookup at round end, late lookup delivery, failure
feedback ordering, hot configuration switches, late loser publication, and
caller cancellation versus deadline cache invalidation. Pure statistics tests
cover decay, minimum shares, quantiles, hedge outcomes, and cleanup.

The original prototype's fault-injection measurements are available in
PR #55588. They are historical evidence for the approach, not measurements of
this implementation. Multi-proxy fault recovery, rolling upgrades, production
workload distributions, sudden overload, and coordinator refresh amplification
still need deployment-level measurement.

Heavy and light reads in one request class share a hedge threshold and win
rate. Per-proxy learning can delay convergence at low request rates. A minimum
share is probabilistic rather than a bound on recovery time. The existing
lookup cache does not coalesce concurrent refreshes. No new refresh-coalescing
or hedge-concurrency budget is introduced without measurements justifying it.

This 2.6 path does not carry a request-level resource group routing scope;
it selects from all eligible advertised replicas for the channel. A port to
a branch with scoped routing must preserve that scope for primary, hedge,
retry, and pooled hedge statistics. Such a port must also reconcile an existing
cross-request channel blacklist with the policy's penalty and probe mechanism.

## Attempt errors and heartbeat health

An InputError prevents a new retry round but does not discard an already
running sibling. If either dispatched attempt succeeds, its result wins.
If both fail, the input error is retained even when the other error arrives
later. With only one dispatched attempt, an input error still returns
immediately. Result-size errors can vary with the serving node's limit or
snapshot; their input classification alone does not prove both attempts fail.

Weighted selection creates the heartbeat health record for each candidate.
If heartbeat cleanup removed a record, reinitialization preserves an
unreachable mark from the retained consecutive heartbeat failure count.
Healthy heartbeats or successful cost updates restore eligibility through
the existing health transitions. Minimum share does not bypass this check.

An overload refusal (`ErrServiceTooManyRequests`) is also ignored in replica
latency/failure accounting: the replica has more work than it gets done, not
that it is failing.

## Overload

Under load above what the replicas get done, requests wait in the QueryNode
read scheduler queue (`queryNode.scheduler.unsolvedQueueSize`, 1024), turning
excess traffic into long queue latency. The following behavior bounds the wait of
answered requests and fail the excess fast:

**QueryNode queue wait limit.** `queryNode.scheduler.maxQueueWaitRatio`
(default `auto`, resolving to `0` before version activation and `0.15` after; refreshable) limits how long a read task may wait in the
queue:

```
limit = min(maxQueueWait, maxQueueWaitRatio * time left until the deadline)
```

`queryNode.scheduler.maxQueueWait` defaults to `1s` (refreshable) and is also
the limit for a task without a deadline. A new
task is refused immediately with `ErrServiceTooManyRequests` when the task that
leaves the queue next (`head`) has already waited for more than half of the new
task's limit. A task whose deadline has passed fails as expired rather than
overloaded, and a task that waited longer than its limit by the time it leaves
the queue is refused then. `milvus_querynode_read_task_queue_duration{outcome="overloaded"}`
counts refused tasks.

**One extra attempt, then the refusal goes to the client.** A `Hedgeable` or `OverloadRetryable` read
gets at most one extra attempt on another replica across hedging and overload
failover combined. Either the first replica refuses it as overloaded and it
moves to another replica from the request's captured leader snapshot at once
(bypassing policy retry backoff and hedge delay), or the hedge delay fires and uses that slot. A second overload refusal
ends the request immediately with `ErrServiceTooManyRequests` without trying a
third replica or refreshing shard leaders. Non-overload replica failures (down
node, broken connection) do not consume the extra-attempt slot. However, once
an actual hedge has used that slot, an overload refusal from either attempt
ends the request when the other attempt also fails with a retryable non-overload
error, regardless of completion order. There need not be two overload refusals:
no third replica is tried in this mixed-error case. Ordinary non-overload retry
behavior is preserved when the round has no overload refusal. This applies
under all replica selection policies (`round_robin`, `look_aside`,
`latency_weighted`).

**No resending inside the RPC client.** `grpcclient.WithFailFastOnOverload`
prevents Proxy and Delegator gRPC clients from retrying `ErrServiceTooManyRequests`
against the same node, returning the overload status immediately so the caller
can failover or abort.

**Dispatched shards retain the caller context.** `LBPolicyImpl.Execute`
waits for sibling channels using their outer request context. This also keeps
unfinished hedge attempts alive when the channel fan-out completes. During a
rolling upgrade, an older QueryNode can share a merged Search's cancellation
with unrelated callers. Earlier cross-channel cancellation requires every
receiving QueryNode to provide merged-request cancellation isolation, even
when hedging and queue protection are disabled.

Regression tests exercise real Search/Query task callbacks and status
conversion, both error arrival orders, winner metadata, and no new retry after
all attempts fail. Heartbeat lifecycle tests exercise registration, the failure
threshold, cleanup, rediscovery, and recovery without manually seeding health
records. RPC outcomes are controlled in tests; no distributed configuration
rollout or snapshot-divergence reproduction is claimed.

Requery channels skipped locally are filtered before replica selection. They
create no replica observations or hedge-delay samples. A request that expires
while acquiring a client also releases selection accounting without recording
a replica failure. `ClientBase` marks local context failures only when it has
not entered any RPC callback, including expiry after the shard client was
acquired. This marker preserves the original context error and releases selection
accounting without recording replica failure penalties. Search/Query callbacks
also avoid invalidating the shard cache for this local failure.
After callback entry, a deadline failure remains replica feedback because the
client cannot establish whether the request was dispatched. System errors already observed from an attempt take
precedence over a later sibling cancellation; InputError keeps its precedence.

Queue wait is checked again when a worker starts, before `PreExecute` and
`Execute`, including time blocked handing off to the worker pool. The
`scheduled` queue-duration observation is recorded at that point. Rejection
occurs when the worker becomes available; queue budgets do not install timers.
Compatible legacy Searches may merge with different queue budgets. Each original
request retains its enqueue time and captured queue limit. At dequeue and worker
start, cancellation, deadline expiry, and queue-budget expiry remove only the
affected members; surviving members retain their own budgets after owner
promotion. Existing NQ, request compatibility, and deadline-gap merge rules still
apply. Queue-duration observations remain per scheduler entry: a partially
pruned group does not add a separate observation for every rejected member.

Unknown replica latency uses the candidate fallback before applying the current
failure penalty. A recent penalty still suppresses a replica with no successes;
a small decayed penalty cannot make an unknown replica appear faster than the
fallback. Hedge-delay samples continue to be collected while hedging is disabled
so live enabling can use the observed workload latency.

## Default behavior and retry capability

Latency-weighted selection is enabled by default. Queue wait protection and
hedged reads default to separate `auto` version gates as described below. Explicit configuration overrides
continue to apply. Near capacity, the queue limit can return overload refusals
for requests that could otherwise succeed after a longer wait.

With `maxQueueWaitRatio=0` and `proxy.hedging.enabled=false`, the new queue wait
limit and concurrent hedging are off. Overload fail-fast and one serial alternate
attempt are still active, including existing queue-capacity refusals. Compared
with the old retry loop, this can return a refusal sooner and avoids repeated
work against overloaded replicas. It can also reject a request that might have
succeeded after a longer wait; disabling hedging does not restore the old overload
retry behavior. No leader-cache lookup or coordinator refresh is performed for
this extra attempt, even if another request invalidated the cache. It uses the
latest leader snapshot obtained by this request during normal retry selection,
including any refresh before the overload refusal. Preferred-node hints apply
to primary selection only; hedges use the balancer health checks and do not
record another preferred-node selection.

`Hedgeable` permits concurrent attempts and requires isolated publication through
`CommitAttempt`. `OverloadRetryable` permits only one serial failover after a
refusal and requires the callback to have published no results or writes on that
failure. Search and Query already meet the stronger hedging contract; GetStatistics, Highlight, and RunAnalyzer
opt into serial failover without concurrent execution. This capability does not
enroll an RPC in the QueryNode read scheduler; RunAnalyzer currently calls the
analyzer directly. Delete-by-expression does
not opt in: its Query stream can already have produced DeleteTasks before a later
receive fails, so restarting the whole callback could repeat writes. Requests
without either capability propagate an overload refusal immediately.

Round-robin hedges use an independent cursor. A hedge selecting the sole
alternative no longer advances the primary cursor and biases subsequent serial
requests toward the slow replica. This does not impose deterministic iteration
order on the candidate map or change LookAside workload accounting.


## One-time hedging activation during upgrades

`proxy.hedging.enabled=auto` resolves to `false` until the MixCoord-driven
`VersionGateSwitcher` observes online session versions at least `2.6.28`
for one minute. It then writes `true` to the config center; Proxies pick up
that value through normal config refresh. The release at this threshold must
include merged-search cancellation isolation on QueryNodes. A build that still
advertises an earlier version stays off, even if it contains the isolation fix.

This is a one-time activation, not continuous capability enforcement. After
activation, an older QueryNode rejoining or a rollback does not turn hedging
off, including after MixCoord restarts. Before rolling back QueryNodes, set
hedging to `false` in the effective config source, confirm all Proxies observe
the change, and drain requests dispatched with hedging enabled. A persisted
config-center value takes precedence over YAML; editing only YAML may not
disable a previously activated gate. Explicit `true` bypasses the gate and
requires cancellation isolation on every receiving QueryNode; explicit `false` in the effective config source keeps hedging off.
Before activation, and while the config center has no overriding explicit value,
a local YAML/env opt-out must cover MixCoord (including a replacement coordinator)
as well as the target Proxies. Proxy-only `false` does not stop a MixCoord still
using `auto` from publishing `true` to the higher-priority config center.
Once the config center holds `true`, even cluster-wide YAML/env `false` cannot
override it: set `false` in the config center and verify every Proxy observes it.
An explicit config-center `false` prevents automatic activation.
Existing explicit configurations are not migrated to `auto`.

Embedded-etcd deployments activate immediately when their local version meets
the threshold, without the stability delay. Without remote config or a usable
etcd client, distributed `auto` remains off. Replica selection is independent of version activation. Queue wait protection
uses its own gate below.

## Delete-by-expression queue wait

QueryStream tasks labeled `DeleteQueryLabel` are exempt from the new queue-wait
budget. A different worker may already have streamed primary keys and caused
DeleteTasks before another worker is refused; this workload therefore remains
ineligible for overload retry. Queue capacity, cancellation, and deadlines
still apply. This exemption avoids adding wait-budget refusals to delete; it
does not make delete atomic or remove existing partial-failure behavior.

Ordinary reads still receive overload refusals when their queue budget is
exceeded. With only one eligible replica, no overload failover is available and
the refusal reaches the client. Enabling this protection can reject requests
that previously succeeded after a longer queue wait.


## Queue wait activation and mixed-version configuration

`queryNode.scheduler.maxQueueWaitRatio=auto` resolves to `0` until every online
session reaches `2.6.28` and remains eligible for one minute. MixCoord then
persists `0.15` in the config center and QueryNodes adopt it through normal
refresh. This delays new early queue refusals while old Proxies or delegators
still use their repeated overload retry loops. Explicit numeric values override
the gate; existing explicit values are not migrated to `auto`. Embedded etcd
uses its local version immediately; without remote config, `auto` stays `0`.

Old binaries parse this parameter as a float and cannot read `auto`. During a
rolling upgrade, keep shared YAML/env/config-center values numeric `0` until
all readers support `auto`; deploy `auto` only to upgraded components or remove
the explicit override after completing the upgrade. Before upgrading a cluster
already using explicit or persisted `0.15`, first set the effective config-center
value to `0` and verify every QueryNode has refreshed it. Once all readers are
upgraded, set `auto` in the effective source and restart MixCoord to register
the gate and start its stability window. Alternatively, explicitly set `0.15`
after verifying every component supports the queue-wait behavior.

Activation is one-shot: old nodes rejoining or coordinator restart do not reset
a persisted `0.15`. Before rollback, explicitly set `0` in the config center,
verify refresh on every QueryNode, and drain requests with captured queue budgets.
A local YAML/env opt-out must include MixCoord as well as QueryNodes before
activation; once a value is persisted, it overrides local YAML/env. These are
existing `VersionGateSwitcher` semantics; this PR does not change the shared
version-gate implementation or its session race behavior.

## Retry and discovery boundaries

A `NotShardLeader` or `CollectionNotLoaded` RPC response invalidates the leader
cache and carries a local marker into weighted retry. That request receives at
most one 10 ms refresh opportunity, within its original context and attempt
budget. Further exhausted routes use normal exponential recovery backoff.
Heartbeat-unavailable alternatives and ordinary transport failures do not acquire
this marker. Overload refusals retain their one-extra-attempt budget and never
refresh the leader cache for that extra attempt. Caller cancellation, including a
gRPC cancellation result racing `ctx.Done()`, preserves an earlier execution
failure; concrete InputErrors and successful attempts retain their precedence.

A request dispatched with only one eligible replica does not arm a hedge timer
or subscribe to later replica discovery. A replica that joins while that request
is pending can be used by subsequent retries or requests, but cannot hedge the
already-running single-replica attempt. This intentional backport performance
tradeoff keeps the single-replica path free of hedge timer/state overhead.

### Re-enabling automatic gates

The gates are one-shot. After an explicit `false` (hedging) or `0` (queue wait) has resolved a gate, changing it to `auto` requires a MixCoord restart to register it again. Apply the intended effective configuration to MixCoord as well as the affected workers/Proxies. Alternatively, after verifying that every component supports these behaviors, explicitly set `true` / `0.15` in the configuration center. The gates do not automatically roll back after a downgrade.
