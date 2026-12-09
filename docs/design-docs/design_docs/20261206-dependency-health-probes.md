# MEP: Rocksmq and Woodpecker Dependency Health Probes

- **Created:** 2026-12-06
- **Author(s):** @Lcos-000
- **Status:** Draft
- **Component:** Proxy | Storage
- **Related Issues:** #56451
- **Released:** TBD

## Summary

Replace the unconditional healthy result for Rocksmq and Woodpecker in the
Proxy dependency endpoint with bounded probes that report the real local or
service dependency state.

The response keeps the existing `MQClusterStatus` JSON shape. A failed probe
sets `health_status=false`, fills `unhealthy_reason`, and reports any endpoint
members that were discovered. A later request performs a new probe and can
return healthy after recovery.

## Motivation

The Proxy already exposes `/_cluster/dependencies`, but Rocksmq and Woodpecker
currently bypass dependency checks and set health to true. Operators therefore
cannot distinguish a usable MQ from a missing local database, a closed local
instance, unavailable metadata, or an unreachable Woodpecker service.

Woodpecker service failures can also leave a StreamingNode looking registered
while WAL assignment cannot open a usable backend. Reporting the backend probe
result gives operators a direct signal without adding writes to the normal WAL
path.

## Public Interfaces

No route or response field changes are introduced.

The existing fields retain their meanings:

- `mq_type`: selected MQ type;
- `health_status`: result of the current bounded probe;
- `unhealthy_reason`: stage-specific failure reason;
- `members_health`: local member, discovered Woodpecker endpoints, or the
  configured embedded object-storage endpoint.

The internal `dependency.HealthCheck` function accepts a request context so
HTTP cancellation can reach the probe. Existing Kafka and Pulsar response
formats remain unchanged.

## Design Details

### Probe dispatch

`dependency.HealthCheck` resolves `mq.type=default` through a non-panicking
selector for the health surface. Invalid or incomplete configuration produces
an unhealthy status instead of panicking the process.

The Proxy passes `c.Request.Context()` to the dependency probe. Rocksmq and
Woodpecker apply a three-second probe deadline, bounded further by the request
context.

### Rocksmq

Rocksmq is process-local and owns a singleton RocksDB handle. The health probe
must not reopen the configured database path, because a second open collides
with the live handle's RocksDB lock.

The probe performs these read-only checks:

1. configured path exists, is a directory, and can be opened/read;
2. the global `server.Rmq` instance exists and is serving;
3. the existing metadata store can check the `topic_id/` prefix.

The metadata check is prefix-existence based rather than a full topic metadata
scan. Lock acquisition observes the probe context so a health request does not
wait indefinitely behind a RocksMQ operation.

The member endpoint is `local`. The probe does not create topics, producers,
consumers, or consumer groups.

A lock held before Milvus initialization remains a startup failure: the current
RocksMQ factory calls `mlog.Fatal` when initialization cannot acquire its DB.
The endpoint probe covers the running process state and does not attempt to
recover from a failed process initialization.

### Woodpecker service mode

The service probe constructs Woodpecker's native metadata provider, logstore
client pool, and quorum discovery objects. It does not create a log, producer,
consumer, log writer, or log reader.

The probe reads metadata version and calls native quorum discovery. The returned
quorum endpoints become healthy `members_health` entries. Native logstore
connections use the configured gRPC dial and SelectNodes timeout settings and
the outer three-second deadline.

All temporary metadata, etcd, quorum, and client-pool resources are closed
before the request returns.

### Woodpecker embedded modes

The HTTP probe does not call `woodpecker.NewEmbedClient`, because that
constructor can start the process-global embedded logstore and, for object
storage, perform condition-write capability initialization.

For local storage, the probe checks the resolved Woodpecker root directory and
native metadata version. For embedded object storage, it performs a read-only
object listing with bucket creation disabled, then checks native metadata
version. The member endpoint is the local root or configured object-storage
endpoint.

### Failure handling

Probe failures are converted into status fields. A panic from a native probe is
contained at the health boundary and reported as unhealthy. The normal MQ
production and consumption path is not called by any health probe.

## Compatibility, Deprecation, and Migration Plan

- Existing clients continue to parse the same JSON fields.
- Previously unconditional `true` values may become `false`, which is the
  intended behavior change.
- No WAL message, protobuf, storage layout, configuration key, or replication
  state is added.
- No dependency version upgrade is part of this change.
- Replication is unaffected because the probe does not create or mutate WAL
  state and emits no WAL message.

## Test Plan

### Unit and fault-injection tests

- Missing Rocksmq directory returns unhealthy with a reason.
- A held Rocksmq store lock causes a bounded unhealthy result.
- A real Rocksmq DB lock conflict fails initialization; an already running
  instance is not falsely marked locked by the health probe.
- Woodpecker service probe returns unhealthy for an injected unreachable or
  timed-out native endpoint.
- A sequence of failed then successful probes returns unhealthy then healthy.
- Members and reasons are serialized through `/_cluster/dependencies`.
- Probe execution does not invoke producer, consumer, log writer, or log reader
  creation.

### External integration tests

Real Woodpecker broker tests are isolated behind an external-dependency build
tag/environment gate. They use a real service or mini-cluster and verify
unreachable, healthy, and recovered states. Unit tests may inject probe
failures, but an always-healthy mock is not used as integration coverage.

## Rejected Alternatives

- Keep Rocksmq and Woodpecker permanently healthy: hides outages.
- Create long-lived producers or consumers from the endpoint: changes MQ state
  and can interfere with normal consumption.
- Reopen the active RocksDB handle for every request: reports a normal live
  process as locked and creates unnecessary DB handles.
- Start a second embedded Woodpecker logstore per HTTP request: leaks or races
  the process-global embedded server and can change local runtime state.

## References

- Issue #56451
- Issue #51497
- Issue #50423
- Issue #50493
- `docs/agent_guides/streaming-system/walbackend/walbackend.md`
- `docs/agent_guides/streaming-system/streaming-client/streaming-client.md`
