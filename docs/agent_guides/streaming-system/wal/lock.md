# Lock

The Lock interceptor enforces exclusive/shared access on VChannel or PChannel scope during append, preventing concurrent conflicting operations.

## Lock Levels

- **PChannel-level**: A global RWMutex. Exclusive lock blocks all appends on the entire PChannel; shared lock allows concurrent appends.
- **VChannel-level**: A per-key RWMutex. Exclusive lock blocks appends on a specific VChannel; shared lock allows concurrent appends to the same VChannel.

For collection-scoped broadcasts, exclusive locking applies to the data VChannel copies. The CChannel copy uses shared
locking so DDL with non-conflicting ResourceKeys can append concurrently; conflicting DDL remains serialized by the
Broadcaster's ResourceKey lock. PChannel-level messages sent through the CChannel still acquire the global exclusive lock.

See [Message Semantic Docs](../message/message.md) for per-message lock requirements.

ACK mode is orthogonal to these locks. `AckBarrier` does not upgrade shared
append access or add transaction termination; both depend on the message type.
Its suffix Flush fence belongs to the consuming path and does not hold an
append mutex until ACK completion.

## Pre-TimeTick Write Guards

Under the shared VChannel lock and before `TimeTick` allocates the write
timestamp, `DoAppend` runs two optional guards for non-replicated messages in
fixed order:

1. `InterceptorBuildParam.PKIndexGuard` (`WriteGuard`, installed by `shard` when
   `InterceptorBuildParam.PKIndexLookup` is non-nil) — performs primary-key-index
   admission, per-key FIFO serialization, and decision. If the index must wait
   for recovery or observe, it returns `*redo.WaitRequiredError` before
   `RowLock` is touched, releasing WAL locks so `redo` can wait outside the
   append locks via `WaitOutsideAppend`. Its deferred release callback receives
   the final append error to resolve the intent as `Appended`, `NotAppended`, or
   `InDoubt`.
2. `InterceptorBuildParam.RowLock` (`MessageRowLock`, installed by
   `partialupdate` when CAS is enabled) — takes per-PK row locks for partial
   update CAS.

Guards release in LIFO order (`RowLock` -> `PKIndexGuard` -> WAL locks) after
the downstream append returns.

## Local flush and replication

With partial-update CAS enabled, the lock interceptor also acquires local row
locks before TimeTick allocation. A standalone CAS Upsert locks the union of
inserted and explicit delete PKs exclusively. Its proof and write set belong to
one append attempt. Locks remain held through CAS validation, durable append,
PK-version publication and TimeTick ACK/MVCC completion; redo releases them and
repeats admission. Replicated messages bypass this local row-lock hook. See
[CAS autocommit Upsert](../../../design-docs/design_docs/wal/partial_update_autocommit.md).

Every successfully appended exclusive operation aborts transactions in its lock
scope, regardless of their local or replicated origin. `DoAppend` explicitly
cleans up transactions after append succeeds, then its deferred unlock releases
the locks. The lock guard only manages locking. Failed or deduplicated operations
do not abort.
An ignored AlterReplicateConfig record is also a no-op. ManualFlush affects one
business VChannel per copy; FlushAll and topology changes affect the PChannel.
Replication prefix cleanup completes under the same outer WAL lock before replay
can enter the affected scope. There is no separate Flush or ForcePromote cleanup API.
See [Local Flush Control](local-flush.md).

## Key Packages

- `internal/streamingnode/server/wal/interceptors/lock/` — `lockAppendInterceptor`, builder

The message type determines append lock scope and transaction cleanup for all three broadcast ACK modes. Selecting BARRIER alone adds no exclusive lock or transaction abort. See [Broadcast ACK ordering modes](../../../design-docs/design_docs/wal/broadcast_ack_mode.md).
