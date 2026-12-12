# Broadcaster resource critical sections

`broadcast.AcquireResourceKeys(ctx, keys...)` exposes the Broadcaster's resource
locker to local work on either cluster role. It returns a Guard with idempotent
`Release()`, waits with context cancellation, and does not issue a broadcast or
wait for WAL readiness. `BroadcastHeader.Resource_keys` is the only durable
resource declaration. There is no GC-specific proto, domain or callback hook.

## Lock ownership and ordering

`resourceKeyLocker` has one queue for held and pending requests, one shared/
exclusive ResourceKey conflict rule, and one Guard type. There is no extra
admission object, second read/write counter table or underlying KeyLock state.
Multiple keys are acquired as a unit; duplicate identities use exclusive mode
if either declaration is exclusive. Pending DDL requests precede local work.

Primary DDL entrance transfers its Guard directly to the durable Task. A
replicated Task registers a task Guard on first ACK; recovery restores guards
before publishing the Broadcaster. A task Guard excludes local acquisitions
without ordering DDL execution by arrival: the existing CChannel callback
scheduler still orders replicated callbacks. Task initialization and AckOnce
wait for earlier local Guards to finish outside the manager/task mutex.

The primary entrance locker and the callback scheduler retain their existing
separate execution stages. Their responsibilities are not interchangeable:
a primary Task holds its entrance Guard while running its callback, and
replicas can receive shard ACKs before their CChannel order is known.

A Task releases its Guard only after successful TOMBSTONE persistence. Failure,
cancellation or uncertain persistence retains it; TOMBSTONE/DONE recovery does
not reacquire it. Waiting local Acquire calls are canceled on Broadcaster
shutdown, while shutdown waits for acquired Guards to be released by callers.

## GC uses DDL names

GC reads the authoritative shared collection metadata by CollectionID, then
requests SharedDBName and ExclusiveCollectionName, just like CreateSnapshot's
existing DDL entrance. DBName protects against Rename/MoveDatabase; after
acquisition both GC and CreateSnapshot recheck the ID's current database and
collection names. A changed name releases the stale lock and defers/retries the
operation. No CollectionID ResourceDomain is needed.

**Dropping and NotFound collections bypass Broadcaster acquisition.** Drop
publishes Dropping in its ordered callback after earlier Snapshot callbacks,
and new Snapshot capture cannot start for that ID afterwards. Physical IDs are
not reused by a new collection with the same name. This bypass does not remove
formal Snapshot segment/build reference checks or any existing GC eligibility
checks. Restoring is not a bypass state. A path with an unknown CollectionID is
not a confirmed NotFound: it conservatively acquires ExclusiveCluster.

Scanning/queueing does not hold a Guard. The executing deletion unit acquires,
rechecks current Snapshot references, deletes and releases. Acquisition has a
short 10 ms budget; timeout defers the candidate without canceling admitted IO.
Independent objects use one object/prefix unit. File-plus-catalog cleanup uses
one segment/index group or metadata transaction, with child workers inheriting
the Guard rather than recursively acquiring it. No Guard encloses an entire
GC round or collection-wide object scan. Slow IO can still extend a unit's
hold time; further splitting requires a durable retirement protocol.

Nested deletes inherit collection scope only for verified children. For a
legacy local V3 segment this includes its validated manifest base and
segment-rooted index files under that exact base. A build-rooted V0 key
without IndexMeta can use the segment record when its partition and segment
match. Unknown owners still require cluster admission. Each delete rechecks
Snapshot references, including when the collection is dropping or gone.
Skipped deletes retain the metadata needed to retry. Only successful removal
or confirmed absence allows the corresponding record to be discarded.

Index GC tries its Broadcaster guard once before local snapshot admission.
A conflict at either guard defers the index deletion immediately. The
V0 orphan sweep uses the exclusive cluster key when it only knows the BuildID.
Queued index deletions acquire both guards at execution and recheck durable
build pins before removing objects. Legacy snapshot creation and AckAll still
wait for locally admitted index deletions to drain. The task-owned Broadcaster
guard covers shard revision selection at AckOnce until publication.

Partition-level LOB files can be shared by multiple segment revisions. For a
collection with deletion candidates, LOB GC reads the manifest revisions in
its published snapshots before taking a Guard. Under the collection Guard,
each deletion checks for any SnapshotID published since that scan and defers
to the next sweep if it finds one. An unreadable snapshot defers deletion for
its collection. Import V3 job staging directories contain job-owned temporary
objects. Their cleanup uses job liveness and the newest object modification time.

## Recovery and replication boundary

AckAll publishes durable Snapshot metadata and its in-memory references before
Task completion hands protection over. Local Guard checks cannot protect a
replicated Task that has not yet arrived: prior to its first ACK, protection
still relies on WAL barriers and live DataView/checkpoint rules. Capture must
sample metadata only after its Task Guard is ready. Strict guarantees require
participating nodes to support this locking, barrier and AckOnce protocol;
older GC binaries do not participate merely because the wire field is reused.

## DataView pins and Snapshot GC

A task's collection reservation protects source files while its DataView refs
retain the exact per-shard versions, including parents retired after AckOnce.
DataCoord reconciles its LoadableProjection before pinning. AckOnce verifies
the selected bases against the same metadata read that freezes active L0 IDs.
A failed capture releases the tentative pin. A successfully prepared checkpoint
retains it across uncertain catalog writes.

Pure V3 shards have no private capture objects. Legacy file descriptions for
unversioned bases remain protected until formal Snapshot publication. MixCoord
re-pins all retained versions before starting version GC. The task releases
the references at durable TOMBSTONE, after durable Snapshot references take
ownership. See [Snapshot cut and shard capture](snapshot.md).
