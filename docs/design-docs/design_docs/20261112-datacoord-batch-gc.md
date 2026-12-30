# DataCoord batch garbage collection

Related issue: #54143. Builds on segment writer locks in #54675.

## Scope

Batch the existing dropped-segment, field-index and record-only segment-index
cleanup paths. Eligibility remains governed by retention, loaded segments,
snapshots, DataView compaction lineage, index readiness and the physical
StreamingNode checkpoint. Missing or unreadable checkpoints retain segments.
Manifest-resident index retirement keeps its existing publication transaction.
Physical segment and index artifacts are local to each cluster; this does not
add a logical state transition or WAL/CDC message.

## Deletion and retry

The dropped-segment pipeline prepares bounded windows concurrently (reading each
indexed StorageV3 manifest at most once), marks index tasks deleted, retires
dropped-segment readiness summaries, removes external exact file keys, removes
V3 segment directories (which include segment-rooted `v2` `_index/` artifacts),
releases snapshot index-GC guards, deletes segment-index metadata, then removes
the segment metadata. Only candidates that complete a stage enter the next.
External (`v0`/`v1`) exact index files go before V3 directories so an index
deletion failure retains the manifest that identifies the files to retry;
segment-rooted (`v2`) paths strictly under the validated V3 segment prefix are
still validated and snapshot-checked (recording their BuildIDs for Pass 2
in-memory rechecks) without redundant exact-key pre-deletion on S3/MinIO, GCS,
and local storage. On Azure (`AzureObjectStorage`), where recursive prefix
listing skips 0-byte blobs, segment-rooted `v2` `_index/` paths are retained in
`exactFiles` and explicitly deleted before prefix removal so 0-byte index
artifacts are not orphaned. Existing path ownership and local-root validation
are unchanged.

Catalog segment deletion has two phases. First remove the slash-terminated
insert, delta, stats and BM25 binlog prefixes for segments that may hold legacy
binlog KV rows (clean StorageV3 segments with `ManifestPath != ""` and empty
in-memory binlog slices skip Phase 1 subtree scans because V3 catalog writes
never persist binlog KVs); after every prefix batch succeeds, remove segment
main records by exact key. Batches obey the backend transaction operation limit.
No old CAS persistence layer is used. This is deliberately not one atomic
transaction: an interrupted prefix phase retains every main record; an
interrupted record phase can leave a subset of main records. All files and
binlog prefixes are already gone for records removed in that final phase.
Retries are idempotent. In-memory removals publish only after the catalog call
succeeds; a restart rediscovers remaining durable markers.

GC rechecks immutable segment identity, snapshot pins (including recorded
manifest BuildIDs), and in-memory index task parity under the manifest locks
and snapshot guards before file removal — with zero second S3 manifest reads —
and rechecks segment identity under segment writer locks before catalog removal.
Snapshot index-GC guards are released immediately after summary retirement and
object/prefix deletions complete, before catalog metadata cleanup. Index
metadata batches acquire BuildID locks in order and skip records whose identity,
version, state or file keys changed. Publication retains the master lock order:
manifest locks, BuildID locks, segment writer locks, then MetaStore shards.
Pause acknowledgements occur outside deletion batches; queued candidates are
filtered again before deletion starts. Segment-index GC rechecks both global
and collection pauses at record-only and manifest deletion boundaries, including
an empty record-only batch before manifest cleanup. A pause received during
manifest file deletion waits for its metadata transaction to finish before it
is acknowledged; a resumed sweep can retry candidates skipped while paused.

## Object storage

S3/MinIO uses the SDK's Multi-Delete API when
`dataCoord.gc.batchDelete.enableBulkRemove` is true (default), with at most
1000 unique objects per request, and automatically falls back to bounded
individual deletes (with a rate-limited warning) strictly on request-level HTTP
`501 Not Implemented` or `405 Method Not Allowed`. Ambiguous HTTP `200`
empty/unparseable/truncated responses, per-key errors, HTTP `500`, request-level
`NoSuchKey`, throttling (`503`/`429`), permission (`403`), network, and
cancellation errors fail closed without fallback; operators on non-standard S3
endpoints that return non-conforming HTTP `200` bulk responses can dynamically
disable bulk deletion via `dataCoord.gc.batchDelete.enableBulkRemove=false`
without restarting DataCoord. Other backends (or when `enableBulkRemove` is
false) use bounded individual deletes.
`dataCoord.gc.batchDelete.maxDeleteKeysPerSec` (default `2000`, `0` unlimited;
non-finite or negative values fall back to the default) paces batch, fallback,
and non-bulk remote delete key throughput. For bulk POSTs, each slice size is
atomically bounded to `min(remaining, 1000, burst)` and authorized in a single
`WaitSlice` acquisition against the limiter burst sampled when that slice
starts (an already-reserved in-flight `WaitN` reservation is not retroactively
canceled if the rate is lowered while waiting), so subsequent slices
immediately adopt the reduced burst. Each
requested path has an outcome: exact-key NotFound is success (unless paired with
a non-NotFound error for the same key), whereas remote prefix LIST NotFound/404
failures and missing, unknown, or failed results fail closed and retain later
metadata. Prefix deletion lists each prefix separately with bounded
slowdown-aware concurrency and coalesces discovered object keys into bounded
delete batches. It does not assume a server-side multi-prefix delete operation.
Cancellation stops subsequent metadata stages; partial object deletion is retried.

`dataCoord.gc.droppedSegment.batchDelete.batchSize` defaults to `256` (accepting
1–1000) and `dataCoord.gc.indexFileBatchDelete.batchSize` defaults to `1000`
(accepting 1–1000). They bound admission by candidates and estimated object
paths; one oversized segment or index is processed alone. SDK requests remain
bounded. Distinct slowdown-aware `removeConcurrent` semaphores limit LIST/Pass 1
manifest preparation separately from DELETE workers so prefix listing cannot
deadlock against individual-delete flushes. Metric names and
label sets are unchanged.

## Verification boundaries

Regression coverage includes partial and missing object results, prefix failures,
NotFound, cancellation, paused collections, stale metadata, manifest publication,
snapshot protection, exact-key sibling preservation, both catalog failure phases
and idempotent retries. A real SDK HTTP test verifies request splitting and
per-object error mapping. Local fault injection and allocation/request-count
benchmarks do not establish production throughput, distributed upgrade behavior,
or a deployed TiKV result.
