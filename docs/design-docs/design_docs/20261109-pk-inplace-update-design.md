# In-place field updates by primary key

- **Created:** 2026-11-09
- **Author(s):** @MrPresent-Han
- **Status:** Under Review
- **Component:** Proxy, StreamingNode, DataCoord, DataNode, QueryNode, Segcore
- **Related Issues:** #55738
- **Released:** TBD

A primary key (PK) update assigns literal values to selected fields of existing rows. The write path records the change in the write-ahead log (WAL). Readers combine base data with visible changes until compaction folds the assignments into a new base. This document describes the target behavior and the [checks required before public writes](#6-delivery-and-validation).

## 1. Capability

One request supplies one PK or a PK list and one set of assignments shared by all those PKs. The SQL below illustrates the semantics of the Update RPC.

```sql
UPDATE t SET age = 18, name = NULL WHERE pk IN (100, 200, 300);
```

A missing PK neither inserts a row nor revives a deleted row. The request carries literal values only. Milvus can apply it without reading or replacing the entire row.

## 2. Motivation

Updating a few scalar fields through upsert can require fetching the existing full row and writing a replacement row. For random updates, fetching vectors and wide fields can load many cache blocks. Rewriting unchanged vectors also adds storage, compaction and index-build work.

PK updates avoid the full-row read and replacement insert on the write path. Queries, recovery and compaction must then account for the pending changes. Measure delta selection, expression evaluation and offset lookup separately from write amplification and file size.

## 3. End-to-end data flow

StreamingNode (SN) consumes the same committed WAL entries along two paths. The L0 materializer writes files for dispatch to sealed segments. WALSummary preserves TransformLog history for replay. A QueryNode (QN) subscribes to the stream for catchup and live delivery. The diagram shows the intended paths, including the Growing integration required before rollout.

```mermaid
flowchart TD
  Client["PKs + shared assignments"] --> Proxy["Proxy validates and routes by VChannel"]
  Proxy --> WAL["Committed WAL messages"]
  WAL --> Materializer["SN pending buffer"]
  Materializer --> L0["Separate DELETE and UPDATE L0 files"]
  L0 --> Dispatch["MixCoord schedules a prefix, DN dispatches it"]
  Dispatch --> Logs["Segment deltalogs + replay cursor"]
  Logs --> Mix["DN rewrites base rows during compaction"]
  Mix --> Base["New base + output cursor"]
  WAL -->|Live| Growing["SN Growing runtime"]
  WAL --> Summary["WALSummary / TransformLog"]
  Summary -->|Bounded history| Growing
  Summary --> Buffer["QN TransformLogBuffer"]
  Buffer --> Sealed["Local sealed segments"]
  Logs --> Load["QN loads base and persisted deltalogs"]
  Base --> Load
  Load --> Sealed
  Growing --> Records["UpdatesRecord per segment"]
  Sealed --> Records
  Records --> Query["Snapshot filtering and offset lookup"]
```

## 4. Scope and module contracts

### 4.1 Phase 1 behavior

| Concern | Contract |
| --- | --- |
| Targets | Update every live physical row matching the PK, partition scope and row-time rule. |
| Scope | Use one named partition or `ALL_PARTITIONS` when omitted. Partition-key collections reject an explicit partition. Namespace and external collections reject PK updates. |
| Assignments | Each target field appears once. An omitted field keeps its value. `set_null=true` resolves to the field's scalar default if present, otherwise to NULL for a nullable field. Reject `set_null=false` and NULL for a required field without a default. |
| Types | Scalar fields support BOOL, INT8/16/32/64, FLOAT, DOUBLE and VARCHAR. Floating-point literals must be finite and match the field type. A single-level ARRAY of any of these types can only be replaced as a whole. |
| Restricted fields | System fields, PK, partition key, clustering key, function inputs/outputs, TTL fields, StructArray subfields and VARCHAR fields with `enable_match=true`. |
| Excluded types | JSON, VECTOR, TEXT, nested arrays and arrays of vectors or structs. Proxy also rejects every top-level TIMESTAMPTZ, including NULL or default assignments, because a later DDL can select it as the TTL field. |
| Collection state | Allow updates to both loaded and unloaded collections once admission opens. |
| Admission | Public writes stay unavailable until consumers pass acceptance. After rollout the default-off switch controls new writes. |
| Request bounds | Count submitted PKs before routing. Check the combined encoded message size before appending anything. |
| Acknowledgement | After WAL acknowledgement, Proxy reports submitted PKs. Query visibility also requires the relevant apply frontier. |
| Atomicity | Each VChannel commits independently. There is no cross-VChannel transaction. |
| Materialization | Full rewrites fold updates into base storage. |

A rewrite that cannot preserve pending updates must reject the input before publishing its output. External-backfill conflict resolution remains a separate workstream.

### 4.2 Responsibilities

| Module | Input and output | Responsibility |
| --- | --- | --- |
| Proxy / WAL | Request to committed mutation | Validate, route, enforce size limits and check schema and transaction constraints. |
| SN / storage | WAL to L0 files and TransformLog | Preserve DELETE encoding, encode UPDATE separately and publish materialization progress. |
| MixCoord / DataNode (DN) | L0 inputs to segment deltalogs, then base and deltas to a new base | Schedule complete prefixes, publish delivery and apply per-field updates on rewrite. |
| QueryView / TransformLog | History and live input to local segments | Load, catch up, wait for apply and recover failed registrations. |
| Segcore | Base and field versions to query results | Maintain typed tails and sorted parts, correct predicates, look up values and reclaim versions. |

### 4.3 Time and progress

| Name | Meaning |
| --- | --- |
| `row_ts` | Stored row birth time. An update leaves it unchanged. For imported rows, use the later of row time and segment commit time when checking applicability. |
| `mutation_ts` | Effective WAL TimeTick. A transaction uses the CommitTxn TimeTick. |
| `M` | Durable VChannel frontier through which SN has materialized and registered mutations. |
| `M0` | The scheduler's snapshot of persisted `M` for this round. |
| `D` | Logical end of already completed dispatch for the scope under discussion. This notation adds no persisted VChannel cursor. |
| `D1` | Inclusive end of the selected prefix, recorded as `l0_dispatch_through` on the task. `D1 <= M0`. |
| Segment replay cursor | `transform_start_after_timetick` certifies coverage for a particular base and deltalog version. Replay starts strictly after it. |
| `Q_TS` | Query timestamp for selecting visible field versions. |
| `(G, T)` | QueryView's Growing and Transform read requirements, used for planning and apply waits. |

Materialization, persistent segment coverage and online apply are different progress measures. Persisting a cursor does not prove that a particular QN has applied the corresponding operations.

## 5. Module design

### 5.1 Proxy and WAL

#### Request and message

The public [Update RPC](https://github.com/milvus-io/milvus-proto/pull/700) returns `ErrServiceUnimplemented` for either value of the hidden `proxy.pkUpdate.enabled` switch while consumers are under development. The internal handler checks the switch. Disabling new writes must preserve accepted updates for loading, replay and CDC. Section 5.3 describes the separate effect on L0 dispatch.

Check permissions, collection and partition scope, PK type, field eligibility, literal types and value constraints. Require at least one assignment and reject duplicate field IDs. Reject empty or over-limit PK lists before routing. `proxy.pkUpdate.maxPkCount` defaults to 10,000 submitted PKs across all VChannels, including repeats. Nonpositive or invalid configuration falls back to 10,000. Existing transport limits still apply.

Hash PKs to VChannels. Build **one logical UPDATE V2 message per nonempty VChannel**, with that channel's PKs and a copy of all assignments. Apply the collection cipher when configured. Sum `proto.Size(msg.IntoMessageProto())` over these messages and check `quotaAndLimits.limits.maxInsertSize` before the first append. The default is 64 MiB. A value of `-1` disables this aggregate check. The WAL adaptor handles backend-specific physical chunking of the serialized payload, including ciphertext. Chunking adds no logical UPDATEs or extra transaction bodies.

The [UPDATE message type](https://github.com/milvus-io/milvus-proto/pull/706) uses the common WAL envelope. For the request in Section 1, assume all three PKs route to the same VChannel.

```text
Properties
  message_type: UPDATE
  message_version: V2
  vchannel: collection_10_v0
  timetick: assigned by WAL
  txn_context: assigned when this is a transaction body

Header
  collection_id: 10
  schema_version: 7
  partition_id: -1  // ALL_PARTITIONS

Body
  primary_keys: schemapb.IDs { int_id: [100, 200, 300] }
  assignments:
    - field_id: 105
      literal: { scalar_value: { long_data: 18 } }
    - field_id: 106
      literal: { set_null: true }
```

Here `name` is nullable and has no default. Proxy resolves field names to stable IDs and resolves defaults before building the message. All three PKs receive `age=18, name=NULL`.

#### Commit and replay

- SN checks the collection, partition and write schema version before append. A schema mismatch invalidates the stale Proxy schema.
- A standalone message takes its own TimeTick. Transactional messages take the CommitTxn TimeTick. `TxnSession` rejects a transaction containing both DELETE and UPDATE effects before appending CommitTxn, including a delete-bearing Upsert combined with UPDATE.
- PK update performs no preliminary read. As an ordinary write, it waits for earlier partial Upsert compare-and-set (CAS) commits on the same PK before receiving its timestamp. Ordinary writes do not wait for each other. A later partial Upsert waits for the update to publish and validates its read timestamp against intervening commits.
- Each committed channel is independently durable. On success Proxy returns the submitted PK count and maximum acknowledged TimeTick. A lost reply can follow a successful commit. Automatic retries with a fresh timestamp can overwrite a later writer.
- CDC must preserve PKs, assignments, schema identity and effective commit order. Consumers must recognize UPDATE as a payload-bearing message. Replaying the same cell, timestamp and value is idempotent. Conflicting values for the same cell and timestamp are invalid. File order cannot break the tie.

### 5.2 Storage and SN materialization

#### Materialization and failure

One [L0 materialization](wal/l0_materializer.md) task takes a contiguous prefix of the VChannel's pending WAL messages. It converts committed mutations into TransformLog entries. Flush markers bound the prefix and contribute no rows. Only UPDATE needs a historical schema. Resolve it at the effective TimeTick, check the block's schema version and interpret its field IDs against that schema. If the resolver cannot supply the schema, terminate the local materializer, clear its active task and leave the prefix for recovery.

For a fixed collection and VChannel, keep a separate group for each **(partition scope, operation)**. A scope is one positive partition ID or `ALL_PARTITIONS` (`-1`). Alternating DELETE and UPDATE messages can accumulate in their respective groups without forcing a file on each switch.

```mermaid
flowchart TD
  Task["One pending WAL prefix"] --> Group["Accumulate by scope and operation"]
  Group --> Del["DELETE group to existing PK and timestamp writer"]
  Group --> Upd["UPDATE group to typed Parquet writer"]
  Del --> Sync["Run one SyncTask per group in sequence"]
  Upd --> Sync
  Sync -->|All registered| M["Advance in-memory progress and notify RecoveryStorage"]
  Sync -->|Failure| Stop["Stop here and keep the prior frontier"]
```

- Count logical PKs against `MaxRows` and estimated bytes against `MaxBytes`. Keep all rows for one `(scope, operation, TimeTick)` together even when that unit exceeds a limit. An UPDATE group can span schema versions. Accumulate the union of assigned fields by stable ID and sort the IDs when closing the group.
- Each group produces one L0 segment and one delta file. Its `TimestampFrom` and `TimestampTo` are the minimum and maximum TimeTicks in that file. Files for different operations or scopes can overlap in time.
- Run the groups sequentially and stop at the first failure. The whole task is not atomic. Registered files survive a failure and can produce duplicate input on retry. Uploaded objects without registration remain outside the input set and follow existing garbage collection rules.
- Advance in-memory progress only after all required files are registered. RecoveryStorage persists it asynchronously. If dispatch has completed through `D=120`, durable `M=160` and uploaded files extend to 200, the scheduler may certify at most 160.

#### DELETE and UPDATE file formats

**DELETE keeps its existing format.** The writer expands a block of PKs into one `(PK, timestamp)` record per PK. **UPDATE uses a separate columnar Parquet file.** Each physical UPDATE row holds a nonempty PK list and one set of assignments shared by every PK in that list. L0 materialization and DN dispatch use the same rule. The operation determines the writer independently of the admission switch.

| Operation | TransformLog payload | File row | Binlog accounting |
| --- | --- | --- | --- |
| DELETE | Existing `TransformDeleteEntry` | One PK and its timestamp | `EntriesNum` counts deleted PKs. `UpdateKeys` stays zero. |
| UPDATE | `TransformUpdateEntry` | One update block with potentially many PKs | `EntriesNum` counts physical rows. `UpdateKeys` sums the lengths of the PK lists. |

These counts include repeated PK occurrences. L0 backlog accounting includes both operations. Only DELETE contributes to the delete count and delete ratio.

The UPDATE writer passes `delta_format_version=1` through Arrow schema metadata to the packed writer, which stores it in the Parquet footer. Each column carries `PARQUET:field_id`. The caller supplies collection, VChannel and partition scope. The schema describes the physical PK type and assigned columns. The file needs no operation column, transaction ordinal, separate field list or single schema version.

```text
UPDATE RecordBatch
  primary_keys  (ID 0)    non-null List<non-null Int64 or Utf8>
  mutation_ts   (ID 1)    non-null Int64
  field_105     (age)     nullable Struct<value: nullable Int64>
  field_106     (name)    nullable Struct<value: nullable Utf8>
```

Preserve integer widths. The UPDATE codec represents TIMESTAMPTZ as Int64 in the existing units, even though admission excludes it. ARRAY uses Arrow List with the declared element type and element nullability. The base writer retains its existing ARRAY encoding when compaction rewrites rows.

[Arrow Struct validity](https://arrow.apache.org/docs/format/Columnar.html#struct-layout) gives the parent and child separate validity bits. Milvus assigns the following meaning to each combination.

```mermaid
flowchart LR
  A["Nullable assignment Struct"] --> P{"Parent valid?"}
  P -->|No| N["No-op: no assignment"]
  P -->|Yes| V{"Child value valid?"}
  V -->|No| Z["SET NULL"]
  V -->|Yes| S["SET typed value"]
```

| TimeTick | PKs | `field_105` (age) | `field_106` (name) |
| --- | --- | --- | --- |
| 100 | `[1, 2]` | `{value: 21}` | Absent |
| 110 | `[3, 4]` | Absent | `{value: "Alice"}` |
| 120 | `[5, 6]` | `{value: NULL}` | `{value: "Bob"}` |

For these nullable scalar fields, [Parquet definition levels](https://parquet.apache.org/docs/file-format/nestedencoding/) 0, 1 and 2 encode absent, SET NULL and a typed value. The age leaf has levels `[2, 0, 1]` and stores only `21`. The name leaf has levels `[0, 2, 2]` and stores `"Alice"` and `"Bob"`. Empty strings and empty arrays are values. A column absent from the whole file has no assignments.

This UPDATE file has three rows, six updated PKs and range `[100,120]`. A DELETE at 130 for PKs 7 and 8 goes into a separate DELETE file with two rows and range `[130,130]`. No assignment columns are allocated for the deleted PKs.

#### File discovery and schema evolution

For explicit binlogs, `UpdateKeys > 0` identifies UPDATE files. A V3 manifest reader inspects each file's footer. A missing version marker selects the existing DELETE reader. A present marker requires a supported UPDATE version and valid column layout. Continue reading existing L0, V1/V2 and V3 DELETE files without rewriting them.

Suppose a writer updates age (105) under schema V7. Schema V8 adds URL (107), and a later request sets it. One UPDATE file can contain both columns. SN validates each block against its historical schema. The compaction decoder uses the task schema and the stored field IDs.

- Decode known fields after checking the stored layout against their types.
- For a missing ID at or below a valid `max_field_id` allocation watermark, skip the dropped field and keep other assignments in the same row.
- If the ID exceeds that watermark or the watermark is unavailable, fail with schema-not-ready. A task still on V7 with `max_field_id=106` must not silently discard field 107.

#### Field projection and load memory

For an age-only load, the logical projection needs `primary_keys`, `mutation_ts` and `field_105`. Apply age 21 at 100, skip the absent age at 110 and apply NULL at 120. Process the separate DELETE file once for the segment. Apply the same field selection to persisted and live UPDATEs.

The current decoder validates full stored batches. Filtering assignments after decoding does not demonstrate physical column pruning. Even a sparse file can occupy substantial Arrow memory because fixed-width columns retain slots for absent values and strings retain offsets. Release consumed batches, retain only owned assignments and account for rows accumulated across batches for replay. Measure peak load memory including reader concurrency and sorting.

#### FFI evidence and limits

The following prototype used **three common columns**. The UPDATE layout above has two. These measurements show the cost of sparse Struct columns on the prototype. They do not establish current file sizes, QN projection behavior or a production memory bound.

Local tests on 2026-11-19 round-tripped all three states. Age-only scans and chunk reads succeeded even with deliberately corrupted name payload pages. This does not establish zero physical read-ahead of adjacent bytes.

| Dataset | Complete Parquet file |
| --- | --- |
| 1,000 mutations, age and name, two PKs per mutation | 18,354 B (17.924 KiB) |
| 10,000 mutations, 10 INT64 and 10 VARCHAR update fields, two PKs per mutation | 218,712 B (213.586 KiB) |

Both tests used ZSTD level 3 and dictionary encoding. The wide case assigned one field in half the mutations and two in the other half. VARCHAR values were 32 B. Of 200,000 field positions, 185,000 were no-op, 3,000 SET NULL and 12,000 SET value. There were 20 update fields plus three common columns.

| Wide-case projection | Returned Arrow buffers | Median peak RSS increment, three runs |
| --- | --- | --- |
| All update fields and common columns | 1,734,544 B (1.654 MiB) | 12.094 MiB |
| One INT64 field and common columns | 375,004 B (0.358 MiB) | 4.547 MiB |
| One VARCHAR field and common columns | 354,208 B (0.338 MiB) | 9.344 MiB |

Effective uncompressed payload was 490,000 B, counting shared assignments once and excluding format overhead. The file was 44.64% of that payload. Full Arrow buffers were 7.93 times file size. No-op Int64 slots and Utf8 offsets alone occupied 1,110,000 B (1.059 MiB), excluding validity. The buffers contribute to temporary load overhead. Measure UpdatesRecord residency separately.

Measurements used fresh local macOS processes, one reader with parallelism 1, and both row groups (6,143 and 3,857 rows) explicitly requested through the chunk-reader API. That API did not enforce the scan reader's 32 MiB budget. RSS includes initialization, decompression and allocator effects. The test was `test_nullable_struct_delta_ffi.py`, using local storage build `e6e1ab0817ab85a140f37ba7c920a5e6ebba0d71`. It did not measure a running QN, S3, UpdatesRecord residency or a hard memory cap. The run used the original prototype dependency. The [source design](https://zilliverse.feishu.cn/docx/O6vTdq9jcocv6mxI70ecWF2cn4f) records these results.

#### Compatibility

Upgrading writers leaves existing DELETE consumers compatible with newly written DELETE files. Enable UPDATE admission only after every downstream consumer can process the separate UPDATE payload and file format. Once a cluster has accepted UPDATEs, it needs compatible readers even after new writes are disabled.

### 5.3 MixCoord and DN

#### L0 scheduling and publication

With PK update enabled, MixCoord schedules the **oldest complete prefix** of each scheduling scope. The task covers `(D, D1]` with `D1 <= M0`. It can leave later inputs for another task without skipping an earlier applicable mutation.

1. Capture persisted `M0` for the VChannel, then reread live L0 segments. Exclude inputs wholly beyond the frontier. An unresolved import, an invalid or straddling range, an unflushed input or an existing reservation blocks the affected scope.
2. Schedule partitions independently when all inputs are partition-specific. If an applicable `ALL_PARTITIONS` input exists, combine the collection's scopes on this VChannel into one ordered sequence. A blocked partition then blocks that sequence.
3. Sort by effective start time. Keep overlapping closed intervals together, including equal endpoints and transitive overlaps. The size and file-count limits can cut only between disjoint groups. Even an oversized first group stays whole.
4. If the task takes all eligible inputs, set `D1=M0`. Otherwise set `D1` to the end of the last selected group. An automatic trigger selects one prefix per eligible scope. A manual trigger can queue consecutive prefixes from the same snapshot.

```mermaid
flowchart TD
  M["Capture durable M0 and reread live L0 inputs"] --> All{"Applicable ALL_PARTITIONS input?"}
  All -->|Yes| Combined["One ordered sequence across scopes"]
  All -->|No| Separate["One ordered sequence per partition"]
  Combined --> Cut["Take a prefix ending between disjoint time ranges"]
  Separate --> Cut
  Cut --> Plan["Persist input IDs and dispatch boundary D1"]
  Plan --> Targets["Select uncovered targets for this attempt"]
  Targets --> Publish["Persist file references and certify coverage"]
  Publish --> Retire["Retire inputs after all applicable targets complete"]
```

For example, a manual trigger sees `D=90` and `M0=200`. If the size limit excludes the third file, the first two must still travel together because both include 130.

| Input scope | Effective time range | Task |
| --- | --- | --- |
| P1 | `[100,130]` | First prefix through 160 |
| `ALL_PARTITIONS` | `[130,160]` | First prefix through 160 |
| P2 | `[180,190]` | Next prefix through 200 |
| P1 | `[220,230]` | Outside this round |

The first prefix covers eligible targets in a third partition P3 even if P3 has no private file. The second contains only P2 input, so only P2 needs worker results. A shared scheduling scope can therefore produce several tasks.

**Execution and recovery.** Persist input segment IDs and `l0_dispatch_through`. At dispatch, recheck the mode and reject plans with a hole before the boundary. Recompute eligible published targets for each attempt and skip targets whose replay cursor already covers the prefix. Keep channel-level exclusion with Mix compaction.

DN filters by partition scope, then by the target's PK Bloom filter. For UPDATE, keep the candidate PK subset, effective timestamp and shared assignments. Write DELETE and UPDATE to separate target files with their own time ranges and counts. The filter can produce false positives. Check the exact PK and row lifetime when applying a mutation.

Check the returned coverage against current targets. A zero-hit target still needs a completion result but no empty file. Bound progress by any unselected live input applicable to the target. Never infer coverage from an unknown cursor or move a cursor backward.

Publish deltalog references or the manifest together with the segment replay cursor. When a catalog update exceeds the transaction limit, persist the deltalogs first, update target records next and retire inputs last. All applicable targets must be covered before retiring shared inputs.

**Switch disabled.** Channels without pending UPDATE L0s use existing DELETE scheduling. Pending UPDATE L0s defer dispatch for the entire affected channel, including DELETEs. Queued or recovered tasks whose mode changed must be replanned. SN can still materialize committed entries and readers must still replay them. Disabling admission does not drain the dispatch backlog.

#### Mix execution and output

DN builds a temporary lookup map **per input segment**. For each PK and field ID it retains the literal with the greatest effective update timestamp, independent of file order. An identical repeat at the retained timestamp is harmless. A different literal at that timestamp is an integrity error. The map holds only the latest assignment for each field because Mix rewrites a base at a completed prefix. Historical queries require the separate versioned store in Section 5.5.

```mermaid
flowchart LR
  Updates["UPDATE deltalogs"] --> Map["PK to field ID to latest timestamp and literal"]
  Rows["Input base rows"] --> Filter["Existing DELETE and TTL checks"]
  Deletes["DELETE deltalogs"] --> Filter
  Filter --> Apply["Apply eligible fields to each surviving row"]
  Map --> Apply
  Apply --> Merge["Merge or sort rewritten rows"]
```

Use `max(row_ts, segment_commit_ts) < mutation_ts` for each physical row, including repeated PKs. An imported row with raw time 80 and commit time 120 ignores updates at 100 and 120. An assignment at 130 applies if the row survives. Rebuild affected columns, preserve the original row timestamp and use the ordinary base encoding. MergeSplit, MergeSort, sort compaction and full schema rewrites must preserve these rules.

**Why the prefix must be complete.** A row born at 50 receives `age=21` at 100 and `age=35` at 160. If Mix folds 160 first, the base stores 35 and row time 50. A late assignment at 100 still passes the birth check and can overwrite 35. The base has no per-field update timestamp to reject it. Complete delivery before rewrite prevents this inversion.

Inputs may have different replay cursors. The output inherits their minimum, a conservative guarantee of common coverage. Individual rows can already reflect later updates. No global cursor alignment pass is needed. Keep file count and memory size as scheduling signals and exclude UPDATEs from the delete ratio.

### 5.4 QueryView and TransformLog

[TransformLog](wal/transform_log.md) carries a complete entry at its effective TimeTick. The payload selects either the existing DELETE blocks or UPDATE blocks. An UPDATE block carries partition scope, schema version and the shared message body. WALSummary persists these entries for catchup. The L0 materializer consumes the committed WAL independently.

- **Sealed.** Load the matching base and its explicit deltalogs or manifest. Restore deletes and replay owned UPDATE rows in timestamp order. A delete watermark cannot suppress an UPDATE. Register the segment with the QN TransformLogBuffer at its replay cursor for catchup and live delivery. Filter by scope and local PK Bloom filter before exact segment checks.
- **Growing.** Restore inserts and replay TransformLog through `BaseTransformTimeTick`, then consume live WAL events. Both paths must feed the same physical update store. Connecting UPDATE to both SN paths remains a rollout requirement.
- **Readiness.** Publish a readable frontier only after applying a complete entry. A failed registration cannot serve queries. Rebuild a failed generation, wake its waiters and keep any late failure callback bound to its original generation.

The [DataView cursor contract](https://github.com/milvus-io/milvus/blob/34b362800c60d70f29d7af1e8ea490108ecfb3df/docs/design-docs/design_docs/qviews/transform_start_after_timetick.md) sets the shard's shared subscription start to `min(W, A)`. Here `W` is the WAL publication frontier and `A` represents coverage of the selected bases. Each segment still replays only after its own version-bound cursor.

QueryView apply waits and field visibility at `Q_TS` serve different purposes. Load sealed deltalogs from the segment's data version. Independent L0 files, `M` and `D` cannot establish a QN's applied frontier or its safe history retention boundary.

Apply the same loaded-field projection to persisted and live assignments. A store loading only age must accept the age part of a joint age/name update. When the load scope expands, build a new store and replay from its own cursor before publishing readiness.

Publish a coherent pair of minimum readable timestamps `(G_min, T_min)` with each frozen shard DataView and its QueryViews, including an empty shard or a Growing-to-Sealed handoff. If the candidate changes before publication, obtain fresh coverage. Check fixed read requirements against the two floors independently, before pruning or returning an empty result. An iterator's timestamp must meet both floors. Keep an already-issued exact-version request on its retained View. Filtering, streaming, retries and deferred output use the successful attempt's snapshot.

SN global segment pruning must account for updates. If an old scalar range excludes an updated value, it cannot rule out a match. Bypass pruning for mutable fields until safe statistics are available.

### 5.5 Segcore query structures

#### Per-field tails and immutable sorted parts

One `UpdatesRecord` owns updates for a physical segment. Apply resolves the PKs to applicable row offsets and publishes the affected fields together. Each field stores only changed cells. A cell carries the offset, timestamp, NULL state and typed value. Strings and arrays have shared ownership. Unchanged values stay in the native base.

Append cells to a typed tail. When a tail fills (default 500,000 cells per field), freeze it and build an immutable part asynchronously. Keep the frozen tail readable until the part is ready. A failed build leaves that tail available for reads and retry. Publishing a part replaces only its source tail.

Each part sorts cells by `(offset, timestamp)`. This order supports binary search by offset and snapshot time. A sparse offset set or bitmap records the part's coverage. INT64 parts also order local record IDs by the latest value per offset in that part for range evaluation. Coverage alone cannot determine which version a historical read should see.

```text
Native age values        r10=18, r20=25, r30=18
Sorted part (abridged)   (r10, 100, 20), (r20, 120, 40)
Part coverage            {r10, r20}
Raw tail                 (r10, 160, 18)
```

At `Q_TS=110`, r20 still reads 25 even though the part covers r20. At 140, r10 reads 20 and `age=18` matches only r30. At 170, the tail supplies 18 for r10 and both r10 and r30 match. Existing row MVCC still controls row existence.

#### Expression evaluation and output lookup

Use the same query timestamp, physical segment and applied generation for filtering and output. For each offset, select the greatest update timestamp at or before `Q_TS`. A visible NULL overrides the base. Only absence of a visible assignment permits base fallback.

| Access path | Version selection |
| --- | --- |
| Single offset | For ordered input, check tails newest first, then parts newest first. Skip impossible parts by timestamp and coverage. Binary-search the remaining part for the last visible cell. With late input, compare candidates across sources. |
| Batch lookup | Track requested offsets in request-local state while scanning tails, probe parts and emit patches in request order, preserving duplicate offsets. |
| General predicate | Sort raw cells by offset and timestamp and merge with the ordered part streams to select visible versions. |
| Indexed INT64 range | For ordered input, correct the native bitmap with fully visible parts in chronological order, then a part crossing `Q_TS` and finally visible tail cells. Use general visibility selection for out-of-order input. |
| Raw scan | Overlay visible changes on request-private native batches before evaluating the predicate. Preserve shared base buffers. |

Let `I` be native index hits, `U_Q` the offsets with a visible update to the field and `H_Q` the matches among those selected values. The result is **`(I - U_Q) union H_Q`**. Correct validity as well as matches. For a fully visible INT64 part, clear previous results on covered offsets and apply the part's latest values using the value index. For a part crossing the snapshot, examine its history so future-only offsets keep their prior results. The implementation can produce this exact result without storing a separate bitmap per timestamp.

Projection, GroupBy, sorting, aggregation, rerank and deferred output must use the same snapshot as filtering. Preserve SQL NULL semantics and the lifetime of variable-length results. An empty base index result, stale min/max statistics or an all-null base cannot rule out updated matches. Bypass shared expression caches unless keys and invalidation cover the snapshot and update generation.

#### Version lifetime and GC

The Go `GCUpdates(ctx, safeTS)` bridge passes a cutoff through the C ABI to `SegmentInterface::GCUpdates` and `UpdatesRecord::GC`. Native GC retains each offset's last version at or before the cutoff and every newer version. It builds replacement field logs and swaps them under the store lock. For the example above, a safe cutoff of 170 can discard r10's value at 100. It must keep r20's value at 120 and r10's value at 160.

**Runtime GC requires a safe admission boundary.** Derive the Growing and Transform cutoffs `R_G` and `R_T` from protected reads, pending and retained Views and the complete applied prefix. A latest progress timestamp alone is unsafe even with no active readers. A future request could still bind an older View.

Bind View floors to their physical stores before readiness. Reserve a monotonic cutoff under the owner's lock and reject or rebuild an older binding that arrives later. Pin the segment while native GC runs outside that lock. Preserve the admission floor on failure and retain history for delayed loads and reconnects. Keep automatic reclamation disabled until the runtime proves these guarantees.

## 6. Delivery and validation

Review the implementation, additional state and failure tests for each stage against this design. The following checks are required for acceptance.

| Implementation | Required verification |
| --- | --- |
| [Proxy and WAL #55847](https://github.com/milvus-io/milvus/pull/55847) | Verify the public stub and internal switch separately. Exercise loaded and unloaded collections, restrictions, default and NULL handling, submitted PK count and combined encoded bytes. Verify FLOAT and DOUBLE precision through WAL encoding and reject mismatched literals, NaN and infinities. Check one logical message per nonempty channel, physical chunking, schema mismatch, mixed DELETE/UPDATE rejection and concurrent partial Upsert. |
| [SN materialization and TransformLog #55900](https://github.com/milvus-io/milvus/pull/55900) | Read new DELETE output with existing readers. Check alternating operations, schema changes, missing UPDATE schema, file ranges and counts. Inject write and registration failures. Durable progress must never pass unfinished work. |
| [L0 dispatch #56376](https://github.com/milvus-io/milvus/pull/56376) | Test equal endpoints, oversized overlap groups, partition and shared inputs, zero hits, holes, disabled scheduling and inputs beyond `M0`. Lose a worker result after partial catalog publication, restart and verify target coverage before retirement. |
| [Mix and other rewrites #56956](https://github.com/milvus-io/milvus/pull/56956) | Compare rewritten output plus replay with independent replay. Vary file order, segment cursors, repeated PKs, import commit times, TTL, equal timestamps, dropped fields and stale task schemas. Check both explicit binlogs and V3 manifests. |
| [Segcore and sealed reads #56948](https://github.com/milvus-io/milvus/pull/56948) | Compare indexed, raw and offset reads at the same snapshot. Include multiple parts, a pending or failed build, late input, future-only changes, NULL transitions, duplicate offsets, an overlapping live tail and GC with a pinned reader. |

### Integration and rollout

Before enabling public writes, verify the combined implementation against these cases.

- Connect the sealed loader to the shared UPDATE decoder and manifest reader. Load explicit binlogs and parent and child manifests. Load only age, update age and name together on disk and live, then expand the load scope and verify both fields.
- Connect Growing history replay and live WAL delivery. Check a Strong read during the Growing-to-Sealed handoff with a committed update still waiting for apply. Exercise failed registration, retries, streaming, requery, deferred output, pruning and historical reads across GC.
- Verify CDC replay on a replica, compaction followed by reload, restart after disabling admission and resumption of deferred L0 dispatch. Check that deletes remain readable throughout an upgrade.
- Measure file size, decoded Arrow memory and peak loader memory separately for a sparse file with 30 fields and 30 updates, each assigning one different field. Repeat across multiple batches and with partial field loads.

### Query benchmark

Run `Segment::Retrieve` on one request thread with empty output fields and a limit of 1000. Use ClickBench `BinaryRange(ClientIP) AND Term(URL IN ...)` with 100 deterministic parameter sets, 1% and 5% dispersed updates and a separate repeated-update case. Compare the same base and indexes with a final-value mirror. After warmup, time at least 1000 queries with expression caching disabled. Verify execution counters and report latency, tail cells scanned, parts visited, indexed candidates and resident memory separately from load and apply costs. Measure offset lookup with projected INT64/VARCHAR fields separately.

The [sealed-segment prototype](https://github.com/milvus-io/milvus/pull/55699) measured INT64/VARCHAR expression correction and timestamp-bound lookup using a TS-vector and Offset Dictionary. Repeat the measurements on sorted parts and raw tails before drawing conclusions about the current design.
