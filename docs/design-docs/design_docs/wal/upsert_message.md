# Unified Insert and Upsert WAL format

## Motivation and scope

The write-ahead log (WAL) uses Insert V2 for ordinary Insert and Upsert for Upsert and partial update. The message types have distinct headers and bodies, with a shared nested InsertRows encoding. Ordinary Insert carries rows without delete effects. Upsert and partial update carry prepared rows and the producer's explicit delete effects. Consumers do not consult a local primary key (PK) index to infer replacements. This format does not enable PRIMARY_KEY indexes or implement their decision algorithm.

An autocommit write is one logical WAL record with one MessageID and one final visibility TimeTick. Its rows and delete effects use that TimeTick. Backend chunking preserves this logical identity. Routing creates one logical message per nonempty VChannel group. A single local compare-and-swap (CAS) Upsert also uses autocommit; see [CAS autocommit Upsert](partial_update_autocommit.md). There is no cross-VChannel atomicity.

Logical WAL identity and visibility do not imply an in-memory transaction around native execution. Consumers apply rows and deletes through their existing execution paths. There is no rollback of partially completed native mutations. An execution failure stops progress rather than publishing completion for the failed operation.

Historical Insert and Delete records remain readable. Independent Delete messages remain supported. Public API semantics, including batch duplicate behavior, remain unchanged by the format name.

## Breaking change in 3.1: namespace writes are unsupported

> **Upgrade impact:** namespace-scoped writes were exposed by the released 3.0
> SDKs. This change intentionally stops accepting namespace-bearing Insert,
> Upsert and partial-update requests in 3.1. Writes to namespace-enabled
> collections are also rejected when the request omits namespace.

Proxy returns an invalid-parameter error before sending any WAL messages.
Upsert validates namespace support immediately after resolving the write schema,
before conditional row selection, including when every row would be skipped. The
new Insert V2/Upsert producer has no namespace representation or legacy-format
fallback. Applications using namespace writes cannot continue those writes
with this 3.1 format. This is a behavior change, not an unimplemented SDK option.
The [Go SDK client/v3.0.0 release notes](https://github.com/milvus-io/milvus/releases/tag/client/v3.0.0)
explicitly listed namespace-scoped operations.

Historical namespace-bearing Insert records remain readable. This restriction
does not remove namespace selection from reads over existing data or change
standalone Delete's existing namespace routing. E2E tests assert namespace write
rejection; ordinary function-chain coverage uses collections without namespace.

## Wire contract

The outer properties carry VChannel, TimeTick, transaction context, and the optional idempotency key. Insert V2 uses `InsertMessageHeaderV2`; Upsert keeps `UpsertMessageHeader`. Both carry fields 1 through 3 below. Only the Upsert header has field 4:

| Field number | Field | Meaning |
| --- | --- | --- |
| 1 | `collection_id` | Collection owning all rows and effects |
| 2 | `partitions` | Insert partition table with counts, binary sizes, and receiving-cluster segment assignments |
| 3 | `schema_version` | Present schema version, including explicit zero |
| 4 | `delete_rows` | Sum of explicit delete key counts |

Each `PartitionSegmentAssignment` contains `partition_id` (1), `rows` (2), `binary_size` (3), and `segment_assignment` (4). Partition IDs are positive and unique. Each entry has a positive row count. Segment IDs describe physical placement within the receiving cluster.

The body types remain distinct:

```proto
message InsertMessageBody {
    InsertRows rows = 1;
}
message UpsertMessageBody {
    InsertRows rows = 1;
    repeated UpsertDeleteEffect delete_effects = 2;
    PartialUpdateCAS partial_update_cas = 3;
}
```

`InsertRows` is shared:

| Field number | Field | Meaning |
| --- | --- | --- |
| 1 | `primary_keys` | Resolved Int64 or VarChar PKs in logical row order |
| 2 / 5 | `row_ids` / `delta_row_ids` | Internal row identifier for each inserted row |
| 3 | `partition_indexes` | Index into the header partition table for each row |
| 4 | `columns` | Ordinary columns and materialized function outputs |
| 7 | `request_row_mapping` | Original request offsets for retry results |

Insert V2 has no delete effects or header result. Its body directly owns one nested `InsertRows`. Upsert combines the same rows with optional explicit effects and CAS proof. Historical Insert V1 keeps its original header and `InsertRequest` body, including its optional header result. The nested Upsert layout replaces the unpublished flat draft; there is no flat-draft compatibility adapter.

Internal RowIDs use an `InsertRows` oneof: explicit `schema.LongArray row_ids` (field 2), or `DeltaEncodedRowIDs delta_row_ids` (field 5). The latter contains the first RowID (`base`, field 1) and packed signed ZigZag differences (`deltas`, field 2), preserving order including zero or negative differences. The encoder selects delta encoding only when the complete field is smaller and subtraction cannot overflow int64. Readers reject reconstruction overflow. Full-body and projection readers expose explicit logical values, and materialization reselects the wire encoding. Immutable readers share referenced PK values. Mutable Body readers detach delete-key containers so editing inserted keys cannot silently alter an independent delete effect; immutable string values remain shared. This replaces the unpublished draft representation without an adapter; historical formal Insert/Delete formats are unchanged.

PK, RowID, and Timestamp are not repeated in `columns`. The final message TimeTick supplies inserted-row and delete timestamps. A transaction uses Commit's final TimeTick. The body does not embed an InsertRequest or DeleteRequest and stores no duplicate retry result.

With one partition, omit `partition_indexes`: every row uses table entry zero. With multiple partitions, provide one valid index for each logical row. Index frequencies must match header counts. For example:

```text
primary_keys:        [101, 102, 103]
row_ids:             [9001, 9002, 9003]
partition table:     [partition 10: rows 2, partition 20: rows 1]
partition_indexes:   [0, 1, 0]
request row offsets: [4, 0, 7]
```

Partition 10 receives logical rows 0 and 2, with keys 101 and 103. Partition 20 receives logical row 1, with key 102. The offsets refer to positions 4, 0, and 7 in the original request, not positions within this message. Every column uses the same logical selection.

Each `UpsertDeleteEffect` has exactly one scope: `all_partitions` (field 1) or a positive `partition_id` (field 2). Its key source is either nonempty `primary_keys` (field 3), matching the collection's PK type, or an explicit `all_inserted_keys` marker (field 4). The marker references the complete ordered inserted PK sequence, preserving duplicate occurrences; readers never infer delete keys from an absent source. Producers use the marker only for identical sequences. Independent keys retain their explicit representation. All-partitions scope covers only this collection's partitions within the message's VChannel. A targeted partition need not receive inserted rows. Delete keys need not equal or be a subset of inserted keys. For example, the message above can independently delete key 99 from partition 30. `delete_rows` counts all resolved key occurrences.

Deletes affect only versions strictly earlier than the final visibility TimeTick. They cannot delete this message's newly inserted rows. An absent older version is a no-op. Repeated PKs within a message or across transaction bodies retain existing equal-TimeTick semantics. The format does not promise last-write-wins among those rows.

AutoID values must be resolved before packing. Namespace requests and namespace-enabled collections are unsupported by this format. Proxy rejects them before producing Upsert records, and StreamingNode rejects namespace collection schemas for local and replicated appends. There is no legacy producer fallback in 3.1. Historical namespace-bearing Insert records remain readable; independent Delete retains its existing routing semantics.

Producers validate ordinary column values. Shard admission validates collection ownership, schema version, placement, counts, PK types, column identities, delete scopes, mapping, and CAS shape. A schema-version mismatch precedes schema-dependent content checks. CAS proof presence must match the existing outer CAS marker.

## Producer and append flow

Proxy resolves API behavior, AutoID, partition placement, function preparation, and delete effects before encoding. Existing AutoID rows retain their PK and corresponding delete effects. Missing rows receive allocated keys without an old-version delete effect. Ordinary Insert supplies no deletes.

Proxy routes by the final PK to business VChannels. A specified partition supplies one target, while partition-key routing can select several targets within a message. Packing creates one logical message per nonempty VChannel group, not per partition or backend record size. Original row offsets survive VChannel routing. The current Proxy packer groups delete occurrences by their preserved PK's VChannel and keeps the original delete order within each logical message. This packing policy does not narrow the wire contract's independent scopes and key sets.

Producers construct ordinary, persisted, replicable messages on the collection business VChannel. This is an internal producer contract, not an Upsert-specific flags validation requirement at each interceptor. Generic builder and replication property handling remains unchanged. The shard dispatcher keeps the existing CChannel skip rule and PChannel-level exception.

There is no producer format switch in 3.1. StreamingNode accepts supported Insert V1, Insert V2 and Upsert records. TimeTick and transaction handling retain their existing position in the interceptor chain. Partial-update locking covers the union of inserted keys and explicit delete keys. CAS uses the existing proof, conflict, retry, and version-tracking paths.

The shard handler checks schema compatibility and ownership, prepares function materialization when enabled, and assigns all insert targets as a batch. Every partition must be ready. Per-partition selection checks fencing, TimeTick, Growing state, and capacity. No rows or bytes are charged until all candidates are available. Ack references precede batch accounting, including capacity-triggered sealing. Failed accounting releases those references. Transaction cleanup retains its existing segment-reference lifecycle.

Proxy packs row identities, partition routing and row counts, leaving `binary_size` unset. The receiving StreamingNode computes authoritative logical sizes after function materialization and overwrites header sizes before segment allocation, including for CDC writes. A single-partition write without changed function outputs uses projected canonical column framing plus logical PK and RowID sizes, without decoding ordinary column values or allocating sizing-only timestamp/row-selection arrays. Sparse-vector dimensions and nullable validity-mask locations are normalized during selected-row encoding, so sparse and nullable columns retain the decoded sizing path, as do multi-partition writes and changed function outputs. Column framing is checked without materializing values; projection consumers still defer column errors until admission/execution.

Within one admission attempt, any function adapter reads, column writeback, and decoded partition sizing reuse one decoded body. The attempt owns this value; it is not a mutable-message body cache and is discarded on return or redo. Materialization updates that body and re-encodes only when outputs change. Projection data remains separate and does not retain column values.

Each partition's `binary_size` describes its own selected rows, including PK and explicit logical RowID representation; choosing a compact wire encoding does not reduce this accounting. It excludes delete effects and the outer envelope. A later target requiring redo cannot leave a charged successful prefix. The receiving StreamingNode writes local segment assignments into the header before backend append.

## Transaction and retry

A single local CAS Upsert uses one autocommit append. Its exclusive row locks
cover validation, append and version publication. An ambiguous producer response
stops resend and reports an unknown write outcome; see
[CAS autocommit Upsert](partial_update_autocommit.md). Multi-message groups
retain the transaction protocol below, and StreamingNode retains legacy CAS
Insert transaction admission for 3.0 upgrade compatibility:

1. Wait for Begin to succeed.
2. Send bodies and wait for every body to succeed.
3. Send Commit.

Within a transaction, an Upsert is one successful logical body regardless of its partition count, effects, or backend chunks. The producer guarantees that Begin, bodies, and Commit use the same VChannel. TimeTick relies on this contract without an Upsert-specific membership check. Collection ownership and body identity are checked during shard admission. Commit does not retain and revalidate complete Begin/body messages.

A nonzero `body_cnt` must equal successful logical body appends. Zero keeps the existing compatibility behavior for all message types, including Upsert. A new empty transaction is still rejected. Sessions retain counts, state, in-flight admission, and a lightweight effects classification. Upsert without deletes is insert-only. Upsert with explicit deletes requires Transform consumption. Recovery rebuilds the same counts and classification from durable bodies.

Commit freezes admission and uses the existing wait for in-flight bodies. This does not extend the producer contract to sending Commit before body results. Rollback, expiry, rejection, cleanup callbacks, and lease behavior remain unchanged. Cancellation or fencing can leave a Commit outcome uncertain until recovery determines durable state.

`BuildInsertOrUpsertResult` combines the original stored PKs with `rows.request_row_mapping.row_offsets`. First append, transaction result buffering, Summary, and keyed retries share this path. Keyed writes require complete mapping and valid results. A keyed Commit cannot cache or return a partial merge. Missing buffered results return TransactionExpired so the existing producer can rebuild the transaction.

A duplicate returns the original AppendResult, including original MessageID, TimeTick, and available result IDs. It must not substitute newly allocated IDs from a retry request. Summary and WAL recovery reconstruct results from the original records. Retry suppression retains the existing bounded window and unknown-outcome behavior. Keyless re-appends remain separate writes. This format does not add unconditional exactly-once delivery.

### Backend ACK-loss recovery boundary

The normal keyed retry/reopen path preserves the original AppendResult. An
additional failure combination remains: a backend may durably append Commit,
lose its ACK, then persist the same TimeTick again under a later MessageID.
The successful live append returns the later ID, while recovery's existing
physical TimeTick deduplication can retain the earlier durable Commit ID.
Consequently, identical WAL MessageID recovery is not guaranteed for this
ACK-loss combination. This was also reproduced with legacy Insert V1 bodies;
it is not specific to the new row encoding. It does not establish a change to
row visibility or result PKs, and those outcomes require their own checks.

## Consumption, persistence and recovery

Native consumers obtain an `InsertRowsReader` through `AsInsertRowsReader`. It reads selected rows into the existing storage InsertRequest representation. Partition selections are computed once and shared by all columns and receiving segments. A single partition uses an implicit all-row selection, without an array of row numbers. All-row readers own execution metadata while borrowing immutable column values and RowIDs. Multi-partition selections preserve interleaving and use one exactly sized backing array divided into partition-local slices; they do not reorder the wire rows. Consumers restore the standalone PK column and supply system fields at the execution boundary. Nullable compact vectors use logical-to-physical positions. StructArray, VectorArray, and function outputs follow existing FieldData conversion rules.

`DeleteRequests` exposes only explicit effects at final visibility time. Summary builds owned transform blocks directly from validated effects, without execution requests or per-row timestamps. L0 byte accounting borrows the same validated effects and stores each handle's charge at admission; scheduling does not decode it again. Admission failure poisons and releases queued L0 clones and propagates to recovery without advancing the checkpoint. An earlier active batch retains its task ownership until completion. Native growing execution, L1 persistence, L0 materialization, Summary, and local flush replay use the same logical format. Transaction assembly supplies Commit visibility before these consumers apply the bodies.

Growing and Transform progress are independent. A row-only autocommit Upsert and an insert-only transaction require no new Transform work. Delete effects and explicit barriers retain their Transform semantics. Write-side QueryMVCC, TransformLog classification, and runtime publication use the same distinction.

Live growing Delete execution borrows read-only PKs and partition scopes through
`RangeDeleteEffects`, validates each body's complete effects before applying
them, and creates execution timestamps once per effect using the outer message's
TimeTick (Commit for transactions). It does not clone DeleteRequest bodies or
build temporary request timestamps. Transaction bodies remain applied in order;
an apply error stops subsequent effects and bodies without rollback.

L1 and L0 persistence can finish at different times. Completion and checkpoint publication must account for both required effects. Recovery compares each side's snapshot independently: a completed L1 must not suppress missing L0 work, and a completed L0 must not suppress missing L1 work. Replay uses the durable assignments of the receiving cluster and the final transaction visibility.

There is no whole-unit predecode or native rollback. Body decoding, decryption, materialization, conversion, and native apply errors propagate through the actual execution path. Live native apply failure stops with the existing panic before applied-frontier publication. Other consumer paths retain their error and completion handling. A later message cannot conceal a failed operation by advancing its completion or visibility frontier.

## Encoding and projections

The borrowed Proxy view encoder writes selected columns directly into the final payload without constructing copied destination columns. Insert and Upsert encoders reuse the same `InsertRows` codec. Each body adds its own nested protobuf framing. No temporary encoded row buffer is required solely for nesting.

Proxy no longer splits a VChannel batch to fit a physical backend record. The existing materialized Insert/Delete request limits and transport limits remain. SN chunks the final encoded, possibly encrypted payload when its backend has a configured chunk budget. Backend chunking does not decode rows or create extra transaction bodies. Keyed and CAS writes use the same physical mechanism within existing logical-request limits. Fewer logical records do not establish a throughput gain without measurement.

Standalone Delete is split into logical messages within each VChannel when needed to satisfy `quotaAndLimits.limits.maxDeleteSize`. The limit applies to each materialized DeleteRequest, including PKs, timestamps, row count and fixed protobuf fields, before encryption and WAL properties. Prefix sizing includes the allocated MsgID and nested protobuf framing; a single key that cannot fit is rejected. A value of `-1` disables this logical limit. PK order, duplicate occurrences, partition scope and namespace routing are preserved. Preparation failures return before any message is sent. Split batches are sent as independent autocommit waves (at most one message per VChannel per AppendMessages call, without a WAL transaction), so single-VChannel oversized deletes do not share a CommitTxn TimeTick. Matching ordinary autocommit Delete behavior, lost-ACK resends follow standard at-least-once retry semantics without `CommitTxn` replay fencing. If a later wave (`k >= 1`) fails, earlier waves remain persisted while the call returns an error; retryable errors on wave `k >= 1` (such as `ErrServiceRateLimit`) are projected to non-retriable `ErrServiceWriteOutcomeUnknown` so SDK interceptors do not silently replay the whole Delete (which is not unconditionally idempotent for expressions such as `random_sample` or filters racing concurrent writes), leaving callers to explicitly decide whether to retry (e.g., for PK or deterministic-filter deletes). StreamingNode retains WAL transaction consumption for historical replay and 3.0 compatibility. Each resulting logical message can still be physically chunked by SN; this does not restore Proxy splitting by backend record size or split effects out of an Upsert.

Upsert applies the same logical DeleteRequest limit to each delete effect. The Proxy counts the prepared delete metadata (Base, database/collection/partition names, collection and partition IDs), routed VChannel, selected PKs, row count, and per-row Proxy timestamps. It does not allocate a separate Delete MsgID or a new timestamp for sizing. Effects are split into consecutive prefixes before allInsertedKeys compaction and encryption; an individual PK that cannot fit returns ParameterTooLarge (InputError). All effects stay inside the VChannel's single Upsert message, with their original order, duplicate occurrences and partition scope. Row-only Upserts skip this check. All VChannels are packed successfully before AppendMessages is called, so quota rejection cannot append a prefix. Consumers assign every effect the same final WAL visibility timestamp.

For receiver admission, the decoded sizing path registers the validated partitions and visits rows once in original source order using InsertRowsSizer. Nullable-vector positions advance once across interleaved partitions; sizing uses columns after function materialization and explicit logical RowIDs. The single-partition projection fast path is unchanged. Generic UpsertPartitionSizes still supports overlapping selections and is not used by admission.


The Insert/Upsert projection reads PKs, RowIDs, partition indexes, delete effects, mapping, CAS, and column descriptors. It enters the nested rows field and skips ordinary column values without calling full `Body()`. Descriptors contain field IDs, not scalar/vector values. The projection decoder merges selected wire fields directly into their protobuf destinations rather than concatenating them into a temporary encoded buffer. Repeated embedded fields retain protobuf merge semantics. This projection is distinct from the encoder's non-column fields, which participate in complete body encoding.

Immutable readers share the projection through the bounded body cache. Projection and full-body entries share its budget and eviction policy. Accounting covers decoded projection data and reserved derived mappings. Per-column compact mapping space is reserved only for non-array vector columns carrying validity metadata in either supported wire location; scalar and non-nullable columns do not incur per-row mapping charges. Row-selection and nullable-vector position caches belong to the projection and leave with its eviction. Projection entries do not retain the decrypted payload or ordinary column values.

Replacing a mutable payload invalidates its projection. Header-only segment assignment does not invalidate unchanged body data. Replacing delete effects copies other encoded fields, including columns, and encodes the replacement effects. Encryption still covers the complete payload. Projection reads may decrypt the whole payload but skip ordinary column decoding. No partial encryption is introduced.

## CDC, activation and compatibility

CDC forwards the primary's decided rows, partition identities, explicit effects, CAS proof, and request mapping. It does not repeat PK-index decisions on the secondary. The receiving cluster assigns its own segment IDs and uses its existing replication timestamp and transaction replay rules. Receiving-prefix recovery, local flush abort/replay, and switchover retain the same logical effects.

The native QueryView path from #52977 is a reader dependency and is included in the upstream base. Deployment still requires compatible readers. This change adds no legacy MsgPack pipeline or msgdispatcher support.

3.1 removes `streaming.wal.enableUpsertMessage`, `proxy.splitChunk`, and `streaming.splitChunkSN`. Insert always produces Insert V2. Upsert and partial update always produce Upsert. Proxy does not split by backend record size. SN always performs physical chunking when a payload exceeds its backend budget; an unbounded backend retains its single-record behavior. Readers always reassemble chunks independently of configuration.

Deployment first upgrades readers through the prerequisite latest 3.0 release with final-format Insert V2/Upsert decoding, consumption and chunk-reading support. The reader-only backport is tracked in [PR #55375](https://github.com/milvus-io/milvus/pull/55375); it keeps existing 3.0 producers and append handlers, and adds no chunk writer. Reader compatibility does not enable new-format writes through a 3.0 SN. Deployment management must keep the secondary cluster ahead of its primary and prohibit switchover during upgrades. These operational conditions are not enforced by this format. There is no automatic remote compatibility negotiation or retained-history downgrade guarantee.

During a mixed 3.0/3.1 rollout, a new Proxy can encounter an old SN that lacks the new append handlers or chunk writer. Such writes may fail, wait or time out until the owner is upgraded or reassigned; reader-only backport support does not guarantee successful mixed-version appends. Existing retries are not a substitute for reader compatibility. No new version probe, config propagation wait, retry policy or format fallback is added.

Single-body local CAS Upsert uses autocommit. Multi-message groups retain their existing transaction wrapper, and StreamingNode retains legacy CAS Insert transaction support for 3.0 upgrade compatibility. Ordinary writes no longer need a transaction solely because of size or partition grouping. Historical and replicated transactions remain readable. No cross-VChannel atomicity is introduced.

## Validation requirements

Validation must inspect old and new field values and physical rows where query deduplication could hide stale versions. Cover ordinary Insert, Upsert, partial update, AutoID, CAS, duplicates, independent delete scope, and single/multiple partitions. Exercise specified-partition and partition-key routing through actual producers.

Trace redo, accounting failure, cancellation, unknown append outcomes, duplicate requests, and bounded retry recovery. Verify original results after WAL reopen. Cover Commit, Rollback, expiry, body-count mismatch, producer VChannel grouping, and cleanup. Preserve independent L1/L0 recovery and test flush, restart, reload, compaction, and local flush replay.

Check decode/decrypt/conversion/apply failures at actual consumers and prove that later work cannot advance past a failed completion. Verify row-only versus delete-bearing frontier classification. Test CDC receiving-prefix replay, receiver restart, and switchover separately from local persistence.

Confirm legacy history reads, unconditional Insert V2/Upsert generation, no size-induced transaction controls, single-Upsert CAS autocommit, retained multi-message CAS transactions, and physical chunk identity across retries. Simulated session switching and compile-only checks do not establish a real mixed-version rollout or CDC acceptance.

Projection tests must prove ordinary column values are not decoded. Encoding tests must compare complete nested payloads and properties, and verify one logical message per VChannel despite physical chunking. Benchmarks should measure projection, Proxy encoding, scatter, allocations, and WAL bytes under stated encryption and function-materialization conditions. Do not infer end-to-end throughput from isolated encoder results.


### Recovery and admission failure boundaries

Insert batch dispatch reads only assignment headers, row counts, byte counts
and the outer TimeTick. It does not decode row selections before checking
whether the segment is tracked. Persistence and query consumers select the
target segment before decoding, and carry their caller context through row
selection and materialization. L0 admission uses the observation context and
does not mark cancellation as corruption or completed coverage.

Unfinished replicated Insert V2/Upsert bodies are retained without decrypting
them during idempotency-interceptor construction. Only a keyed replicated
Commit reconstructs their retry results, using its append context and requiring
a complete result. A keyless Commit does not decode them and releases them
after successful append. Existing rollback, transaction cleanup and topology
change cleanup also release deferred bodies. Permanent result errors retain
the existing replicated-write behavior: do not record a partial retry result,
and log why it was unavailable. Cancellation returns before Commit append.

At write admission, permanent row-write decode/result errors carry a terminal
streaming status so ResumableProducer does not resend the same invalid bytes.
Transient cipher failures retain their existing context-bound retry behavior;
cipher/plugin and result-contract failures use `Unrecoverable`, while malformed
row-write protocol data uses `InvalidArgument`.

L0 WAL materialization reads transform entries with the task context. Decode or
decryption failure poisons the task and its pending handles without advancing the
checkpoint. Caller cancellation leaves those handles with the owner for shutdown
cleanup; it does not mark their data as poisoned.

WAL Summary checks staging and dispatch coverage before reading payloads, and
rechecks coverage under its lock after the reads. Already-covered messages need
no decryption when neither staging nor dispatch uses them. Keyless row writes
retain their source positions without rebuilding idempotency results. A Txn's
commit key controls whether its bodies need result decoding. Keyless delete
operations still supply transform entries when staging or dispatch needs them.

Admission validation uses partition counters without allocating per-row offset
arrays. Callers that read selected rows retain the selection-building API. Missing
receiving segments start allocation for every waiting partition in one admission
round; rows, bytes and Ack references are not charged until all targets are ready.
Missing collection/partition metadata and deterministic sizing failures terminate
the append. Schema mismatch, allocation/fence redo, and transient dependencies
retain their existing control flow.

Idempotency retains inserted keys and request offsets for duplicate responses in
its window. A fresh append does not populate response Extra with that result;
only a duplicate does, preserving Proxy's partial-duplicate diagnostic.
