# WAL Message Header Body Framing

- Status: Implementing (Issue #56476)
- Date: 2026-12-07
- Related: Issue #56476, PR #55157 (`upsert_message.md`), `20260822-wal-payload-chunking.md`, PR #55375 (3.0 reader-only backport)

## 1. Motivation and Scope

Previously, every specialized WAL message stored its serialized `MessageHeader`
protobuf as a Base64-encoded string under the reserved `_h` key in message
`Properties`, while `Payload` carried only the serialized `MessageBody` protobuf
(plaintext or encrypted).

Because WAL `Properties` cannot be physically chunked by `SplitIntoChunks`,
every physical chunk cloned the full `Properties` map (including `_h`), paid
~33% Base64 expansion, and paid ~2× metadata repetition in Pulsar batch
envelopes. Meanwhile, several message headers grow with collection/shard state
or batch shape:

- Multi-partition Insert V2 / Upsert `PartitionSegmentAssignment` tables;
- Legacy 3.0 idempotent `InsertMessageV1` headers carrying `IdempotentInsertResult`
  (encountered during 3.0 → 3.1 rolling upgrades and CDC replication);
- Internal control and flush/schema DDL headers (`MVCCBarrier` pending VChannel
  lists; `ManualFlush`, `AlterCollection`, `SchemaChange`, `TruncateCollection`
  flushed `segment_ids`);
- Large DDL broadcast headers (`CreateCollection` partition lists,
  `AlterLoadConfig`, `AlterReplicateConfig`, `AlterResourceGroup`, snapshots).

To work around unchunkable `_h` properties, PR #55157 introduced cross-layer
budget plumbing (`WithRecordBudget`, `PrepareRecordBudget`, `RecordBudget`,
`PropertiesBudget`, `ChunkPayloadSize`, `CheckProperties`), `AssignSegments`
`beforeCommit` rejection callbacks, legacy Insert V1 placeholder pre-checks,
and fail-fast panics for oversized control headers.

This design solves the root cause directly with three strict boundaries:

1. **Move only `MessageHeader` (`_h`) into the chunkable WAL `Payload`.** All
   other reserved properties — including `_bh` (`BroadcastHeader`), `_v`, `_t`,
   `_wt`, `_tt`, `_btt`, `_lc`, `_lcs`, `_vc`, `_tx`, `_ch`, `_np`, `_pcl`,
   `_rh`, `_ur`, `_tc`, `_puc`, `_ci`, `_ct`, and `_ik` — remain in `Properties`.
2. **Mark the new `Payload` encoding via a dedicated property key (`_bf`)** so
   legacy records (`Payload` = pure `MessageBodyProto`, header in `_h`) and
   framed records (`Payload` = framed `MessageBody` + `MessageHeader`) are
   unambiguously distinguished across all message types and versions.
3. **Hide the entire framing mechanism inside `pkg/streaming/util/message/`.**
   External callers (Proxy, StreamingCoord/Broadcaster, StreamingNode
   interceptors, RecoveryStorage, CDC, WAL backends, and consumers) continue to
   use the existing `BasicMessage` / `MutableMessage` / `ImmutableMessage` /
   `Specialized*Message` APIs without knowing whether a message's header came
   from `_h` or from the body frame.

## 2. Wire Contract

### 2.1 Semantics of `_bf` (`messageBodyFormat`)

Add one reserved property key in `pkg/streaming/util/message/properties.go`:

| Key | Constant | Value | Meaning |
|---|---|---|---|
| `_bf` | `messageBodyFormat` | *(absent)* | **Format 0 (Legacy)**: `Payload` is the raw `MessageBody` (plaintext or encrypted); `MessageHeader` is Base64-encoded in `Properties["_h"]`. |
| `_bf` | `messageBodyFormat` | `"1"` | **Format 1 (Header-Trailer Framed)**: `Payload` is `[body_bytes][header_bytes][header_len: 4B BE]`; `Properties["_h"]` MUST NOT be present. |

Exact semantic boundaries of `_bf`:

- **Payload container layout version only**: `_bf` defines exclusively *how the
  opaque `Message.Payload` byte slice is framed* into `header_bytes` and
  `body_bytes`.
- **Orthogonal to `_v` (`Version`)**: `_v` (`VersionOld=0`, `VersionV1=1`,
  `VersionV2=2`) selects the business protobuf schema pair in `reflect_info.go`
  (e.g., `InsertMessageV1` vs `InsertMessageV2`). Because `_bf` is orthogonal
  to `_v`, any business version — including legacy 3.0 `InsertMessageV1`
  replicated into a 3.1 secondary — can be framed with `_bf="1"` without
  changing its `MessageTypeWithVersion`.
- **Orthogonal to `_ch` (`CipherHeader`)**: `_bf` does not encrypt or compress
  the header. Under `_bf="1"`, `header_bytes` is always plaintext; `_ch`
  continues to govern encryption strictly over `body_bytes`.
- **Orthogonal to `_ci`/`_ct` (Chunk Markers)**: Chunking slices the complete
  framed `Payload` byte stream and clones `_bf="1"` onto every chunk.
  `ChunkAssembler` reassembles the full `Payload` first, and frame parsing runs
  only on complete (non-chunked) messages.
- **Strict validation & forward extensibility**:
  - `_bf == "1"` and `_h` are mutually exclusive (coexistence is invalid).
  - Any unrecognized `_bf` value (e.g., `""` or a future `"2"` not supported by
    the running binary) MUST fail explicitly with `ErrCorruptedFrame` rather
    than falling back to legacy Format 0.
  - Future container changes (e.g., compression, checksums, or additional
    framed metadata) can introduce `_bf="2"` without breaking Format 0 or
    Format 1.

### 2.2 Framed Body Binary Layout (`_bf = "1"`) — Header-Trailer Framing

```text
+-----------------------------------+---------------------------------+---------------------------+
| body_bytes (N bytes)              | header_bytes ([header_len]byte) | header_len (4B, uint32 BE)|
| raw protobuf of *MessageBody      | raw protobuf of *MessageHeader  | Big-Endian uint32         |
| plaintext OR cipher-encrypted     | always plaintext, NO Base64     |                           |
+-----------------------------------+---------------------------------+---------------------------+
```

Decoding rule for a complete `_bf = "1"` payload `raw`:

1. Require `len(raw) >= 4`; otherwise return `ErrCorruptedFrame`.
2. `headerLen := binary.BigEndian.Uint32(raw[len(raw)-4:])`.
3. Require `uint64(headerLen) <= uint64(len(raw)-4)`; otherwise return
   `ErrCorruptedFrame`.
4. `bodyLen := len(raw) - 4 - int(headerLen)`.
5. `bodyBytes = raw[:bodyLen]`, `headerBytes = raw[bodyLen : len(raw)-4]`.

Why Header-Trailer layout (`[body][header][header_len: 4B]`) instead of Header-Prefix:

1. **Zero wire padding, minimal 4-byte overhead**: No padding bytes are ever
   written to the network or persisted to WAL storage. An empty header (e.g.,
   `TimeTickMessageHeader{}`) encodes as `body_bytes` followed by 4 zero bytes.
2. **In-place `OverwriteHeader` without copying `body_bytes`**:
   - In the hot DML write path (`Insert` / `Upsert`), StreamingNode's
     `shard_interceptor` always calls `OverwriteHeader` to populate
     `segment_assignment.segment_id` and `binary_size`, which grows the header
     by ~24 bytes per partition.
   - Because `header_bytes` sits at the **tail** of `wirePayload`, whenever
     `wirePayload` is exclusively owned and has sufficient spare slice
     `cap` (`cap(wirePayload) >= bodyLen + len(newHeader) + 4`),
     `OverwriteHeader` overwrites the tail in place (`append(wirePayload[:bodyLen], newHeader...)` + 4B length)
     with **zero heap allocation and zero copy of `body_bytes`** — and the
     resulting contiguous `wirePayload` is passed directly to `walimpls.Append`
     (Pulsar / Kafka / Woodpecker / RMQ)!
   - By contrast, a Header-Prefix layout without wire padding would force a
     full `body_bytes` allocation + copy whenever a single-record (`<= chunkSize`)
     `Insert` / `Upsert` is materialized for `walimpls.Append`.
3. **Plaintext raw protobuf `header_bytes` + independently encrypted `body_bytes`**:
   - Eliminates ~33% Base64 size overhead and Base64 decode CPU on every
     `AsSpecialized*` / `ReadInsertOrUpsertHeader` / log call.
   - Preserves zero-decrypt header access on all hot read paths (`growingruntime`,
     `segment`, `walsummary`, `shard_interceptor`, `idempotency`, `consume_msg`,
     `autowalimpls`), including when a dropped DB's KMS key is no longer usable.
   - When cipher is enabled (`_ch` present), **only `body_bytes` is encrypted**,
     and `CipherHeader.PayloadBytes` continues to record the plaintext byte
     length of `body_bytes`.
   - `OverwriteHeader` never decrypts or re-encrypts `body_bytes`.
   - `OverwriteBody` / `replaceUpsertPayload` replaces (and re-encrypts when `_ch`
     is set) only `body_bytes` without touching `header_bytes`.
4. **Fixed 4-byte `uint32` trailer**:
   - Reading from the end of a slice requires a fixed-width length field
     (varints cannot be parsed backwards unambiguously).
   - Decoding is O(1) with a single bounds check, supports headers up to 4 GiB,
     and has no non-canonical encoding edge cases.

### 2.3 Spare Tail Capacity for Exclusive Writers

Standard `google.golang.org/protobuf` (`v1.36.11`, `consumeBytes`) allocates
decoded `bytes` fields via `append(emptyBuf[:], v...)`. While Go's allocator
rounds large allocations (> 32 KiB) up to 8 KiB pages (giving ~4 KiB average
spare `cap` for free), payloads near a page boundary can have 0 spare `cap`.

Exclusive mutable messages can use spare capacity for in-place `OverwriteHeader`.
Two producers reserve capacity without adding wire padding.

1. **In-process Builder (`pkg/streaming/util/message/builder.go`)**:
   - When building unencrypted framed messages (including via `BodyEncoder`),
     allocate `make([]byte, bodySize, bodySize+len(headerBytes)+4+tailHeadroom)`
     (`tailHeadroom` is 512 bytes for `Insert` and `Upsert` when `bodySize >= 4 KiB`,
     and zero for smaller bodies or other message types to avoid memory amplification
     on small records cached in WAB), write body
     directly into `buf[:bodySize]`, then append `headerBytes` and the 4-byte
     `header_len`. The body and trailer share one allocation. An exclusive mutable
     owner can consume the reserved capacity during a header rewrite.
2. **gRPC Produce Ingress (`pkg/util/resource/release_codec.go` + `pkg/util/fastpb/`)**:
   - Milvus already registers a global gRPC `CodecV2` (`releaseCodec`) that
     dispatches hot RPC messages through `fastpb.TryUnmarshal`.
   - Add a lightweight `fastpb` decoder for `*streamingpb.ProduceRequest`
     (which carries only `request_id`, `message.payload`, `message.properties`,
     or `close`). When decoding `ProduceMessageRequest.Message.Payload`,
     allocate with `make([]byte, len(v), len(v)+producePayloadTailHeadroom)`
     (`producePayloadTailHeadroom` is 512 bytes) only when `len(v) >= 4 KiB`
     (and exact `len(v)` below 4 KiB so tiny messages such as transactions and
     small deletes incur zero spare-capacity amplification in WAB), then `copy(dst, v)`.
   - This covers **both** Primary DML writes (`Proxy → Primary SN`) and
     Secondary CDC writes (`Secondary Proxy → Secondary SN`), because both
     arrive at StreamingNode via `ProduceRequest`.
   - **Pure optimization, zero correctness coupling**: If `fastPBEnabled()` is
     off, a caller uses standard `proto.Unmarshal`, or a header grows beyond
     `tailHeadroom` (e.g., large multi-partition batch or `ManualFlush` with
     thousands of `segment_ids`), `messageImpl` transparently falls back to its
     split-view representation (§3.1).

### 2.4 Interaction with Physical WAL Chunking

`SplitIntoChunks` and `ChunkAssembler` remain at the storage layer, operating on
the complete framed wire bytes (`[body_bytes | header_bytes | 4B header_len]`):

- When a framed record's total wire byte length exceeds `chunkSize`,
  `SplitIntoChunks` slices the full framed byte stream into physical chunks of
  at most `chunkSize` bytes each.
- A huge `MessageHeader` (even larger than `chunkSize` by itself) is therefore
  transparently split across physical chunks together with `body_bytes`.
- Each physical chunk clones the bounded `Properties` (including `_bf="1"` and
  the chunk markers `_ci`/`_ct`, with no `_h`).
- On the read path, `ChunkAssembler` reassembles all chunks into the complete
  framed byte buffer, strips `_ci`/`_ct`, validates the frame bounds, and emits
  the complete logical `ImmutableMessage`.

#### Automatic Legacy Normalization Inside `SplitIntoChunks`

A 3.1 StreamingNode may still receive a legacy (`_h` in `Properties`, no `_bf`)
message — for example, a 3.0-replicated `InsertMessageV1` with a large
`IdempotentInsertResult`, or a legacy message constructed by an older client
during rolling upgrade.

To keep `wal_adaptor` completely unaware of body framing while guaranteeing
writability for legacy inputs too:

- `wal_adaptor.appendWithOptionalChunking` removes its raw payload length
  pre-check (`len(msg.IntoMessageProto().GetPayload()) <= chunkPayloadSize`) and
  always delegates bounded-backend writes to `message.SplitIntoChunks(msg, chunkPayloadSize)`
  (except `MessageTypeAlterWAL`, which remains a single unchunked record).
- Inside `SplitIntoChunks(msg, chunkSize)`:
  1. When `chunkSize > 0` and `msg` is still in legacy format (`_h` present, no
     `_bf`), `SplitIntoChunks` transparently normalizes a shallow-cloned
     outbound message to `_bf="1"` (Base64-decoding `_h` into raw `headerBytes`
     and removing `_h`).
  2. It then computes the total framed length `len(bodyBytes) + len(headerBytes) + 4`.
     If it fits within `chunkSize`, it returns `[]MutableMessage{normalizedMsg}`
     without adding `_ci`/`_ct`; otherwise it slices the framed stream into
     physical chunks.
- When `chunkSize <= 0` (unbounded backend such as RocksMQ), `SplitIntoChunks`
  returns `[]MutableMessage{msg}` unchanged.

## 3. Encapsulation and In-Memory Design (`pkg/streaming/util/message/`)

### 3.1 In-Memory Representation and Fallback

`messageImpl` combines contiguous in-place tail updates with a split-view
fallback for aliased or over-capacity updates:

```go
type messageImpl struct {
    insertOrUpsertProjectionCache *bodyCacheSlot
    // wirePayload holds the serialized wire bytes when already contiguous and
    // up-to-date:
    // - Legacy mode (no _bf): wirePayload == bodyBytes (pure body).
    // - Framed mode (_bf="1"): wirePayload == [bodyBytes | headerBytes | 4B len]
    //   when unmodified or updated in place; nil when split-view fallback is
    //   active (e.g., OverwriteHeader exceeded cap, sharedWire is true, or
    //   OverwriteBody replaced bodyBytes).
    wirePayload []byte
    headerBytes []byte // Framed mode only: raw plaintext header proto slice.
    bodyBytes   []byte // Both modes: raw body proto slice (plaintext or ciphertext).
    framed      bool   // True when message uses _bf="1" layout.
    sharedWire  bool   // True if wirePayload may be aliased (CloneMutableMessage / Immutable).
    properties  propertiesImpl
}
```

Behavior across every hot path:

| Path | Allocations & Copies |
|---|---|
| **Read from WAL / gRPC / `ChunkAssembler`** (`NewImmutableMesasge` / `NewMutableMessageBeforeAppend`) | Parses trailing `headerLen` in O(1), sets `wirePayload = raw`, `bodyBytes = raw[:bodyLen]`, `headerBytes = raw[bodyLen:len(raw)-4]`. **Zero copies, zero Base64.** |
| **`Header()` / `ReadInsertOrUpsertHeader()` / `WALSwitchStart()` / `MarshalLogObject()`** | Unmarshals directly from `m.headerBytes` (framed) or Base64-decodes `_h` (legacy). **Zero decryption, zero Base64 for framed.** |
| **`Payload()` / `Body()` / `ReadInsertOrUpsertProjection()` / `TryDecryptPayload()`** | Reads/decrypts `m.bodyBytes` directly. External `Payload()` semantics remain identical (returns decrypted pure body bytes). |
| **`OverwriteHeader(h)` — fast path (in-place)** | When `m.framed && !m.sharedWire && m.wirePayload != nil && cap(m.wirePayload) >= len(m.bodyBytes)+len(newHeader)+4`: appends `newHeader` + 4B `headerLen` directly after `m.bodyBytes`. **Zero heap allocation, zero `bodyBytes` copy, zero re-encryption.** |
| **`OverwriteHeader(h)` — fallback path** | When capacity is insufficient, `m.sharedWire` is true, or upgrading a legacy mutable message: stores `m.headerBytes = newHeader`, sets `m.framed = true`, removes `_h`, sets `_bf = "1"`, sets `m.wirePayload = nil`, `m.sharedWire = false`. **Still zero copy during `OverwriteHeader` itself; zero re-encryption.** |
| **`OverwriteBody(b)` / `replaceUpsertPayload`** | Replaces `m.bodyBytes` (re-encrypting only `bodyBytes` if `_ch` present), clears `insertOrUpsertProjectionCache`, sets `m.wirePayload = nil`, `m.sharedWire = false`. **Zero touch of `m.headerBytes`.** |
| **`SplitIntoChunks` (oversized, `wirePayload != nil`)** | Slices `m.wirePayload[start:end]` directly. **100% zero-copy for every chunk.** |
| **`SplitIntoChunks` (oversized, `wirePayload == nil`)** | Slices across the virtual stream `[m.bodyBytes | m.headerBytes | 4B len]`. Every leading chunk inside `m.bodyBytes` is a **100% zero-copy sub-slice**; only chunks crossing the body/header or header/length boundaries require a new buffer. No multi-megabyte temporary buffer is allocated. |
| **`SplitIntoChunks` (fits in 1 record)** | If `m.wirePayload != nil`, reuses it directly (**zero copy**); otherwise materializes once (`<= chunkSize`) for `walimpls.Append`. |
| **`Builder.build()` (unencrypted)** | With `BodyEncoder`: allocates `buf := make([]byte, bodySize, bodySize+len(headerBytes)+4+tailHeadroom)` **once**, writes body via `MarshalTo(buf)`, appends `headerBytes` + 4B len. With `proto.Message` body: pre-sizes `proto.Size(body)+len(headerBytes)+4+tailHeadroom` and appends via `MarshalAppend`. The body and trailer share one backing allocation. |
| **`Builder.build()` (encrypted)** | Marshals plaintext body, encrypts into `cipherBody`, sets `_ch` (`PayloadBytes = len(plainBody)`), builds framed slice `[cipherBody | headerBytes | 4B len]` (or split view). |

### 3.2 Aliasing and Concurrency Safety (`sharedWire` & WAB Tailing)

- **Aliasing protection on `MutableMessage`**:
  - `CloneMutableMessage(msg)` shares `wirePayload`/`bodyBytes`/`headerBytes`
    and marks **both** the original and the clone with `sharedWire = true` so
    neither can overwrite the shared tail in place.
  - Standalone `localWAL.Append` and `AppendAsync` clone the caller’s message.
    Header rewrites on these clones use the split-view fallback. Writing a
    single record then materializes the contiguous payload once. Distributed
    primary and secondary gRPC producers can rewrite an exclusively owned
    decoded buffer in place when the updated header fits.
  - `IntoImmutableMessage(id)` marks `sharedWire = true` on both the mutable
    source and the returned `immutableMessageImpl`.
  - `SplitIntoMutableMessage()` continues copying payload per vchannel so each
    split copy owns its own writable buffer (`sharedWire = false`).
- **Concurrency safety on `ImmutableMessage` (WAB Tailing)**:
  - An `ImmutableMessage` stored in the WriteAheadBuffer (WAB) is read
    concurrently by multiple tailing consumers (RecoveryStorage, local
    QueryView, CDC, remote consumers). Therefore `immutableMessageImpl` MUST
    NOT lazily mutate fields (such as caching `m.wirePayload` on read).
  - If the immutable view has a contiguous `wirePayload`, for example after
    WAL catchup or chunk reassembly, `IntoImmutableMessageProto()` returns
    those bytes directly. This also applies after an exclusive in-place rewrite.
  - If a chunked append took the `wirePayload == nil` fallback path, local WAB
    consumers (`Header()`, `Body()`, `ReadInsertOrUpsertProjection()`) read
    `headerBytes`/`bodyBytes` directly without ever calling
    `IntoImmutableMessageProto()`; if CDC or a remote consumer calls
    `IntoImmutableMessageProto()`, it encodes `[bodyBytes | headerBytes | 4B len]`
    into a fresh returned `[]byte` without mutating `m` — completely race-free.

### 3.3 Internal Accessor Audit

Every production reference to `_h` lives inside `pkg/streaming/util/message/`:

- `builder.go`: `mutableMesasgeBuilder.build()` emits `_bf="1"` framed layout;
  `NewMutableMessageBeforeAppend`, `NewBroadcastMutableMessageBeforeAppend`,
  `NewImmutableMesasge`, `NewReplicateMessage` parse trailer pointers when `_bf`
  is present and the record is not a physical chunk.
- `specialized_message.go`: `asSpecializedMutableMessage`,
  `asSpecializedImmutableMessage`, `OverwriteHeader`, `OverwriteBody`.
- `message_impl.go`: `decodePayload`, `IntoMessageProto`,
  `IntoImmutableMessageProto`, `IntoImmutableMessage`, `EstimateSize`,
  `SplitIntoMutableMessage`, `CloneMutableMessage`, `clone`.
- `cipher.go`: `TryDecryptPayload(msg)` extracts `bodyBytes` (not raw
  `wire.Payload`) before decrypting, so legacy `msgstream` adaptor callers
  continue to receive pure decrypted body bytes.
- `insert_or_upsert.go`: `ReadInsertOrUpsertHeader(msg)` reads via the shared
  header-bytes helper instead of `msg.Properties().Get(messageHeader)`.
- `wal_switch.go`: `walSwitchHeader(msg)` reads via the shared header-bytes
  helper so `autowalimpls` (`IsWALSwitch`, `WALSwitchStart`, `SetWALSwitchStart`)
  works identically for legacy and framed `AlterWAL` records.
- `marshal_log_object.go`: reads via the shared header-bytes helper and
  short-circuits when `IsChunkedPayload(msg)` (§4.1).
- `upsert_projection.go`: `replaceUpsertPayload` updates `bodyBytes` and clears
  `wirePayload` instead of overwriting a monolithic `payload`.
- `utils.go`: `ClearReplicateHeader` fallback branch uses `IntoMessageProto()`
  instead of `msg.Payload()`.

#### Single External Encapsulation Leak to Fix

In `internal/streamingcoord/server/broadcaster/broadcast_task.go` (`MarkIgnore`,
lines 332–364), the existing code assumes `OverwriteHeader` only mutates
`copiedProps` and discards the modified `msg`, reconstructing `updatedMsg` from
the old `b.task.Message.Payload` + `copiedProps`:

```go
alterMsg.OverwriteHeader(header)
// Existing bug under body framing: reuses stale b.task.Message.Payload
updatedMsg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, copiedProps)
```

Fix: use `updatedMsg := alterMsg.BroadcastMessage()` directly (`OverwriteHeader`
already updates `msg` without mutating `b.task.Message.Payload` once `msg`
marks/clones safely), then persist `b.task.Message = updatedMsg.IntoMessageProto()`.

### 3.4 `EstimateSize()` Semantics

- **Non-encrypted framed message**:
  `len(m.bodyBytes) + len(m.headerBytes) + frameHeaderLenSize + m.properties.EstimateSize()`.
- **Encrypted framed message** (`_ch` present):
  `int(ch.PayloadBytes) + len(m.headerBytes) + frameHeaderLenSize + m.properties.EstimateSize()`.
  This preserves the existing contract that `EstimateSize()` reflects logical
  plaintext size for WAB backpressure and rate accounting.

## 4. Physical Chunk Safety and Corruption Handling

### 4.1 Chunk Records Must Not Be Frame-Parsed Before Assembly

Physical chunks produced by `SplitIntoChunks` carry cloned `Properties`
(including `_bf="1"`) plus `_ci`/`_ct`, while their `Payload` is an arbitrary
slice of the framed byte stream:

- Chunks 0..N-2 do not end with `header_len`.
- Chunk N-1 may contain only the tail of a multi-chunk header.

Therefore:

1. `NewMutableMessageBeforeAppend` and `NewImmutableMesasge` **skip frame
   parsing when `IsChunkedPayload(msg)` is true** (they retain raw `wirePayload`
   untouched for `ChunkAssembler` / `walimpls`).
2. `MarshalLogObject` checks `IsChunkedPayload(msg)` first: for a physical chunk
   it logs `chunkIndex` and `chunkTotal` (plus bounded metadata like `type`,
   `vchannel`, `timetick`, `size`) and skips decoding `MessageHeader`. This
   protects `autowalimpls/retry.go` when logging physical chunk retry warnings.
3. `StartSpanForMessage` (`trace.go`) reads only bounded properties (`_t`, `_vc`,
   `_tt`, `_tx`, `_rh`, `_bh`), none of which moved out of `Properties`, so
   `wal_adaptor.appendOne` tracing remains completely safe on physical chunks.

### 4.2 `ErrCorruptedFrame` and Fail-Stop Boundaries

Define `ErrCorruptedFrame = errors.New("corrupted WAL message body frame")` in
`pkg/streaming/util/message/`.

Add `ValidateMessageFrame(msg BasicMessage) error` (invoked inside
`ChunkAssembler.Push`, `ProduceServer.validateMessage`, and broadcast service
ingress):

- **Durable read path (`catchupScanner` / `ChunkAssembler.Push`)**:
  - For every non-chunked message and every newly reassembled message leaving
    `ChunkAssembler.Push`, validate frame invariants:
    - Unknown `_bf` value → `ErrCorruptedFrame`.
    - `_bf == "1"` and `_h` also present → `ErrCorruptedFrame`.
    - `_bf == "1"` and `len(wirePayload) < 4` or `headerLen > len(wirePayload)-4` → `ErrCorruptedFrame`.
  - `catchupScanner.Do` treats `errors.Is(err, message.ErrCorruptedFrame)`
    identically to `message.ErrCorruptedChunk`: **fail-stop the scanner** rather
    than retrying forever or silently skipping corrupt data and advancing the
    checkpoint.
  - The automatic WAL backend scanner also validates an AlterWAL frame before reading its switch anchor.
- **Ingress (`ProduceServer.validateMessage`)**:
  - Reject malformed framed payloads at the gRPC produce boundary with
    `status.NewInvalidArgument(...)` so bad client input cannot panic or corrupt
    a PChannel.
  - Note: unlike `_ci`/`_ct` (which are strictly storage-layer-only and rejected
    at produce ingress), `_bf="1"` **is** legitimately produced by 3.1 Proxy and
    Broadcaster builders and therefore **accepted** at produce ingress after
    frame validation.
- **Broadcast ingress (`streamingcoord/server/service/broadcast.go`)**:
  - Reject physical chunk markers and validate frame bounds on incoming broadcast messages before persisting into
    etcd.

## 5. Removal of Properties-Budget Workarounds and Reserve Sizing

With `MessageHeader` moved into the chunkable WAL body, every `MessageHeader` —
DML, legacy replicated `InsertMessageV1`, control barriers, and flush/schema
DDLs — is unconditionally chunkable by `SplitIntoChunks`.

### 5.1 Code Removed

1. **`internal/streamingnode/server/wal/interceptors/record_properties.go`**:
   Remove `WithRecordBudget`, `PrepareRecordBudget`, `RecordBudget`,
   `PropertiesBudget`, `ChunkPayloadSize`, `CheckProperties`, and
   `maxWALPropertiesBudget`.
2. **`internal/streamingnode/server/wal/interceptors/lock/lock_interceptor.go`**:
   Remove `interceptors.PrepareRecordBudget(ctx)`.
3. **`internal/streamingnode/server/wal/interceptors/shard/shard_interceptor.go`**:
   - Remove legacy Insert V1 `math.MaxInt64` synthetic `CheckProperties` pre-check;
   - Remove Delete `CheckProperties` check;
   - Remove Insert V2 / Upsert `beforeCommit` callback wrapping `CheckProperties`
     (assign segment IDs and call `mutable.overwriteHeader()` after
     `AssignSegments` succeeds).
4. **`internal/streamingnode/server/wal/interceptors/shard/shards/`**:
   Remove the `beforeCommit func([]int64) error` parameter from
   `ShardManager.AssignSegments` (and regenerate/update mocks & test fakes).
5. **`internal/streamingnode/server/wal/adaptor/wal_adaptor.go`**:
   - Remove `interceptors.WithRecordBudget(ctx, w.chunkPayloadSize)` and
     `interceptors.CheckProperties(msg, recordBudget)` (including the control
     header panic path).
   - `appendWithOptionalChunking` computes `chunkSize := w.chunkPayloadSize()`
     (= `maxMessageSize - reserve`, 0 for unbounded backends) and passes it
     directly to `message.SplitIntoChunks(msg, chunkSize)`.
   - Remove budget-workaround-only tests (`dml_budget_test.go`,
     `ddl_budget_test.go`, `record_budget_test.go`) and replace them with
     header-framing + oversized-header chunking tests (including multi-partition
     DML, legacy V1 `IdempotentInsertResult`, and large flush/MVCCBarrier
     headers).

### 5.2 Reserve Floor and `_bh` Sizing Assumption

After moving `_h` into the body frame, the remaining `Properties` map contains:

- The following system keys (`_v`, `_t`, `_wt`, `_tt`, `_btt`, `_lc`, `_lcs`,
  `_vc`, `_tx`, `_ch`, `_np`, `_pcl`, `_rh`, `_ur`, `_tc`, `_puc`, `_ci`, `_ct`,
  `_ik`, `_bf`): typically ~300–600 bytes, worst case ~1.5 KiB (including a long
  `ClusterID`, KMS `SafeKey`, and 256-byte client `_ik`), or ~3–4 KiB after
  Pulsar's 2× batch metadata encoding.
- Optional `_bh` (`BroadcastHeader`) on broadcast messages: contains
  `broadcast_id`, `vchannels`, `resource_keys`, `ack_mode`, and the legacy
  `ack_sync_up` flag. Under normal
  deployments (up to a few hundred shards/PChannels), `_bh` fits comfortably
  within the default 64 KiB `pulsar.messageReserveSize`.

To prevent misconfiguration from shrinking `pulsar.messageReserveSize` below the
fixed property + broker envelope footprint:

- Raise `MinPulsarMessageReserveSize` in `pkg/util/paramtable/service_param.go`
  from `1024` (1 KiB) to `8 * 1024` (8 KiB), while keeping
  `defaultPulsarMessageReserveSize = 64 * 1024` (64 KiB) and
  `minWALMessageSize = 256 * 1024` (256 KiB).
- `MinWALRecordBudget` (16 KiB) remains as the minimum positive payload chunk
  size floor (`maxMessageSize - reserve >= 16 KiB`) so pathological reserve
  values cannot squeeze chunk size down to a few bytes.
- **Accepted boundary**: Keeping `_bh` in `Properties` assumes `BroadcastHeader`
  fits in the effective reserve alongside other metadata and any [compression
  expansion](../20260822-wal-payload-chunking.md#write-path-and-budget). Should
  future clusters scale to thousands of PChannels/shards per broadcast such that
  `_bh` threatens the reserve, a follow-up `_bf = "2"` format can optionally
  move `_bh` into the body frame without breaking `_bf = "1"`.

## 6. Upgrade, CDC, and Rollout Compatibility

This design follows the same 3.0 → 3.1 compatibility contract established by PR
#55157 (`upsert_message.md`):

1. **Prerequisite 3.0 reader-only backport**:
   - Backport dual-format reading (`_bf="1"` parsing, `ErrCorruptedFrame`
     fail-stop in `catchupScanner`, `MarshalLogObject` chunk guard, and
     `broadcast_task.go:MarkIgnore` fix) into the prerequisite latest 3.0 release
     alongside PR #55375.
   - 3.0 producers continue emitting legacy `_h` records; 3.0 readers can decode
     both legacy `_h` and framed `_bf="1"` records from WAL, Consume RPC,
     Broadcast Ack, and CDC.
2. **3.1 unconditional framed writes (no runtime switch)**:
   - Consistent with PR #55157 removing format/chunk feature flags, 3.1 builders
     unconditionally emit `_bf="1"` framed messages and StreamingNodes
     automatically normalize incoming legacy `_h` messages in `SplitIntoChunks`
     before bounded backend writes.
   - No new config switch or global `StreamingVersion` gate is introduced.
3. **CDC replication**:
   - Deployment management keeps secondary clusters at or ahead of primary
     clusters during upgrade.
   - A 3.0 Primary replicating legacy `InsertMessageV1` (even with a large
     `IdempotentInsertResult` in `_h`) into a 3.1 Secondary is accepted by
     `NewReplicateMessage`, processed through `shard_interceptor`, transparently
     normalized to `_bf="1"` by `OverwriteHeader` / `SplitIntoChunks`, and
     chunked safely to the secondary WAL.
   - A 3.1 Primary replicating `_bf="1"` messages to a 3.1 Secondary passes
     `wirePayload` end-to-end with zero Base64 overhead.
4. **Downgrade limitation (accepted gap)**:
   - Downgrading to a legacy binary lacking `_bf="1"` reader support after framed
     records have been persisted is unsupported (same boundary as chunking and
     Insert V2/Upsert).

## 7. Verification and Testing Plan

1. **`pkg/streaming/util/message/` unit tests**:
   - Round-trip build → serialize → reconstruct for both unencrypted and
     encrypted messages (Insert V1, Insert V2, Upsert, Delete, DDL/Broadcast,
     TimeTick/empty header, AlterWAL, MVCCBarrier).
   - Dual-format compatibility: legacy `_h` messages remain fully readable via
     `AsSpecialized*`, `ReadInsertOrUpsertHeader`, `WALSwitchStart`,
     `MarshalLogObject`, `TryDecryptPayload`, and `Body`/`Projection`.
   - Zero-decrypt header access: verify `Header()`, `ReadInsertOrUpsertHeader()`,
     `MarshalLogObject()`, and `OverwriteHeader()` succeed on encrypted messages
     without invoking `Cipher.GetDecryptor` or `Encryptor.Encrypt`.
   - In-place vs fallback `OverwriteHeader`:
     - Verify 0 allocs / same backing array when spare tail `cap` fits and
       `!sharedWire`;
     - Verify `CloneMutableMessage` and `IntoImmutableMessage` prevent in-place
       aliasing corruption (`sharedWire = true`);
     - Verify clean fallback when `newHeader` exceeds spare `cap` or when
       upgrading a legacy mutable message;
     - Verify `OverwriteBody` & `replaceUpsertPayload` preserve `headerBytes`.
   - `SplitIntoChunks` + `ChunkAssembler`:
     - Oversized header alone (> `chunkSize`, small/empty body) splits across
       multiple chunks and reassembles byte-exact;
     - Oversized legacy `_h` message (simulating 3.0-replicated `InsertMessageV1`
       with large `IdempotentInsertResult`) is transparently normalized to
       `_bf="1"`, chunked, and reassembled;
     - Both contiguous (`wirePayload != nil`) and split-view (`wirePayload == nil`)
       paths produce identical chunks and reassembled messages;
     - Physical chunk `MarshalLogObject` and `StartSpanForMessage` do not fail
       or panic on truncated framed chunks.
   - Corruption tests (`ErrCorruptedFrame`): unknown `_bf`, `_bf="1"` + `_h`
     coexistence, truncated `< 4B` payload, `headerLen > len-4`.
   - Concurrency test (`-race`): concurrent `Header()`, `Body()`,
     `IntoImmutableMessageProto()`, and `MarshalLogObject()` on shared WAB
     `ImmutableMessage` (both single-record and fallback-chunked instances).
2. **`pkg/util/fastpb/` & `pkg/util/resource/` tests**:
   - Differential parity tests comparing `fastpb` `*streamingpb.ProduceRequest`
     decoding against official `proto.Unmarshal` (produce payload + properties,
     close request, unknown fields, malformed wire bytes).
   - Verify decoded `ProduceRequest.Message.Payload` has
     `cap(payload) - len(payload) >= producePayloadTailHeadroom`.
   - Descriptor tripwire ensuring schema changes to `ProduceRequest` /
     `ProduceMessageRequest` / `messagespb.Message` are caught at test time.
3. **`internal/streamingnode/` & `internal/streamingcoord/` tests**:
   - `catchupScanner` fail-stops on `ErrCorruptedFrame` without retrying or
     advancing past corrupt records.
   - `ProduceServer.validateMessage` and broadcast ingress reject malformed
     `_bf` payloads with `InvalidArgument` and accept valid `_bf="1"` payloads.
   - `wal_adaptor` end-to-end append + scan of oversized DML headers
     (multi-partition Insert V2 / Upsert, legacy V1 `IdempotentInsertResult`),
     oversized `ManualFlush` / `AlterCollection` / `TruncateCollection`
     `segment_ids`, and oversized `MVCCBarrier` `vchannels` — confirming all
     succeed via chunking with zero panics or budget rejections.
   - `AlterWAL` hot-switch test with framed `AlterWAL` record (`autowalimpls`
     writer + scanner switch).
   - `broadcast_task.go:MarkIgnore` test verifying `Ignore = true` survives on
     framed `AlterReplicateConfig` messages.
4. **`pkg/util/paramtable/` tests**:
   - Verify `MinPulsarMessageReserveSize` updated floor (8 KiB) and clamping
     behavior.
5. **Benchmarks**:
   - Compare `Builder.build` (`BodyEncoder`), `AsSpecializedImmutableMessage`
     (header decode without Base64), in-place `OverwriteHeader` on a 4 MiB
     body (`0 B/op` for body copy), and `SplitIntoChunks` allocations before vs
     after framing.
