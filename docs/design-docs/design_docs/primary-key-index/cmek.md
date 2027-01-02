# Primary Key Index CMEK Support

- **Created:** 2026-12-30
- **Author:** bigsheeper
- **Status:** Draft
- **Component:** StreamingNode, DataCoord, DataNode, `internal/pkindex`, `internal/pkindex/objstore`
- **Related work:** [manifest service](manifest.md), [handover](handover.md), [recovery](recovery.md), [compaction](compaction.md), [lifecycle](lifecycle.md)

## Summary

Milvus supports Customer-Managed Encryption Keys (CMEK) at the database level:
each encrypted database owns an encryption zone (`ezID`) backed by an external
KMS root key, and every collection in that database inherits `cipher.ezID` in
its schema properties.

This document specifies CMEK support for the LSM-based primary key index
(`index_type="KV", unique=true`). The design combines three choices:

- **Pure-Go streaming chunked encryption (`PKSSTENC` V1) for object storage
  SSTs.** Encryption and decryption are encapsulated at the
  `internal/pkindex/objstore` boundary using the narrow `pkindex.Cipher` and
  `pkindex.ScopedStore` interfaces over the existing Go `hook.Cipher` plugin.
  Local Pebble SSTs under `<localStorage.path>/pk_index/` rely on unified local
  disk encryption, and the WAL write and replay paths already support CMEK;
  neither layer changes.
- **Plaintext object storage manifests.** Manifests are control-plane metadata
  and retain their existing protobuf layout, including `SSTRef.min_key` and
  `SSTRef.max_key`. Keeping manifests plaintext avoids KMS coupling in WAL
  open, manifest commits, and garbage collection, and prevents a revoked KMS
  key on one database from blocking recovery of healthy databases on a shared
  pchannel.
- **Explicit key propagation and Fail-Closed enforcement.** StreamingNode
  resolves encryption keys locally through `hookutil.GetCipher()`. DataCoord
  resolves `cipher.ezk` via `hookutil.GetStoragePluginContext` before
  dispatching compaction and forwards `(plugin_context, ez_id)` in
  `CompactionRequest`; DataNode registers the local encryption zone via
  `hookutil.RegisterEZsFromPluginContext` without contacting KMS directly.
  Every encrypted path fails closed on missing or unavailable keys, and
  separates transient KMS/key unavailability (`pkindex.ErrUnavailable`) from
  ciphertext corruption or downgrade mismatches (`pkindex.ErrCorrupted`).

## Problem and Encryption Boundaries

Unlike segment binlogs and scalar indexes that flow through the C++/Rust
Parquet pipelines, the primary key index is a pure-Go Pebble SST and manifest
subsystem spanning StreamingNode, DataCoord, and DataNode. Before this change,
SST objects uploaded to object storage were written in plaintext, exposing
encoded primary keys (including `VarChar` primary keys) in object storage even
when the database had CMEK enabled.

### Persistence Surfaces

| Surface | Storage Path / Medium | Encrypted | Protection Mechanism & Change Scope |
|---|---|---|---|
| **WAL write and replay** | StreamingNode WAL | Yes (existing) | Reuses existing WAL CMEK encryption and `Observe` decryption retry logic; no primary key index WAL changes. |
| **Local SSTs and Pebble engine** | `<localStorage.path>/pk_index/{_streaming,_compaction}` | Yes (local disk layer) | StreamingNode and DataNode working directories live under `localStorage.path`, protected by unified local disk encryption. Local files remain standard plaintext Pebble SSTs; `codec`, `sst`, `engine`, and `dedup` are unchanged. |
| **Object storage SSTs** | `<rootPath>/pk_index/<collID>/<indexID>/<vchannel>/sst/<id>.sst` | **Yes (added by this design)** | Encrypted/decrypted at upload/download boundaries via `PKSSTENC` V1 chunked streaming envelopes in `objstore.Store.ForScope`. |
| **Object storage manifests** | `<rootPath>/pk_index/<collID>/<indexID>/<vchannel>/manifest/<version>-<uuid>.pb` | No (control-plane metadata) | Retains existing protobuf format and `SSTRef.min_key` / `max_key`; DataCoord manifest service and GC require no CMEK changes. |

### Why Streaming Encryption Lives in Go `objstore` Instead of `milvus-storage` or `ChunkManager`

- **`milvus-storage` does not provide generic file-level encryption.**
  Encryption in `milvus-storage` is bound to its Parquet format backends
  (C++/Rust), while its filesystem FFI transfers raw bytes and does not manage
  Milvus KMS lookups, `ezID` resolution, or `PluginContext` propagation. The
  primary key index requires microsecond `SeekPrefixGE` point lookups on Pebble
  SSTs rather than Parquet files, and pushing a custom encryption wrapper into
  the C++ filesystem layer would add unnecessary cgo and cross-repository
  coupling.
- **The existing Go `hook.Encryptor` natively supports single-DEK multi-chunk
  reuse.** Existing Go storage write paths (`internal/storage/data_codec.go`,
  `internal/storage/rw.go`, and `internal/storage/serde_events.go`) reuse one
  `hook.Encryptor` instance across multiple chunks. Framing each encrypted
  chunk with its explicit ciphertext length (`CipherLen`) avoids assuming any
  fixed cipher expansion overhead and works with all production and test cipher
  plugins without changing the `hook.Cipher` interface.
- **Global `ChunkManager` is the wrong abstraction layer.** `ChunkManager` is a
  node-level singleton serving encrypted databases, plaintext databases, and
  unencrypted system metadata simultaneously; its API does not carry
  `(ezID, collectionID)`. Scoping encryption to the primary key index's
  dedicated `objstore.Store.ForScope` keeps the boundary explicit and
  orthogonal to underlying object storage clients.

### Why Manifests Stay Plaintext and Retain `min_key` / `max_key`

- **Multi-tenant KMS revocation isolation on shared pchannels.** Multiple
  databases share one pchannel. During WAL open, recovery reads manifests for
  all primary key indexes on the pchannel to obtain each vchannel's
  `checkpoint_time_tick`. If manifests were encrypted, a single idle database
  whose KMS key was revoked would block or fail WAL open for the entire
  pchannel, impacting every healthy database sharing that pchannel. Keeping
  manifests plaintext eliminates all KMS dependencies from WAL open and
  confines key-revocation failures for an **idle database** or **cold start**
  to that database's own background SST download task. (Note: if a database's
  key is revoked *after* new writes are appended to WAL and before handover
  commits, its dirty index fails closed and holds back `LastAcked`, which
  holds back the shared pchannel checkpoint—causing WAL retention to grow and
  writes on that pchannel to eventually be backpressured or rejected until the
  key is restored. This matches existing dirty L1 segment flush behavior for
  CMEK and is required to preserve WAL durability.)
- **Preserving pre-commit validation and future key-range compaction.** Keeping
  `SSTRef.min_key` and `SSTRef.max_key` in plaintext manifests allows
  DataCoord's `applyCompaction` (`checkRunEdit`) to keep verifying ascending,
  non-overlapping key ranges within compacted runs before commit. It also
  preserves offline key-range diagnostics and leaves room for future
  key-range-aware compaction optimizations such as trivial moves, partial-run
  merges, and range-bounded tombstone elision.
- **Zero KMS coupling in control-plane metadata and GC.** DataCoord's manifest
  manager and garbage collector do not depend on KMS availability. Even while a
  database's KMS key is temporarily unreachable or revoked, manifest GC
  continues reclaiming obsolete bodies and orphaned SSTs without leaking
  storage.

## Architecture and Key Propagation

Encrypting an SST requires `(collectionID, ezID)` plus the node-local
encryption zone key (`EZK`), producing a per-file `(DEK, EDEK)`. Decrypting an
SST requires `(collectionID, ezID, EDEK)` plus the local `EZK`. The entire flow
reuses Milvus's existing KMS, etcd, and `PluginContext` machinery without
introducing a new key distribution protocol.

```text
RootCoord (CreateDB / CreateCollection)
  ├─ CreateEZByDBProperties ──▶ KMS + etcd (wrapped EZK)
  └─ TidyCollPropsByDBProps ──▶ Schema.Properties["cipher.ezID"] (immutable)
          │
          ├──────────────────────────────────────────────────────────────┐
          ▼                                                              ▼
StreamingNode (lazy hookutil.GetCipher() -> etcd + KMS)         DataCoord (local hookutil.GetCipher())
  ├─ Recovery.openIndex extracts ezID from schema properties      ├─ pkindexPluginContext reads schema["cipher.ezID"]
  ├─ Index binds sstStore.remote via pkindex.ScopeStore           ├─ hookutil.GetStoragePluginContext -> cipher.ezk
  ├─ Handover upload: GetEncryptor -> PKSSTENC V1 -> S3           └─ CompactionRequest{plugin_context, ez_id}
  └─ Recovery / Refresh download: S3 -> PKSSTENC V1 -> local             │
                                                                         ▼
                                                                DataNode (no direct KMS access)
                                                                  ├─ CreateTask RPC: RegisterEZsFromPluginContext
                                                                  ├─ task.run: pkindex.ScopeStore(store, CipherScope)
                                                                  ├─ Download inputs: decrypt PKSSTENC V1 -> _compaction/in/
                                                                  ├─ Merge: plaintext Pebble k-way merge on encrypted disk
                                                                  └─ Upload outputs: fresh GetEncryptor -> PKSSTENC V1 -> S3
```

### End-to-End Metadata and Key Sources

| Role / Path | `collectionID` | `ezID` Source | `EZK` Source | `EDEK` Source |
|---|---|---|---|---|
| **RootCoord** (origin) | Assigned on `CreateCollection` | `TidyCollPropsByDBProps` copies database `cipher.ezID` into `Schema.Properties` (immutable) | `CreateEZByDBProperties` creates via KMS and persists wrapped in etcd | None |
| **StreamingNode** handover upload | `Index.collectionID` | `Recovery.openIndex` strictly parses `cipher.ezID` via `parseCollectionEzID` from `VChannelMeta.CollectionInfo.Schemas` (recovery) or `VChannelState.Schema` (live `CreateIndex`), failing closed with `ParameterInvalid` on malformed, non-positive, or duplicate entries | Lazy local `hookutil.GetCipher()` (via `WithCipherProvider`) backed by etcd + KMS | Generated per SST by `GetEncryptor` and written into the object header |
| **StreamingNode** recovery / refresh download | `Index.collectionID` | `Index.EzID()` (strictly matched against header `EzID`) | Lazy local `hookutil.GetCipher()` | Read directly from the S3 SST `PKSSTENC` header |
| **DataCoord** compaction dispatch | `Task` target `CollectionID` | Collection metadata `Schema.Properties["cipher.ezID"]` via `(*Server).pkindexPluginContext` | Local `hookutil.GetCipher()` exported as `cipher.ezk` via `hookutil.GetStoragePluginContext(props, collectionID)` | Never reads SSTs; not needed |
| **DataNode** compaction execution | `CompactionRequest.CollectionId` | `CompactionRequest.EzId` | **No KMS call**; `CreateTask` RPC handler calls `hookutil.RegisterEZsFromPluginContext` to load `cipher.ezk` into local cipher cache | Inputs: read from S3 SST header; outputs: fresh per-SST `GetEncryptor` |

### Protobuf Changes

`pkg/proto/pkindex.proto` adds two fields to `CompactionRequest`. `Manifest`,
`SSTRef`, `ManifestPointer`, and all manifest RPC messages are unchanged.

```protobuf
message CompactionRequest {
  // ... existing fields 1..12 ...
  // CMEK plugin context (e.g., CipherConfigUnsafeEZK) for pooled workers.
  repeated common.KeyValuePair plugin_context = 13;
  // Encryption zone ID for CMEK SST encryption; 0 means plaintext.
  int64 ez_id = 14;
}
```

## Wire Format and Streaming Transfer (`PKSSTENC` V1)

### Narrow Cipher Boundary (`internal/pkindex/cipher.go`, `internal/pkindex/store.go`)

`internal/pkindex` has zero dependency on `internal/util/hookutil`. Instead,
`internal/pkindex/cipher.go` and `internal/pkindex/store.go` define narrow
interfaces and helpers:

- `Cipher`: `GetEncryptor(ezID, collectionID int64) (Encryptor, []byte, error)`
  and `GetDecryptor(ezID, collectionID int64, safeKey []byte) (Decryptor, error)`
- `Encryptor`: `Encrypt(plainText []byte) ([]byte, error)`
- `Decryptor`: `Decrypt(cipherText []byte) ([]byte, error)`
- `CipherScope{EzID int64, CollectionID int64}` with `Enabled() bool`
  (`EzID > 0`)
- `AdaptHookCipher(c hook.Cipher) Cipher`: adapts a Milvus `hook.Cipher` to
  `pkindex.Cipher`, returning `nil` when `c == nil` so fail-closed behavior is
  preserved
- `ScopedStore`: extends `pkindex.Store` with
  `ForScope(scope CipherScope) Store`,
  `WithCipher(cipher Cipher) ScopedStore`, and
  `WithCipherProvider(provider func() Cipher) ScopedStore`
- `ScopeStore(store Store, scope CipherScope) Store`: delegates to
  `ScopedStore.ForScope`; for stores that do not implement `ScopedStore`,
  passes through when `EzID == 0` and returns a fail-closed store returning
  `ErrUnavailable` (`EzID > 0`) or `ErrCorrupted` (`EzID < 0`)
- `EncryptSST` / `DecryptSST`: pure-Go single-pass streaming Seekable
  `PKSSTENC` V1 envelope encoder and decoder (`SSTEnvelopeMagic = "PKSSTENC"`,
  `SSTEnvelopeVersion = 1`, `SSTEnvelopeChunkSize = 1 << 20`,
  `SSTEnvelopeFixedHeaderSize = 34`, `SSTEnvelopeFooterMagic = "PKSSTFTR"`,
  `SSTEnvelopeSeekFooterSize = 28`)

`objstore.Store` implements both `pkindex.Store` and `pkindex.ScopedStore` and
is immutable after construction: `New(cm, opts...)` accepts `WithCipher`,
`WithCipherProvider`, and `WithScope`, while `ForScope`, `WithCipher`, and
`WithCipherProvider` return derived copies safe for concurrent use. StreamingNode
and DataNode bind `hookutil.GetCipher()` via `AdaptHookCipher` and derive
per-index or per-task scoped stores without exposing cipher internals to
callers.

### Envelope Binary Layout (Seekable `PKSSTENC` V1)

An encrypted SST object is written in a single streaming pass (no `io.Seeker`
required) and is natively seekable via its trailing `FrameIndex` and fixed
28-byte `SeekFooter`:

```text
+-------------------------------------------------------------------------------+
| Header (34 + EDEKLen bytes; headerEnd = 34 + uint64(EDEKLen))                 |
|  [0:8]   Magic ("PKSSTENC")  | [8:10]  Version (u16 BE = 1)                   |
|  [10:12] Flags (u16 BE = 0)  | [12:20] EzID (i64 BE)                          |
|  [20:28] PlainFileSize (i64) | [28:32] ChunkSize (u32 BE, writer = 1 MiB)     |
|  [32:34] EDEKLen (u16 BE)    | [34:34+EDEKLen] EDEK (EDEKLen bytes)           |
+-------------------------------------------------------------------------------+
| Frame 0: CipherLen (4B u32 BE) | CipherBytes (CipherLen bytes)                |
+-------------------------------------------------------------------------------+
| Frame 1: CipherLen (4B u32 BE) | CipherBytes (CipherLen bytes)                |
+-------------------------------------------------------------------------------+
| ... (FrameCount frames; 0 frames if PlainFileSize == 0)                       |
+-------------------------------------------------------------------------------+
| FrameIndex (FrameCount * 8 bytes, at offset FrameIndexOffset):                |
|  FrameOffset[0] (8B u64 BE) | ... | FrameOffset[FrameCount-1] (8B u64 BE)     |
+-------------------------------------------------------------------------------+
| SeekFooter (fixed 28 bytes, at [objSize - 28 : objSize]):                     |
|  [0:8]   FrameIndexOffset (u64 BE) | [8:12]  FrameCount (u32 BE)              |
|  [12:14] FooterVersion (u16 BE=1)  | [14:16] FooterFlags (u16 BE=0)           |
|  [16:20] IndexCRC32C (u32 BE, Castagnoli over FrameIndex || SeekFooter[0:16]) |
|  [20:28] FooterMagic ("PKSSTFTR", 8B)                                         |
+-------------------------------------------------------------------------------+
```

| Field | Size | Encoding | Meaning & Validation |
|---|---|---|---|
| `Magic` | 8 bytes | ASCII `"PKSSTENC"` | Identifies an encrypted primary key index SST envelope. |
| `Version` | 2 bytes | `uint16` big-endian | Format version. Must equal `1` in V1. |
| `Flags` | 2 bytes | `uint16` big-endian | Reserved feature flags. Must equal `0` in V1. |
| `EzID` | 8 bytes | `int64` big-endian | Encryption zone ID used to encrypt the file. Must equal `scope.EzID` on download. |
| `PlainFileSize` | 8 bytes | `int64` big-endian | Exact byte length of the plaintext SST (`>= 0`). Verified against cumulative decrypted bytes on download. |
| `ChunkSize` | 4 bytes | `uint32` big-endian | Plaintext chunk size per non-final frame. Writers emit `1 MiB` (`1 << 20`); readers accept `[4 KiB, 1 MiB]` so future workloads can tune chunk granularity without a V2 format break. |
| `EDEKLen` | 2 bytes | `uint16` big-endian | Byte length of `EDEK` (`> 0`). |
| `EDEK` | `EDEKLen` bytes | opaque bytes | Encrypted Data Encryption Key (`safeKey`) returned by `GetEncryptor`. |
| `CipherLen` | 4 bytes | `uint32` big-endian | Byte length of the following ciphertext frame (`> 0`, bounded to `maxSSTEnvelopeChunkSize + 3 MiB` = `4 MiB` to guard against OOM on corrupted lengths). |
| `CipherBytes` | `CipherLen` bytes | opaque bytes | Output of `Encryptor.Encrypt(plainChunk)`. Every non-final frame MUST decrypt to exact `ChunkSize` bytes and the final frame to `PlainFileSize - i*ChunkSize` bytes. |
| `FrameIndex` | `FrameCount * 8` bytes | `uint64` big-endian array | Absolute file offset of each frame's 4-byte `CipherLen` prefix (`FrameOffset[0] == 34 + EDEKLen` when `FrameCount > 0`; empty when `PlainFileSize == 0`). Frame `i`'s byte span is `nextOff - FrameOffset[i]`. |
| `FrameIndexOffset` | 8 bytes | `uint64` big-endian | Absolute file offset where `FrameIndex` begins (`== 34 + EDEKLen` when `PlainFileSize == 0`). |
| `FrameCount` | 4 bytes | `uint32` big-endian | Total frame count (`0` if `PlainFileSize == 0`, else `1 + (PlainFileSize - 1) / ChunkSize`, bounded to `<= math.MaxUint32`). |
| `FooterVersion` / `FooterFlags` | 2 + 2 bytes | `uint16` big-endian | Must equal `1` and `0` in V1. |
| `IndexCRC32C` | 4 bytes | `uint32` big-endian | Castagnoli CRC-32C over the contiguous slice `FrameIndex \|\| SeekFooter[0:16]`. Detects accidental corruption, bit-rot, and truncation of seek metadata (not a cryptographic MAC; per-frame confidentiality and authenticity come from `hook.Encryptor` AEAD). |
| `FooterMagic` | 8 bytes | ASCII `"PKSSTFTR"` | Identifies the trailing 28-byte `SeekFooter`. |

Key format properties:

- **One DEK per SST, single-pass streaming write.** Upload calls
  `GetEncryptor(scope.EzID, scope.CollectionID)` once per SST file, reuses the
  returned `Encryptor` across all chunks while tracking each frame offset, and
  streams `FrameIndex` + `SeekFooter` at the end without requiring `io.Seeker`.
- **Empty SST (`PlainFileSize == 0`) layout.** Emits the `34 + EDEKLen`-byte
  Header, 0 frames, an empty `FrameIndex`, and the 28-byte `SeekFooter` with
  `FrameCount == 0` and `FrameIndexOffset == 34 + EDEKLen` (total `62 + EDEKLen`
  bytes).
- **No fixed ciphertext overhead assumption.** Framing each chunk with
  `CipherLen` accommodates any authenticated encryption expansion (nonce, tag,
  or test cipher framing) without hardcoding AES-GCM overhead.
- **`SSTRef.size` remains the plaintext SST length.** Handover and compaction
  continue recording the local plaintext SST's byte size in `SSTRef.size`. Warm
  start reuse (`sstStore.resolveLocal`) and `sst.OpenReader(...,
  sst.ExpectSize(ref.Size))` continue working with no changes.
- **Native seekability without a V2 migration.** Because `ChunkSize`,
  `FrameIndex`, and `SeekFooter` are part of V1 from day one, future remote
  `OpenReadable` readers (for backfill/dedup range scans and lazy recovery) can
  open V1 SSTs directly via concurrent Head `[0, 4 KiB)` + Tail
  `[objSize - 64 KiB, objSize)` `ReadAt` calls (with fallback reads when
  `34 + EDEKLen > 4 KiB` or `FrameIndex > 64 KiB`, strict geometry/span bounds
  `5 <= nextOff - off[i] <= 4 + maxCipherChunkSize`, and mapping
  `RemoteChunkManager.ReadAt` short reads `len(buf) != requestedLen` to
  `ErrCorrupted`).

### Streaming Upload (`objstore.Store.UploadFile`)

- **`EzID == 0` (plaintext):** Behavior is unchanged; local files stream
  directly to object storage.
- **`EzID > 0` (encrypted):**
  1. Fail closed with `pkindex.ErrUnavailable` if the configured `Cipher` is
     nil.
  2. Stat the local plaintext SST to obtain `PlainFileSize`, validate
     `expectedFrameCount <= math.MaxUint32`, and call
     `GetEncryptor(scope.EzID, scope.CollectionID)` once.
  3. Read the plaintext SST sequentially in 1 MiB (`1 << 20`) chunks and emit
     the `34 + EDEKLen`-byte Header, `[CipherLen][CipherBytes]` frames,
     `FrameIndex`, and 28-byte `SeekFooter`:
     - **Small files (`PlainFileSize <= 16 MiB`):** Pre-size an in-memory
       buffer with `plainSize + EstimateSSTEnvelopeOverhead(plainSize)` and
       upload with exact byte length via `PutObject` (or `cm.Write` on
       non-remote chunk managers).
     - **Large files (`PlainFileSize > 16 MiB`):** Stream encrypted frames and
       trailer to a sibling temporary file (`<basename>.*.enc.tmp`) in the same
       directory as the source SST (which resides under
       `<localStorage.path>/pk_index/` and is already covered by local disk
       encryption), `defer os.Remove` on every exit path, stat the exact
       ciphertext size, and stream via `PutObject` so all object storage
       backends (S3/MinIO, GCS, Azure) receive an exact content length.

### Streaming Download (`objstore.Store.DownloadFile`)

- **`EzID == 0` (plaintext):** Streams the object to the temporary
  `.download-*` file as before, while inspecting the opening bytes and
  rejecting any object that starts with the `"PKSSTENC"` magic with
  `pkindex.ErrCorrupted`.
- **`EzID > 0` (encrypted):**
  1. Fail closed with `pkindex.ErrUnavailable` if the configured `Cipher` is
     nil.
  2. Open a single object stream (`cm.Reader`), parse and strictly validate the
     34-byte Header (`Magic == "PKSSTENC"`, `Version == 1`, `Flags == 0`,
     `header.EzID == scope.EzID`, `PlainFileSize >= 0`,
     `4 KiB <= ChunkSize <= 1 MiB`, `expectedFrameCount <= math.MaxUint32`,
     `EDEKLen > 0`) and `EDEK`.
  3. Call `GetDecryptor(scope.EzID, scope.CollectionID, header.EDEK)`.
  4. Loop reading `[CipherLen][CipherBytes]`, decrypting each chunk, verifying
     exact plaintext length `min(ChunkSize, PlainFileSize - totalPlain)`,
     writing plaintext directly into the `.download-*` temporary file, and
     appending the authenticated frame's offset to `actualOffsets` (never
     preallocating from untrusted header/footer counts).
  5. Stream-verify `FrameIndex` (8 bytes at a time against `actualOffsets[i]`)
     and the 28-byte `SeekFooter` (`FooterMagic`, `FooterVersion`,
     `FooterFlags`, `FrameCount`, `FrameIndexOffset`, and contiguous Castagnoli
     `IndexCRC32C`), then probe for exact `io.EOF` with zero trailing bytes.
     `readFullOrCorrupted` ensures genuine `io.EOF` truncation maps to
     `ErrCorrupted`, while transport errors (including `io.ErrUnexpectedEOF`)
     remain unwrapped for `DownloadFile` to classify as `ErrUnavailable`.
  6. `Sync`, close, and atomically `Rename` the temporary file to the target
     local path, then `syncDir`. Any error removes the temporary file via
     `defer os.Remove`.

`objstore.Store.ReadObject` (used for manifest bodies) remains plaintext and is
unaffected by `ForScope`.

## Error Classification and Fail-Closed Invariants

The primary key index distinguishes transient key/KMS unavailability from
permanent ciphertext corruption or downgrade mismatches using its existing
error categories in `internal/pkindex/errors.go`:

| Failure Source | Category | Runtime Behavior Across Roles |
|---|---|---|
| `GetEncryptor` / `GetDecryptor` error, nil cipher when `EzID > 0`, KMS throttling, `ErrKmsKeyInvalid`, missing local EZ | `pkindex.ErrUnavailable` | **StreamingNode handover:** exponential backoff retry; writes no plaintext and does not advance `LastAcked`.<br>**StreamingNode cold-start `installTask`:** returns `nodescheduler.ErrDelay`, retrying only that index without calling pchannel-wide `OnFatal`.<br>**DataCoord compaction dispatch:** fails the task immediately on encryption-context error (matching `Mix`/`L0` compaction) to release its `Inspector` concurrency slot into a short cooldown (`keyUnavailableCooldown=20s`) so revoked databases cannot starve healthy databases cluster-wide (`ManifestDropped` also cancels queued `Init` tasks immediately; non-retryable metadata errors fail with `failureCooldown`).<br>**DataNode compaction execution:** fails as retriable (`ServiceUnavailable`) so coordinator retries later. |
| Bad magic (encrypted table reading plaintext or plaintext table reading `"PKSSTENC"`), unsupported `Version`/`Flags`, `header.EzID != scope.EzID`, `Decrypt` authentication/tamper failure, truncated header/chunk, trailing garbage bytes, `totalPlain != PlainFileSize`, missing S3 object | `pkindex.ErrCorrupted` | **StreamingNode recovery / handover:** triggers `OnFatal` and marks vchannel for cold-start wipe (periodic manifest refresh logs best-effort warn).<br>**DataNode compaction:** fails as non-retriable (`DataIntegrity`), placing the vchannel into cooldown. |
| Local file open/stat/read/write/sync/rename failure (including `.enc.tmp` and `.download-*`) | `pkindex.ErrIO` | Retried according to existing local I/O rules in handover and compaction. |
| Remote object storage transport errors | Existing `pkindex.MarkRemote` rules | Transient errors map to `ErrUnavailable`; permanent store errors (`IoPermissionDenied`, `IoBucketNotFound`, `IoInvalidCredentials`, `IoEntityTooLarge`, etc.) retain their `merr` codes. |

### Fail-Closed Invariants

1. **Cold-start KMS revocation isolation (and dirty handover boundary).** Every
   key-resolution, missing-plugin, or KMS-revocation failure during
   `DownloadFile` MUST be marked `pkindex.ErrUnavailable` and NEVER
   `pkindex.ErrCorrupted`. In `installTask.Execute`
   (`internal/streamingnode/server/pkindex/recovery_install_task.go`), `IsFatal`
   treats `ErrCorrupted` as fatal (calling pchannel-wide `OnFatal`), whereas
   `ErrUnavailable` returns `nodescheduler.ErrDelay`. Keeping key errors in
   `ErrUnavailable` guarantees that an **idle** database with a revoked KMS key
   retries only its own install task while healthy databases on the same
   pchannel finish WAL open and keep operating normally. Conversely, if a
   database has **dirty unflushed writes** when its key is revoked, its
   handover fails closed and holds back `LastAcked`, which holds back the
   shared pchannel WAL checkpoint (WAL retention grows and pchannel writes may
   eventually be backpressured or rejected until the key is restored—matching
   existing CMEK dirty segment flush semantics).
2. **No silent plaintext fallback and immediate slot release on DataCoord/DataNode.**
   For any collection with `ezID > 0`, DataCoord MUST obtain a valid
   `plugin_context` containing `cipher.ezk` before allocating output IDs or
   calling `CreatePKIndexCompaction`. In `CreateTaskOnWorker`, matching
   `Mix`/`L0` compaction, any encryption-context resolution failure fails the
   task immediately so `onTerminal` releases its `Inspector` concurrency slot:
   transient key/KMS unavailability or missing `plugin_context` for positive
   `ezID` enters a short `keyUnavailableCooldown` (`20s`), while non-retryable
   metadata errors (`ErrCollectionNotFound`, `ErrParameterInvalid`,
   `ErrServiceInternal`) and negative `ezID` use `failureCooldown`;
   `Inspector.ManifestDropped` also cancels queued `Init` tasks immediately on
   index drop. On DataNode, `CreateTask` for `taskcommon.PKIndexCompaction`
   rejects negative `ez_id`, calls `hookutil.RegisterEZsFromPluginContext` when
   `plugin_context` is non-empty, and rejects the RPC immediately on
   registration failure or when `ez_id > 0` without a populated `cipher.ezk`.
   Disk admission (`Executor.reserveDiskLocked`) also reserves
   `min(inputBytes, TargetFileSize)` plus envelope overhead when `ez_id > 0` to
   account for the temporary `*.enc.tmp` upload file. During execution,
   `task.run` binds `pkindex.ScopeStore(store, pkindex.CipherScope{EzID:
   req.GetEzId(), CollectionID: req.GetCollectionId()})`, refusing to read or
   write plaintext whenever `EzId > 0`.
3. **Bidirectional downgrade and cross-tenant protection.** Downloading with
   `EzID == 0` rejects any object beginning with `"PKSSTENC"` (`ErrCorrupted`),
   preventing a misconfigured plaintext reader from consuming encrypted SSTs.
   Downloading with `EzID > 0` rejects any object lacking a valid `"PKSSTENC"`
   header or whose `header.EzID` differs from `scope.EzID` (`ErrCorrupted`),
   preventing plaintext downgrade and cross-zone misreads. On StreamingNode,
   `Recovery.openIndex` validates `cipher.ezID` strictly via
   `parseCollectionEzID` (rejecting malformed, non-positive, or duplicate
   entries with `ParameterInvalid`) so corrupted schema properties cannot
   silently downgrade an encrypted collection to `EzID == 0`. Any negative
   `EzID` is rejected as `ErrCorrupted` in `objstore` / `ScopeStore` (and
   rejected synchronously at dispatch and RPC entry).

## Component Integration

Because local disk storage relies on unified local disk encryption and
manifests remain plaintext, `internal/pkindex/{codec,sst,engine,dedup}` and
`internal/datacoord/pkindex/{manifest,gc}` require zero code changes. Both
StreamingNode and DataNode wire `hookutil.GetCipher()` lazily through
`WithCipherProvider`, so startup and plaintext collections never trigger
`hookutil.InitOnceCipher()`.

| Component | Key Files | Responsibilities |
|---|---|---|
| **Proto** | `pkg/proto/pkindex.proto`, `pkg/proto/pkindexpb/pkindex.pb.go` | Add `plugin_context` (13) and `ez_id` (14) to `CompactionRequest`. |
| **Core Cipher & Store** | `internal/pkindex/cipher.go`, `internal/pkindex/store.go`, `internal/pkindex/objstore/store.go` | Define narrow `Cipher`/`Encryptor`/`Decryptor`/`CipherScope`/`ScopedStore` types and `AdaptHookCipher`/`ScopeStore`/`EncryptSST`/`DecryptSST`; implement `PKSSTENC` V1 streaming upload/download, downgrade checks, and error classification in immutable `objstore.Store`. |
| **StreamingNode** | `internal/streamingnode/server/pkindex/{open,recovery,index,handover}.go` | Wire lazy `defaultCipherProvider()` via `ScopedStore.WithCipherProvider` in `Open`; strictly parse `ezID` via `parseCollectionEzID` in `Recovery.openIndex` (covering both `VChannelMeta.CollectionInfo.Schemas` on recovery and `VChannelState.Schema` on live create, failing closed with `ParameterInvalid` on malformed/non-positive/duplicate entries); store `EzID` on `IndexSpec`/`Index`, bind `sstStore.remote` via `pkindex.ScopeStore`, and upload through `idx.sstStore.remote.UploadFile` in `Index.upload`. |
| **DataCoord** | `internal/datacoord/pkindex/compaction/{task,inspector,table}.go`, `internal/datacoord/pkindex_service.go` | Inject `PluginContextProvider` callback wired to `(*Server).pkindexPluginContext` into `pkcompaction.New`; resolve `ez_id` and `plugin_context` (`cipher.ezk`) in `CreateTaskOnWorker` before output ID allocation; fail immediately on any encryption-context error (releasing the `Inspector` slot into `keyUnavailableCooldown` for transient key unavailability or `failureCooldown` for non-retryable metadata errors/negative `ez_id`), and cancel queued `Init` tasks in `ManifestDropped`. |
| **DataNode** | `internal/datanode/services.go`, `internal/datanode/pkindex.go`, `internal/datanode/pkindex/compaction/{store,executor,task}.go` | Validate `ez_id`, call `hookutil.RegisterEZsFromPluginContext`, and reject missing `cipher.ezk` for `ez_id > 0` in `CreateTask`; attach lazy `objstore.WithCipherProvider` in `initializePKIndexStore`; forward `pkindex.ScopedStore` through `timedStore`, reject `ez_id < 0` in `Executor.Create`, and bind `pkindex.ScopeStore` in `task.run`. |

## Out of Scope / Non-Goals

- **Encrypting object storage manifests.** Manifests remain plaintext
  control-plane metadata to preserve multi-tenant pchannel recovery isolation,
  pre-commit `checkRunEdit` validation, and KMS-independent GC.
- **Remote `OpenReadable` / Range GET reader.** While `PKSSTENC` V1 natively
  includes `ChunkSize`, `FrameIndex`, and `SeekFooter` on disk so no V2 format
  migration is needed, the remote `objstore.OpenReadable` reader itself is
  deferred to the follow-up remote `sst.Reader` / backfill PR.
- **Changes to the `hook.Cipher` plugin interface or C++ cipher plugin.** This
  design reuses the existing Go `hook.Cipher` interface as-is.
- **Local disk encryption.** Local Pebble files under
  `<localStorage.path>/pk_index/` are already covered by unified local disk
  encryption; encrypting individual local SSTs is out of scope.
- **Key rotation re-encryption of existing SSTs.** Existing SSTs store their
  per-file `EDEK` in the `PKSSTENC` header and remain readable as long as the
  encryption zone's key history can unwrap prior `EDEK`s; background
  re-encryption is outside this scope (compaction naturally rewrites outputs
  with fresh `EDEK`s).

## Test Plan

### Unit Tests

- **`internal/pkindex` & `internal/pkindex/objstore`:**
  - `PKSSTENC` V1 roundtrip for empty files, single-chunk files, multi-chunk
    files crossing the 1 MiB boundary, and large files (`> 16 MiB`) exercising
    the `.enc.tmp` upload path and verifying temp-file cleanup on success and
    error.
  - Corruption and downgrade checks: plaintext read with `EzID > 0`, encrypted
    read with `EzID == 0`, `header.EzID != scope.EzID`, unsupported version or
    flags, truncated header/chunk, tampered ciphertext, trailing bytes after
    last chunk, and `PlainFileSize` mismatch all map to `pkindex.ErrCorrupted`.
  - Key-error classification: nil cipher, `GetEncryptor` failure, and
    `GetDecryptor` failure (including `ErrKmsKeyInvalid`) map to
    `pkindex.ErrUnavailable`.
  - `ReadObject` remains plaintext unaffected by `ForScope`.
- **StreamingNode (`internal/streamingnode/server/pkindex`):**
  - Strict `ezID` extraction from both `VChannelMeta` (recovery) and
    `VChannelState` (live `CreateIndex`) for encrypted and plaintext
    collections, plus fail-closed rejection (`ParameterInvalid`) of malformed,
    non-positive, and duplicate `cipher.ezID` properties.
  - Encrypted handover upload and recovery download roundtrip.
  - Fail-closed handover when cipher/key is unavailable (`ErrUnavailable`: no
    plaintext uploaded, `LastAcked` does not advance).
  - Multi-tenant shared pchannel isolation: an encrypted index whose KMS key is
    revoked (`ErrUnavailable`) returns `nodescheduler.ErrDelay` in cold-start
    `installTask` without calling `OnFatal` and without blocking a healthy
    database on the same pchannel.
- **DataCoord & DataNode (`internal/datacoord/pkindex/compaction`,
  `internal/datanode/pkindex/compaction`):**
  - DataCoord populates `ez_id` and `plugin_context` for encrypted collections
    and leaves them empty for plaintext collections; fails immediately on any
    encryption-context resolution error (releasing the `Inspector` slot into
    `keyUnavailableCooldown` for transient key unavailability / missing
    `plugin_context` and `failureCooldown` for `ErrCollectionNotFound`,
    `ErrParameterInvalid`, `ErrServiceInternal`, or negative `ez_id`);
    `ManifestDropped` cancels queued `Init` tasks immediately.
  - DataNode encrypted compaction roundtrip (encrypted inputs -> local merge ->
    encrypted outputs with valid `PKSSTENC` headers).
  - DataNode Fail-Closed behavior when `req.EzId > 0` and cipher is nil or EZ
    registration fails.

### Integration Tests (`tests/integration/cmek/pkindex_cmek_test.go`)

- **End-to-end at-rest encryption:** Create a CMEK-enabled database and a
  collection with a `KV` (`unique=true`) primary key index on a `VarChar`
  primary key, insert distinctive sentinel keys, trigger handover and
  compaction, verify deduplication semantics (insert/upsert/delete) before and
  after compaction, and scan raw bytes of every object under
  `pk_index/.../sst/` to assert that every SST begins with `"PKSSTENC"` and
  contains zero plaintext sentinel bytes.
- **Plaintext regression:** Verify a plaintext database with a primary key
  index functions unchanged and produces SSTs without `"PKSSTENC"` headers.
- **Key propagation and Fail-Closed recovery:** Verify compaction succeeds via
  `PluginContext` propagation on a worker without pre-cached EZs, and verify
  Fail-Closed blocking and clean recovery when key retrieval fails on
  StreamingNode handover or DataCoord compaction dispatch.
