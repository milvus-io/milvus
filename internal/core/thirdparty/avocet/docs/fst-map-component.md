# FST map component

This component, published through `avocet/extension/fst_map.h`, implements the BurntSushi/fst 0.4.7 byte-to-uint64 map
format in C++. It is adapted from [Milvus PR #53526](https://github.com/milvus-io/milvus/pull/53526),
commit `59b04a65fa717c9851780b77052d1032fcf4899b`,
`internal/core/src/textindex/fst/text_fst.cpp`. The source retains its MIT notice.
Resident byte builders can now select it through `BuildSpec`; actual kind 6 is
described in fst-directory-format.md. Milvus build
parameter wiring and performance comparison remain separate work.

The port keeps the bounded two-way, 10,000-bucket deduplication registry,
common-byte labels, implicit final state, one-transition/next-node encodings,
reversed transition arrays and 256-byte direct index above 32 transitions.
Output prefixes are factored onto transitions. Values need not be monotonic.
The public component supports empty and arbitrary binary keys; logical UTF-8
validation belongs to its future dictionary adapter.

`BuildFstMap` borrows strictly increasing distinct keys only during the call and
returns owned serialized bytes. This interface takes a span. For a single-pass source and file-backed output,
use `AppendFstMap` from `avocet/extension/fst_builder.h`. Registry/key/output
allocations are not a global build memory limit.

`FstMapView` borrows immutable bytes, including mmap-backed storage. Open verifies
the masked CRC32C and node structure, including backward node-boundary targets,
ordered transition labels and direct-index consistency. A transient bitset costs
roughly one eighth of the encoded node section and is charged to supplied scratch;
no node array or scratch is retained. Header term count is checksummed, not
recomputed from the DAG; the future engine adapter must reconcile it with its
metadata records. Exact lookup does not allocate. Path output overflow is rejected.

The ordered cursor seeks its lower bound directly and traverses shared nodes
without recursion. Its stack and current key use supplied scratch proportional
to key depth. Returned key views expire on the next cursor operation or destruction.
Open, build, lookup and traversal support cancellation. Known corrupt bytes report
`DataFormatBroken`; unknown format/type reports `Unsupported`; internal build
contract violations report `UnexpectedError`; allocation/budget failures report
`InsufficientResource`. Existing typed resource/cancellation errors pass through.

## Independent fixture

The test includes the exact output of Rust `fst = "=0.4.7"`:

```rust
let mut builder = fst::MapBuilder::memory();
let pairs: &[(&[u8], u64)] = &[
    (b"", 99), (b"a", 0), (b"abc", u64::MAX), (b"abd", 256),
    (b"b", 7), (b"b\0", 3), (&[255], 1),
];
for &(key, value) in pairs { builder.insert(key, value).unwrap(); }
let bytes = builder.into_inner().unwrap();
let map = fst::Map::new(bytes.clone()).unwrap();
map.as_fst().verify().unwrap();
for &(key, value) in pairs { assert_eq!(map.get(key), Some(value)); }
println!("{:?}", bytes);
```

The C++ test reads these bytes and requires its own writer to emit identical bytes.
Additional tests cover 6,000 deterministic random binary keys/values, 131,073-byte
keys, branching thresholds through 256, independent map lookup/cursor/lower-bound
oracles, pre-cancel and allocation-triggered cancellation, each builder allocation
failing in turn, zero scratch budgets, checksum/header/truncation failures and
checksummed single-byte payload mutations ending at a protected page.

## Verification, 2026-11-23

- Lookup/count RED: stub failed with `FST term count differs`.
- Cursor RED: stub failed with `FST ordered cursor differs`.
- Final Release component test: passed, 0.16 s CTest total.
- Final ASAN/UBSAN/LSAN component test: passed, 1.23 s CTest total.
- The first cancellation injection incorrectly intercepted ordinary `new` for
  PMR allocations; it was corrected to use the existing traced memory resource.
  This was a test-harness issue, not an engine cancellation result.
- Audited explicit error construction in this new source; there are no remaining
  standard `runtime_error`/`logic_error` throws or catch-all category rewrites.
- No Milvus Reader, on-disk engine selector, integration or performance result is
  claimed by this component change.

Evidence: `~/.cache/avocet-evidence/avocet-alternate-fst/` (upstream source,
independent Rust fixture generator, RED/GREEN and final sanitizer logs).

## Dictionary metadata adapter

`FstDictionaryData` now encodes independently readable metadata records followed
by the FST bytes. The caller supplies the metadata extent, term count and posting/
position domain when opening; the engine's FST directory supplies these values.
Each record is canonical unsigned base-128 varints:

1. Document frequency, nonzero and at most the document count.
2. Singleton docID for DF=1, otherwise absolute posting-component offset.
3. Absolute position-component offset, present only for positioned dictionaries.

FST outputs are record byte offsets. A singleton's BlockTree encoder pointer
state is not stored; it is decoded as zero because query code never dereferences
it. Other posting/position metadata matches BlockTree. Actual posting/position
bytes are neither created nor changed by this adapter. Whole-component integrity
must cover the metadata section too; the FST's own checksum covers only FST bytes.

Open traverses actual FST terms, reconciles header count with actual count, and
requires each output to identify the next complete metadata record. Aliases,
gaps, trailing metadata and invalid component/document bounds are rejected.
Logical-key validation can be supplied by the owning byte dictionary. Validation
uses temporary charged cursor storage; the view retains only borrowed bytes and
domain scalars. Range filters run before descriptor decoding. Predicate callbacks
that request cancellation cannot cause a successful term return.

The adapter test compares about 2,000 deterministic binary keys against BlockTree
with/without positions, including 100 ranges per mode. Separate manually formed
metadata fixtures cover bad offsets, DF/docID/component bounds, truncated and
trailing records, empty/singleton dictionaries and a falsely checksummed term count.
The false-count fixture explicitly opens successfully as an FST map first, proving
that dictionary reconciliation, rather than CRC rejection, catches it. Every PMR
allocation during open is failed in turn; cancellation is injected in logical-key
validation and a range predicate. The predicate test failed before the missing
post-callback cancellation check was added.

Final combined component verification: Release 2/2 passed (0.23 s),
ASAN/UBSAN/LSAN 2/2 passed (1.94 s). Logs are `dictionary-final4-*.log` in the same
evidence directory. This is still component verification, with no Reader or
performance claim.

## Public component composition

`avocet::extension::{FstMapEntry, BuildFstMap, FstMapView}` expose the existing
implementation. Internal callers use aliases; wire bytes, validation, cursor
layout and allocation behavior are unchanged. Consumers must rebuild with the
new C++ headers/library. The public map has no posting decoder dependency: values
are arbitrary uint64 values whose meaning belongs to the consuming backend.

The public-header-only registered backend fixture uses either its original int16
dictionary or this map, independently combined with either its private posting
format or the shared `avocet.postings` codec. Its FST adapter uses a two-byte key
and value zero for its sole metadata record. That adapter is deliberately named
`private.fst.dictionary`; it is not the production `avocet.bytes.fst` container.
The fixture tests synchronous/asynchronous reopen, present/absent key lookup,
CRC failure, and querying a View after releasing the external Index reference.
The index owns both encoded FST bytes and the map view borrowed by its query View.

This demonstrates component reuse inside a registered backend. The fixture still
writes its components explicitly rather than implementing a generic index Builder.
It does not replace shared query composition. Incremental map construction is
available separately through `AppendFstMap`.

## Public production metadata adapter

`avocet/extension/fst_dictionary.h` now exposes `BuildFstDictionary` and
`FstDictionaryView`, with shared value types in `dictionary_terms.h` and filter
contracts in `key_filter.h`. These are the existing production implementations,
not a second metadata codec. The production directory/container remains separate.

`DictionaryDomain` supplies document count, posting-component bytes and optional
position-component bytes. `DictionaryTermMetadata` supplies document frequency,
a posting-component byte offset for non-singletons, an inline docID for singletons,
and an optional position-component byte offset. The singleton encoder pointer
state is not persisted and decodes as zero. A missing position extent means an
unpositioned dictionary; all records must agree with the domain's position mode.
FST outputs identify byte offsets within the dictionary's metadata section.
The backend retains the returned metadata extent and term count when publishing
its directory or envelope metadata. The generic envelope does not infer them.

Dictionary build/open validates counts and component bounds without inspecting
posting or position payload bytes. Thus the same dictionary codec can describe
several posting codecs, provided their record boundaries and metadata agree.
The backend supplies the corresponding posting decoder; format registration must
reject incompatible combinations. This is not automatic format negotiation.

Construction reconciles every map entry and record, using temporary charged
scratch; the resulting view borrows immutable dictionary bytes and their pin.
A range cursor additionally borrows its view, bound strings, context and scratch.
Its returned key expires on mutation/movement/destruction. Returned scalar metadata
is owned by value. The FST adapter uses KeyFilterResult.matched; rejected-prefix
hints are optional optimizations and do not skip FST branches in this adapter.

A public-header-only consumer pairs the actual metadata adapter with either the
shared compressed posting codec or a fixture's raw uint32 docID array. It checks
singleton inlining, binary/empty keys, exact and bounded lookup, ordered traversal,
filtering, and metadata with/without position offsets. It links only base Avocet.
The fixture does not decode position payloads or establish performance/resource
budgets for a full backend. Incremental construction and shared L1/L3 composition
remain separate work.

## Streaming map construction

`AppendFstMap(payload, next, context)` consumes strictly increasing distinct keys
once. The synchronous callback returns an optional entry; nullopt ends input. Its
key may reuse a buffer and must remain valid until the next callback. The function
borrows the payload exclusively and returns its appended byte range without sealing.
The callback must not mutate that payload. Non-appendable payloads and cancellation
are rejected before calling the source.

The vector and streaming paths share the node encoder. Streaming output uses a
4 KiB buffer and incremental CRC32C; node addresses and the checksum are relative
to the returned FST range, excluding any payload prefix. Anonymous-file payloads
add their own 64 KiB write buffer. Registry transitions and unfinished key paths
consume additional memory, so these buffer sizes are not a whole-builder limit.
Heap payloads still retain their complete output.

Failure aborts an appendable payload and prevents Seal/Bytes. Typed callback and
I/O errors retain their category; bad_alloc becomes InsufficientResource. Discard
the consumed source after failure. Supplying an already sealed payload fails without
changing its previously sealed bytes.

Public-only tests compare heap/file output byte-for-byte with the vector writer,
reuse input key storage, append after a prefix, and reopen/look up/traverse all
entries. Failure tests cover invalid order, duplicate keys, source exceptions,
cancellation, allocation, EIO and ENOSPC.

The shared dictionary writer batches metadata into the output payload and calls
`AppendFstMap` on that same payload. `BuildFstDictionary` is its heap-vector adapter. A second
pass over its existing term span computes metadata offsets, eliminating the
complete FstMapEntry array and separate encoded FST vector. Metadata batches use
at most 64 KiB plus one record (at most 30 bytes). The final dictionary remains an
owned heap vector required by the existing API; source terms, registry and output
capacity remain outside this batching limit. The output vector can retain geometric
growth capacity; the owner continues to account for capacity, not just used bytes.
No net peak-memory or throughput improvement has been measured. A single-pass dictionary source still requires further integration. Caller-owned
and production file output are described below.

The dictionary test reconstructs the previous metadata-plus-vector-map layout for
12,000 generated binary keys, with and without positions, and requires identical
bytes. Positioned metadata crosses the batch boundary. Existing empty/singleton,
invalid-domain, reader-validation and Resident engine tests remain applicable.

## Caller-owned dictionary output

`avocet/extension/fst_dictionary_builder.h` provides `AppendFstDictionary` for a
caller-owned BuildPayload. `BuildFstDictionary` delegates to this implementation
and transfers its heap bytes, preserving the existing API. Backends can instead
choose an anonymous file without changing dictionary encoding.

The returned FstDictionaryRegion contains a payload-relative byte range and the
metadata length within that range. FST outputs remain metadata offsets relative
to this dictionary, excluding any preceding payload bytes. The caller supplies
that subrange, metadata length, term count and domain to FstDictionaryView. The
operation does not Seal; additional dictionaries/components can be appended.
Keep the sealed owner/pin alive while views and cursors borrow its bytes.

The input term span and keys are borrowed throughout the synchronous call, and
must remain unchanged across both passes. The payload is exclusively borrowed.
Any failure aborts appendable output, including metadata validation/allocation,
FST encoding, cancellation and I/O. Typed errors retain their category; bad_alloc
becomes InsufficientResource. A sealed target is rejected and remains unchanged.
File output buffers are bounded, but input terms and FST registry/path storage
are not bounded by those buffer sizes. Sealing maps the file; the existing payload
accounting conservatively counts mapped pages.

Public-only tests append heap/file dictionaries after a prefix and an empty map,
move the sealed owner, and check exact bytes plus all point lookups and traversal.
Failure tests cover invalid metadata/duplicate keys/cancellation and rejection of
sealed output. File fault injection covers EIO and ENOSPC while writing metadata.
The production ByteDictionary FST owner now calls the append interface directly.
It uses the existing payload directory for anonymous-file storage, or heap storage
when that directory is empty. Inline dictionaries still use their inline layout.
Other dictionary formats retain their existing vector owners without an extra copy.
The encoded dictionary is sealed before the view borrows it; owner moves retain
byte addresses. MemoryUsage counts mapped pages for file payloads and capacity for
vectors/heap payloads. The file is disposable build storage, not a new manifest
artifact, durable publication protocol or query cache.

FST source terms and its deduplication registry/key paths still consume memory.
This change does not establish a whole-build memory cap. File create/write/map
failures and cancellation can now originate from dictionary output as well as
postings/positions; they propagate with the existing BuildPayload categories.


Production-owner tests build 50,000 singleton terms so postings are empty and
file faults originate from the FST dictionary. They compare heap/file dictionary
and directory bytes, check the anonymous file extent, move construction/assignment,
all lookups, and file-descriptor release. Injected failures cover file creation,
EIO/ENOSPC writes, mapping allocation and cancellation after mapping. Merged-run
coverage compares all components after the original runs/keys disappear, including
empty/inline/non-inline dictionaries, binary/UTF-8 keys, UTF-8 positions and long
keys. Other dictionary-format tests remain part of regression verification.
