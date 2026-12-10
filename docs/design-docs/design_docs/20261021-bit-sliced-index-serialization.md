# MEP: Serialize and reload the bit-sliced index

- **Created:** 2026-10-21
- **Author(s):** @IceCoooola
- **Status:** Under Review
- **Component:** Index (segcore, `internal/core/src/index/scalar/bsi/`)
- **Related Issues:** #53832 (this stage); #53831 (the kernel, previous stage)
- **Released:** N/A

## Summary

Persist the Int32 bit-sliced index (BSI) kernel from #53831 and load it back
without changing its comparison semantics. The index is written to the packed
V3 index file through `storage::IndexEntryWriter`, the way the other V3-only
scalar families (FM-index) are: the format metadata goes into the file's
metadata entry with `PutMeta`, and the existence bitmap and each slice are one
entry each. Loading is built on `RunPackedIndexLoad`, Milvus's packed load
framework: a plan step validates the metadata and the directory and
preallocates the bitmaps, the framework streams every entry straight into its
bitmap, and a finish step rebuilds the kernel through a validating factory.
There is no V1/V2 representation. Round trips preserve the exact words;
inconsistent metadata, a missing or wrongly sized entry and an unsupported
version fail with a clear error before any payload is read, and a payload
that breaks the encoding fails after it has been read, before any query.

## Scope

In scope:

- `BitSlicedIndexArtifact<T>`, a `storage::Artifact` that owns a built
  `BitSlicedIndex<T>` and writes it to a `storage::IndexEntryWriter`. Its
  `Serialize(storage::FileSink&)` overload rejects legacy serialization.
- `LoadBitSlicedIndex<T>`, which reloads an index from a `PackedIndexSource`
  through `RunPackedIndexLoad`, with a plan step and a finish step that are
  internal to the artifact's translation unit.
- `BitSlicedIndex<T>::State` and `BitSlicedIndex<T>::FromState`, the
  kernel-side description of its persisted state and the factory that
  validates it.
- Format version 1, for `int32_t` only.
- Unit tests for round trips through the real packed writer and both packed
  readers, and for every rejection.

Out of scope (later stages, see Future Work):

- A builder in `BuilderRegistry`, a loader in `LoaderRegistry`, an index type
  or any user-visible way to create the index. The packed index file and its
  load framework are reused as the issue asks; no new persistence protocol
  is introduced.
- `IIndexReaderBase`, caps, mmap-backed loading, and the other integer widths.

## Motivation

Issue #53832 asks for the agreed BSI representation to be persisted so that a
built index can be reloaded, with exact results preserved and corrupt or
incompatible data rejected clearly. Without a persisted form the kernel from
#53831 can only live for the lifetime of the process that built it, which
rules out the sealed-segment build/upload/load lifecycle every other scalar
index follows.

## Public Interfaces

None that users or other components can observe. This PR changes no API,
proto, SDK, configuration, metric or query behaviour.

Internally it adds, in `internal/core/src/index/scalar/bsi/`:

- **`BitSlicedIndexArtifact<T>`** (`BitSlicedIndexArtifact.h`), a
  `storage::Artifact` constructed from a `BitSlicedIndex<T>`.
  `Serialize(storage::IndexEntryWriter&)` writes the layout below;
  `Serialize(storage::FileSink&)` throws, as `FmIndexArtifact`'s does.
  `Index()` borrows the owned index, so a caller that needs to query after
  persisting can do so without a reload.
- **`LoadBitSlicedIndex<T>(PackedIndexSource&, LoadOptions, OpContext*)`**,
  which runs `RunPackedIndexLoad<std::unique_ptr<BitSlicedIndex<T>>>` with
  the family's plan and finish steps and returns the framework's task. The
  two steps are not part of the header: the next stage's `LoaderRegistry`
  entry will not reuse their signatures as they are (its `create` needs
  metadata validation without preallocating bitmaps, and its storage
  translator can `co_await LoadBitSlicedIndex` and wrap the result), and
  exposing the finish step would expose the private type behind the plan's
  `load_context`.
- **`bsi_format`**, the metadata keys, entry names, version and value-kind
  constants of the layout.
- On the kernel, **`BitSlicedIndex<T>::State`**, **`FromState(State)`**,
  **`ExistenceWords()`** and **`SliceWords(i)`**. `FromState` is the only
  way to build an index from parts, and it rejects parts that break the
  encoding invariants. The two accessors return `std::span<const uint64_t>`
  rather than the bitmaps: a `TargetBitmap`'s const `view()` can still write
  through it, and the index is immutable.

Only `T = int32_t` is instantiated, as for the kernel.

## Design Details

### Persisted state

The kernel's state is `(num_rows, min, max, existence, slices[0..k))`, with
`k = bit_width(max - min)`. The valid count is not stored: it is the popcount
of the existence bitmap. `max` is stored because `k` only bounds it. When
there are no valid rows, `min = max = 0` and `k = 0`, which is what the
constructor produces for that input, so an empty or all-NULL index round
trips to an identical state.

### Layout (version 1)

The format metadata is written with `IndexEntryWriter::PutMeta`, into the
packed file's metadata entry, where `IndexEntryReader::Open` decodes it
together with the entry directory before any payload is read:

| Key               | Value                                                     |
|-------------------|-----------------------------------------------------------|
| `bsi_version`     | `1`                                                       |
| `bsi_value_kind`  | `1` (`kSignedInteger`)                                    |
| `bsi_value_bits`  | Width in bits of the value type: 8, 16 or 32              |
| `bsi_slice_count` | `k = bit_width(max - min)`: 0 with no valid rows or one distinct value |
| `bsi_num_rows`    | Rows, including NULL rows                                 |
| `bsi_min`, `bsi_max` | Bounds over valid rows; both 0 when there are none     |

Every key is prefixed with `bsi_`. The packed loader infers a family from
otherwise unlabelled metadata by its key names
(`FamilyFromPhysicalMetaKeys` in `IndexTypeAdapter.cpp`), and a bare
`version` is the sorted family's key; a prefix keeps a BSI file from being
taken for one.

The payload is `1 + k` entries:

| Entry           | Content                                                                                |
|-----------------|----------------------------------------------------------------------------------------|
| `bsi_existence` | The existence bitmap as `ceil(num_rows / 64)` 64-bit words                             |
| `bsi_slice_NN`  | Slice `NN` (two decimal digits, `00 <= NN < k`), the same size as the existence bitmap |

Bitmap words are the kernel's in-memory words (row `r` is bit `r % 64` of
word `r / 64`, bits past `num_rows` in the last word are 0), so each bitmap
is handed to the writer as it is and loading needs no bit-level transcoding.
Words are in host byte order, like the numeric keys of the bitmap family;
Milvus runs on little-endian hosts only, and the loader asserts it at
compile time.

The value kind (`kSignedInteger`) and width are recorded so that an artifact
written for one instantiation is never decoded by another, and so that a
future kind (unsigned, for example) cannot be mistaken for a signed one of
the same width. `int8_t` and `int16_t` would record 8 and 16 and, once
instantiated, load through the same code.

### Serialization

`BitSlicedIndexArtifact<T>::Serialize(storage::IndexEntryWriter&)` puts the
seven metadata values and writes every bitmap from its own words, so
serialization copies no bitmap. `Serialize(storage::FileSink&)` throws
`UnexpectedError`: the index is a new family with no legacy artifacts to stay
compatible with, up to 33 separate entries are a poor fit for V1/V2 object
storage, and a sink is chosen by the caller from the storage generation it
builds for, so reaching the overload is a caller bug. This is how the FM-index
rejects it.

### Bounded loading on `RunPackedIndexLoad`

`RunPackedIndexLoad` runs a packed load in three steps: it calls the family's
plan function with the directory and the metadata, streams every planned
entry into the destination the plan names (a `MemoryEntryTarget` here),
and calls the family's finish function once every entry has been read. It
owns cancellation, priorities and the sync/async transport
(`IndexEntryReader` or `AsyncIndexEntryReader`), so the BSI code never
reads an entry itself.

The plan step reads no payload and, in this order:

1. Decodes `bsi_version`. A missing value, or one that is not a non-negative
   integer, is `DataFormatBroken`; any value but 1 is `Unsupported`, before
   anything else is looked at, so a later version with other keys is still
   reported as another version rather than as corruption.
2. Rejects a `bsi_value_kind` other than `kSignedInteger` or a
   `bsi_value_bits` other than `8 * sizeof(T)` with `Unsupported`.
3. Decodes `bsi_num_rows`, `bsi_slice_count`, `bsi_min` and `bsi_max`. Each
   must be present and a JSON integer of the right sign; an unsigned value
   past `int64_t` is rejected rather than wrapped.
4. Rejects a `bsi_num_rows` above what a `TargetBitmap` can be sized for
   (`BitSlicedIndex<T>::kMaxRows`, `SIZE_MAX - 63`; the allocator rounds the
   bit count up to whole words, and that sum must not wrap), bounds outside
   the range of `T` in either
   direction before the cast to `T` (a bound that would wrap back into range
   would otherwise pass as a consistent index), `min > max`, bounds the row
   count alone rules out (non-zero bounds with no rows, `min != max` with
   one row), and a `bsi_slice_count` other than `bit_width(max - min)`,
   which also caps it at `kMaxSlices`.
5. Walks the directory: every entry named `bsi_*` must be `bsi_existence`
   or a declared `bsi_slice_NN`, so the metadata and the payload agree;
   entries with other names belong to the envelope and are ignored. Then
   `bsi_existence` and each declared slice must exist with exactly
   `ceil(num_rows / 64) * 8` bytes (`plaintext_size`). The directory parser
   has already rejected duplicate names.
6. Only now allocates a `BitSlicedIndex<T>::State` with one
   `TargetBitmap(num_rows)` per entry and returns one `MemoryEntryTarget` per
   entry, each pointing into the bitmap the index will own; the state itself
   is the plan's `load_context` and the owner of every target. Everything
   above is `DataFormatBroken`.

The framework then fills the bitmaps. The async reader reads each slice of
an entry straight into the bitmap's words; the sync reader stages each slice
in a slice-sized buffer under admission control before copying it in. Neither
holds a whole entry apart from its bitmap. The framework checks each entry's
CRC as it reads it.

The finish step hands the state to `BitSlicedIndex<T>::FromState`, which
owns every check that needs the payload.

Where a defect is caught, and with which error, therefore depends on what it
takes to see it:

- Before any payload I/O, from the metadata and the directory alone: a
  malformed or missing key, an unsupported version, kind or width, bounds or
  counts that disagree, a missing entry, an entry of the wrong declared size,
  an undeclared `bsi_*` entry. `Unsupported` or `DataFormatBroken`, with no
  bitmap allocated.
- During payload I/O, by the framework and the reader: a stream that ends
  before the declared size (`FileReadFailed`), an entry whose CRC does not
  match (`DataFormatBroken`), cancellation.
- After the payload has been read, in `FromState`: bits past the last row,
  slice bits on NULL rows, offsets above `max - min`, unreached bounds.
  `DataFormatBroken`.

The plan step sizes each bitmap from `bsi_num_rows` and requires the
directory's declared `plaintext_size` to agree, so the allocation is bounded
by what the directory declares. For a plain entry the directory parser has
already checked that declaration against the file size. For an encrypted
entry the directory declares the plaintext size before decryption; the
framework asserts, as it writes, that no decrypted byte lands past the
planned size, and the synchronous path that the entry's total length equals
it, so a declaration that disagrees with the decrypted data fails during I/O
rather than at planning.

Peak memory has two phases. While the entries are read it is the index plus
at most a few in-flight slices. While `FromState` validates it is the index
plus its bitmap-sized temporaries: one accumulator for the subset check,
then up to two bitmaps for a slice walk, so at most two extra bitmaps at any
moment, and none for a constant column.

### Kernel-side validation (`FromState`)

`FromState` owns the invariants of the encoding, independently of any
envelope, and throws `DataFormatBroken` when one fails:

- `num_rows <= kMaxRows`. Past it a `TargetBitmap`'s word count wraps while
  its `size()` still reports the row count, so the size check below would
  pass and the word reads would run off the end. The loader rejects such
  metadata before allocating; this check covers direct callers.
- Every bitmap has `num_rows` bits, and no bit set past the last row. The
  kernel reads whole words (`count()`, the decode path), so a set tail bit
  would be a phantom row, and `Serialize` would write it for the loader to
  reject; the constructor never sets one, so the encoding stays unique.
  Checking it here rather than in the loader means every state `FromState`
  accepts round-trips, and direct callers get the same rule as disk loads.
  `TargetBitmap(n, true)` fills the whole last word and is rejected for a
  partial word; an all-valid bitmap is built from `TargetBitmap(n, false)`
  and `set()`.
- With no valid rows, `min = max = 0` and there are no slices: exactly the
  state the constructor produces for that input, so the encoding is unique.
- Otherwise `min <= max`, and `slices.size() == bit_width(max - min)`. With
  no slices (`min == max`, a constant column) every valid row holds `min`
  and there is nothing left to check, so `FromState` returns here without
  allocating.
- The union of the slices is a subset of the existence bitmap (NULL rows are
  0 in every slice). One OR accumulator, freed before the walks below
  allocate theirs, so this allocates one bitmap for all `k` slices.
- No valid row encodes an offset above `max - min`. The `<=` slice walk with
  `max - min` as its constant selects exactly the rows that satisfy this.
- Some row holds `min` (offset 0) and some row holds `max` (offset
  `max - min`), checked with the equality walk. The writer always emits tight
  bounds, so looser bounds can only come from corruption, and without this
  check they would load and make `Min()`/`Max()` lie.

Together these cost about `5k` bitmap passes plus the OR pass, once per
load, and reuse the query walks. They go beyond what the issue requires, but
without them a corrupt artifact with correct sizes could load into an index
whose `Min()`/`Max()` or `NotIn` results are wrong, which would surface as a
query bug rather than a load failure. What no check can catch is a
consistent rewrite that still describes some index: a `bsi_num_rows` moved
within the last word (the extra rows load as NULL), or `bsi_min` and
`bsi_max` shifted by the same amount (every value loads shifted). The packed
file's CRC covers accidental corruption of the metadata entry; the loader of
the next stage should compare `Count()` with the segment's row count. They
are heavier than the structural
checks the other scalar loaders do on load, and they touch every slice; if
BSI gains mmap-backed loading later, this is the trade-off to revisit (see
Future Work).

### Errors

| Condition                                                                 | Error              |
|---------------------------------------------------------------------------|--------------------|
| `Serialize(storage::FileSink&)`                                           | `UnexpectedError`  |
| `bsi_version` other than 1; `bsi_value_kind` or `bsi_value_bits` of another instantiation | `Unsupported`      |
| Missing or non-integer metadata; bounds outside `T` or inverted; a slice count the bounds do not produce; a `bsi_*` entry the metadata does not declare; a missing, truncated or inflated entry; bits past the last row; any `FromState` invariant | `DataFormatBroken` |

This follows the convention of the other scalar loaders (`Unsupported` for a
version mismatch, `DataFormatBroken` for corrupt data) and of the FM-index
for the legacy overload. All are system errors: no request content reaches
this code.

## Compatibility, Deprecation, and Migration Plan

Nothing changes in existing persisted formats, public interfaces,
configuration or query behaviour. No artifact of this layout exists yet, so
version 1 has no predecessor to migrate from, and there is no V1/V2 form to
keep reading. A future layout change bumps `bsi_version`; version 1 readers
reject it with `Unsupported` whatever else the new metadata holds, because the
version is decoded first, and a version 2 reader decides whether to keep
reading version 1.

Because the metadata is in the packed file's metadata entry and loading is
already on `RunPackedIndexLoad`, the next stage (a `LoaderRegistry` entry and
`LoadResource` planning) can inspect the version, bounds and sizes without
payload I/O and wrap `LoadBitSlicedIndex` as it is, with no format change.

## Test Plan

Unit tests in `BitSlicedIndexArtifactTest.cpp`, part of `index_tests`. Every
test goes through the real packed format: the artifact is written with
`IndexEntryDirectStreamWriter` (directory, CRCs, metadata entry) and loaded
with `LoadBitSlicedIndex` over an `IndexEntryReader` or an
`AsyncIndexEntryReader`; no test double stands in for either side. A test
that corrupts an artifact captures its entries and metadata first, applies
the corruption, and writes the result through the same packed writer, so the
rejection is the loader's and not the envelope's.

Round trips, through both readers, over datasets that cover every shape of
the state: no rows; all rows NULL; a single distinct value (0 slices); the
type extremes (32 slices); a narrow range with NULLs; exactly one word of
rows; one word plus one row; and random narrow and full-range columns with
NULLs. Each dataset is built and written once and loaded through each
reader. For each, the loaded index must hold the same existence and slice
words as the original, report the same counts, slice count, bounds and
memory usage, and answer the same for every `CompareOp` at every boundary
constant, every two-sided range between those constants, `In` and `NotIn`
over them and over every other distinct stored value, and
`IsNull`/`IsNotNull`. A separate test reloads the random narrow and
full-range datasets and runs `In` over more disjoint keys than the slice
walk budget allows, so the decode path (dense key bitmap and hash set) runs
on the loaded words and is checked against a row-by-row scan.

The layout is pinned by a test that checks the seven metadata values, the
entry names and the bitmap words of a known 65-row index as literal strings
and numbers (not through the `bsi_format` constants, so a renamed constant
or a changed tag fails it), that the packed file's metadata entry and
directory record the same, and that the reloaded index holds exactly those
words. `Serialize(storage::FileSink&)` is checked to throw `UnexpectedError`
for a V1/V2 sink and for a V3-generation sink alike, writing nothing.

Rejections, each checked for its error code: a missing entry (each of the
four of the sample) and a missing metadata key (each of the seven); an entry
one byte short or one byte long (each of the four); version 2 with and
without the rest of the metadata, a textual version and a negative one; a
64-bit value width; an unknown value kind; 33 slices, and a slice count off
by one in either direction; bounds outside `int32_t` in either direction,
including ones that would wrap back into range under the cast; an unsigned
bound past `int64_t`, a textual bound, a fractional bound, a negative row
count, a row count above what a bitmap can hold; `min > max`; non-zero
bounds with no rows and `min != max` with one row, each with the rest of the
metadata and the payload made to agree; one slice too many with an entry to
match; a well-formed slice entry the metadata does not declare; a stray
`bsi_header` entry; `max` looser than any row reaches while the slice count
still fits; a row count larger than the payload; with no valid rows, slices
present or non-zero bounds (and the empty state itself loading); a slice bit
on a NULL row; a row whose slice bits encode an offset above `max - min`; a
set bit past the last row in the existence bitmap and in a slice, through
both readers. An entry of an unrelated name is checked to be ignored.
`FromState` is also tested directly for a row count above `kMaxRows`, for
mismatched bitmap sizes, for bits past the last row in the existence bitmap
(`TargetBitmap(3, true)`) and in a slice, for `min` and for `max` held by no
row, and for a valid hand-built state.

## Rejected Alternatives

- **A V1/V2 representation through `storage::FileSink`/`FileSource`, as the
  bitmap family keeps.** The first draft of this design wrote both envelopes
  from one 40-byte `bsi_header` entry. Review pointed out that newer scalar
  families are V3-only (the bitmap family carries V1/V2 for historical
  compatibility), that a brand-new index has no legacy artifacts to stay
  compatible with, and that up to 34 separate entries (the header, the
  existence bitmap and 32 slices) are a poor fit for V1/V2 object storage. Dropping it removed the two envelope adapters and the
  legacy loader.
- **A `bsi_header` binary entry instead of `PutMeta`.** With one decoder for
  both envelopes it was the simpler choice; with V3 only it is the wrong one.
  `IndexEntryReader::Open` decodes the metadata entry together with the
  directory, so `PutMeta` is what lets a plan function, `LoadResource` and
  the next stage's loader inspect the version, bounds and sizes without
  payload I/O. A header entry would have had to be read before planning, or
  the format bumped at the next stage.
- **A standalone synchronous `ReadEntry` loop.** It held one entry's bytes in
  a `std::vector` before copying them into a bitmap, allocated earlier
  bitmaps before later entries and the bounds had been validated, and read
  the header entry unbounded. `RunPackedIndexLoad` streams each entry
  straight into its preallocated bitmap after the whole plan has been
  validated, and brings the async reader, cancellation and priorities for
  free.
- **Unprefixed metadata keys (`version`, `num_rows`, ...).** `version` is
  the sorted family's key and `FamilyFromPhysicalMetaKeys` infers the sorted
  family from it; a BSI file would be misidentified.
- **One `bsi_slices` entry holding every slice.** Fewer entries, but
  Serialize would have to copy all slices into one buffer (another full
  index worth of memory at build time) and the loader would need one target
  for all slices and a split afterwards. One entry per slice makes both
  directions copy-free at the cost of up to 33 entries, which the packed
  file handles for other families.
- **Checking the slice count only in `FromState`.** It is a function of the
  bounds, so checking it in the plan step rejects a disagreeing artifact
  before any bitmap is allocated; `FromState` still checks it for callers
  that bypass the envelope.
- **Storing the valid count.** It is the popcount of the existence bitmap;
  storing it adds a field that can only disagree.
- **Masking bits past the last row instead of rejecting them.** The kernel
  never writes them, so their presence means the artifact was not written by
  this code; masking would hide that.
- **Rejecting bits past the last row in the loader only.** The first V3
  draft did this in the finish step. Then `FromState` accepted a state the
  loader would reject, so a state built with `TargetBitmap(n, true)` could
  be serialized and not reloaded, and its phantom rows reached the decode
  path. The check belongs with the other encoding invariants in `FromState`,
  where disk loads and direct callers get the same rule.
- **Exposing the plan and finish steps in the header.** The next stage will
  not reuse their signatures as they are, a public finish step leaks the
  private type behind `load_context` (misuse would fail with
  `std::bad_any_cast` rather than a segcore error), and hiding them removes
  three transitive includes from the header. `LoadBitSlicedIndex` is the
  interface.
- **A loader-side state struct next to `BitSlicedIndex<T>::State`.** The
  first V3 draft carried a `LoadState` with one `shared_ptr<TargetBitmap>`
  per entry and moved each bitmap into the kernel's `State` in the finish
  step. Planning straight into one `shared_ptr<State>` that owns every
  target removes the duplicate fields, up to 33 control blocks and the move
  loop.
- **`const TargetBitmap&` accessors on the kernel.** `TargetBitmap::view()
  const` returns a view that can write through it, so a const reference to
  the bitmap is not read-only. `std::span<const uint64_t>` over the words
  is, and it is what serialization and word-level tests need.
- **Skipping the subset and offset checks in `FromState`.** See
  "Kernel-side validation": they turn a query-time wrong answer into a
  load-time error. Their cost is noted as the trade-off for a later mmap
  stage.
- **A per-slice subset check with a clone per slice.** Correct, but `k`
  allocations and copies; one OR accumulator gives the same answer with one.
- **Reconstructing the index through its build constructor from decoded
  values.** This would decode every row and rebuild the slices; streaming
  the words into the bitmaps keeps the state exactly as written.
- **Registering a loader and builder now.** Out of scope for this issue,
  which reuses the existing packed file and load framework and explicitly
  excludes a new persistence protocol; the registry entry is the next stage.

## References

- Issue #53832: serialize and reload the bit-sliced index (this stage).
- Issue #53831 and
  [`20261013-int32-bit-sliced-index-kernel.md`](20261013-int32-bit-sliced-index-kernel.md):
  the kernel and its encoding.
- `internal/core/src/index/contracts/README.md`: the build, Artifact and
  load contracts.
- `internal/core/src/storage/IndexEntryWriter.h`, `IndexEntryReader.h`,
  `AsyncIndexEntryReader.h`: the packed V3 file.
- `internal/core/src/index/PackedIndexLoad.h`, `IndexLoadPlan.h`,
  `storage/IndexEntryTarget.h`: the packed load framework.
- `internal/core/src/index/scalar/fmindex/FmIndexArtifact.cpp` and
  `FmIndexLoader.cpp`: the V3-only family this one follows.

## Future Work

- Reader and lifecycle integration: `IIndexReaderBase`, caps, a builder in
  `BuilderRegistry<ScalarBuildInput<T>>`, a loader in `LoaderRegistry` that
  hands `PlanBitSlicedIndexLoad`/`FinishBitSlicedIndexLoad` to
  `RunPackedIndexLoad`, and the index type that lets users create the index.
- Loading with file-backed bitmaps (mmap) instead of heap copies. The
  `FromState` invariant checks walk every slice on load and would fault in
  every page of an mmap-backed index; that stage decides whether to keep
  them, sample them, or trust the structural checks of the plan step. One
  coupling to keep in mind if they are relaxed: the dense key probe in
  `InByDecoding` indexes its key bitmap with each row's decoded offset
  unchecked, relying on the invariant that every offset is at most
  `max - min`; a loader that stops enforcing it must add a bound there.
- The remaining integer widths, which only need instantiation and tests.
