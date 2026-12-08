# Incremental component construction

`avocet/extension/build_payload.h`, `posting_builder.h` and `position_builder.h`
expose the existing `BuildPayload`, `PostingListEncoder`, `PositionListEncoder`,
`AppendPostingList` and `AppendPositionList` through `avocet::extension` aliases.
The original type identities and implementations are retained: no extra wrapper,
virtual dispatch, copy or output buffer is introduced. The public headers contain
the declarations; private source headers forward to them. Consumers should use
the extension names and rebuild with matching headers/library.

## Payload ownership

An empty directory selects heap storage. A nonempty directory must be an existing
absolute path without NUL; the payload opens an anonymous O_TMPFILE there. It does
not create, remove or own the supplied directory. Unsupported filesystems fail
without a heap fallback. The enclosing builder remains responsible for temporary
directory ownership and disk/input/sort budgets.

Append borrows its input only during the call. File mode buffers at most 64 KiB
in heap, while heap mode retains the entire encoded payload. Patch overwrites an
already appended range; ReadAt reads existing bytes before sealing without forcing
a map or flushing the buffered tail. Mutation/read exceptions invalidate the
payload and preserve the existing exception. Abort prevents unfinished output
from being published. Internal append-only rollback remains private to the
existing sorted-run owner; it is not a general recovery operation.

Seal flushes the last file buffer and creates a read-only mapping, or freezes the
heap bytes. Bytes is legal only after Seal and borrows from this payload's owner.
Moving ownership preserves those byte addresses, but replacing/destroying the
last owner invalidates them. Discard moved-from payloads. MemoryUsage counts heap
capacity and every mapped byte conservatively; it is not resident-page telemetry.
No cache registration, fsync or durable publication occurs here. Finished bytes
still need the host's artifact writer and manifest/publication protocol.

## List encoders

Construct an encoder with its final count, then supply sorted blocks of 256 values;
only the last block may be shorter. Posting docIDs must be strictly increasing.
Position values are nondecreasing and preserve duplicates. Each positioned posting
block requires one positive position-group byte length supplied by its group writer.

The encoder exclusively borrows a stationary payload until Finish/destruction.
Input spans and context are borrowed only during each call. Finish returns the
appended byte range exactly once without sealing the whole payload, so other lists
can follow it. Encoders patch their reserved metadata using bounded scratch.
Destruction without Finish, invalid blocks, cancellation and other failures abort
the payload. Callers must discard failed encoders/payloads; they cannot publish a
successful prefix as a complete index. Use payloads and encoders serially.

The Append helpers accept a complete input span but stream its encoding directly
into the supplied payload, avoiding a second encoded vector. The block encoders
also avoid retaining the entire input list. The vector-returning Encode helpers
continue to use the same implementation in heap mode.

## Verification scope and remaining work

The public-only consumer streams 100,000 docIDs and positions using one fixed-size
input block, exercises real anonymous-file flushing, checks the 64 KiB pre-seal
file buffer bound, patches/reads a prefix, moves the sealed owner and decodes both
lists. It also checks failed/abandoned/cancelled encoders cannot seal output.
Existing payload and sorted-run tests cover syscall failures and rollback.

This is a component-output contract, not a whole-builder memory limit. Production dictionary construction and shared query/cache integration
still need their own incremental/composition contracts. The FST map now has a
[streaming output contract](fst-map-component.md#streaming-map-construction). No new storage path,
wire format, runtime configuration or persistence guarantee is introduced.

## Document position groups

`avocet/extension/position_group_builder.h` publishes the production
`AppendDocumentPositionGroup` overloads for borrowed value spans and for a span
of `PositionDocumentSummary` plus a synchronous reader callback. Internal build
record overloads remain private. These aliases preserve the existing implementation
and symbol identities.

Provide 1..256 nonempty documents in posting order. A summary contains the final
position count and last value. For each document ordinal, the callback receives
successive output spans of at most 256 uint32 values, including singleton lists.
Fill the complete requested span and return its size; the source is consumed once
in document order. The writer checks sorted values, exact count and final value.
It retains neither callback nor summaries nor context after returning. Do not
mutate summaries or payload from inside the callback. This callback is synchronous;
an asynchronous backend must arrange source readiness outside the call.

The writer uses bounded header/block scratch, appends encoded data directly to
BuildPayload and patches the group header. Its returned range is payload-relative;
Finish/Seal are not implicit. Pass the group length to the corresponding posting
block and retain the position component base independently. The singleton,
compact and independent-list production formats remain unchanged; this writer
does not choose shared-delta groups.

A short callback read, inconsistent last value, callback exception or cancellation
aborts the entire payload. Existing exception categories propagate unchanged.
Discard the payload and consumed source state after failure; this interface does
not retry or rewind an external source.

The public consumer streams a 70,000-position document alongside short/singleton
lists, checks heap and anonymous-file output, then queries the group through the
public positioned posting and group/list readers. It separately covers all-singleton
groups and four callback failures, requiring that failed payloads cannot seal or
expose bytes. These tests do not establish whole-builder memory or remote-I/O limits.

## FST dictionaries

`extension/fst_dictionary_builder.h` appends complete metadata and FST bytes to a
caller-owned payload with the same failure/Seal ownership contract. Input terms
are a borrowed sorted span consumed in two passes. See the
[dictionary output contract](fst-map-component.md#caller-owned-dictionary-output)
for range-relative offsets, lifetime and verification scope.

## Shared sorted input runs

Extension builders can reuse the production input preparation through
`extension/byte_build_record.h`, `byte_build_sort.h` and `byte_build_runs.h`.
These headers preserve the original types and implementations; internal headers
forward to them. No temporary or persisted file format changes.

`ByteKeyDocument` borrows key bytes and stores a document ID and position.
`ByteKeyOffsetDocument` instead borrows an external arena by offset/length;
`sort_prefix` is scratch owned by the sorter. Validate offsets and lengths before
sorting, keep the arena immutable through sorting/appending, and make KeyOf return
the same bytes and length described by each record. The sorter does not validate
arena bounds, logical UTF-8 or document-domain membership.

`SortByteBuildRecords(records, key_of, context, executor, concurrency,
document_count)` reorders these records by unsigned key bytes, docID and position.
It preserves duplicates. KeyOf and underlying key storage must support concurrent
read-only access when workers are enabled. document_count is an optimization
hint for the containing index; it is not validation or a row-count output.
Serial sorting uses no heap and bounds recursive stack depth by log2(N), with up
to three 257-entry size_t arrays per frame. Parallel work includes the caller in
its concurrency cap and drains submitted work before propagating a failure.
Null executors, concurrency 0/1 and tracked executor callers use the serial path.
Cancellation can leave records partially ordered; discard that sorted chunk on
failure rather than appending it.

`ByteBuildRuns(directory, max_key_bytes, merge_fan_in, max_disk_bytes)` owns local
anonymous temporary files. Supply an existing absolute directory supporting
O_TMPFILE, fan-in in [2,16], and the intended disk limit. AppendSortedRun checks
ordering and key limits before writing; it does not sort or deduplicate. Input
bytes are borrowed only through append. After Merge, Scan returns a forward
cursor whose key view expires at its next Next call. Keep the store stationary
and alive through every cursor; copy a key before advancing if it must survive.
Repeated complete scans are supported, but operations are serial and must not
race owner mutation. The final record verifies the full run CRC; stopping early
does not validate the unread tail.

A BeginBatch guard rolls back all appended runs unless Commit succeeds. Only one
batch can be active; Merge is forbidden until it ends. The guard borrows the
store and must be destroyed first. Cancellation during Commit leaves rollback
armed. Rollback restores the visible runs and append state without allocation or
I/O; conservative disk reservations for failed append extents may remain charged.
Without an active batch, append/merge/read failures consume the affected store or
cursor; discard them. Existing typed errors, including I/O, cancellation and disk
budget rejection, retain their categories. Allocation failures retain existing
behavior and can escape as bad_alloc.

Merge uses at most two files, two 64KiB output buffers, and fan-in input buffers
of at most 64KiB plus each run's maximum key length, with O(fan-in) metadata. Each
scan separately owns a read buffer and key scratch. The disk limit covers both
live files and conservatively reserved append extents; it is not a filesystem
reservation. Neither this component nor the sorter bounds caller staging input,
key arenas, final dictionary metadata, or the whole build's peak memory. There
is no fsync, durable publication or cache registration.

A public-header-only base-library test covers borrowed/offset records, serial
and parallel sorting, multi-pass merge, repeated scans, duplicate preservation,
uncommitted and cancelled-batch rollback, and disk-budget rejection. Existing
sort/run tests exercise corruption, short I/O, allocation and cancellation faults.
This is reusable input preparation; producing grouped dictionary/posting metadata
and implementing a complete component-composition builder remain separate work.

## Grouped byte build input

`extension/byte_build_input.h` exposes the existing MemoryByteBuildInput,
RunByteBuildInput and ByteBuildTermStats. Both group sorted occurrences by term,
then by document, retaining repeated positions. They do not tokenize, deduplicate
positions, choose codecs or write a final index envelope.

MemoryByteBuildInput borrows a sorted record span and KeyOf. The records, arena
and key bytes remain immutable through use. Its kValidated flag is a caller
precondition, not a validation result: the caller must first check document IDs,
logical key encoding, ordering and position policy. Document callbacks borrow
record subspans. The nonzero_position statistics flag is not populated on this
already-validated path and must not be used to validate it.

RunByteBuildInput borrows a stationary, merged ByteBuildRuns and owns temporary
term metadata/key storage. It requires an existing absolute file directory.
Select Mapped storage when dictionary metadata retains keys until encoding is
finished; select Buffered when each key is consumed within its term callback.
Mapped keys last until the input's backing owner is destroyed. Buffered keys
expire when the current ForEachTerm callback returns. Neither mode transfers key
ownership to the dictionary encoder.

The shared protocol is deliberately low-level and sequential:

1. Call ForEachTerm(false, context, action) once. For each key/statistics pair,
   perform the backend's logical/domain validation and call RecordKey exactly
   once. Do not invoke the supplied document visitor during this planning pass.
   Run statistics include the nonzero_position flag here; later stored statistics
   contain counts and document bounds, not that flag.
2. Call BeginEncoding once. It drops planning scratch and seals mapped key
   storage. PlanningKey/ResetPlanningKeys may be used before this step to retain
   a bounded dictionary block's keys; block_bytes bounds that buffer only.
3. Call ForEachTerm(true, context, action) once. For each term, call KeepKey once
   to validate/advance its stored key and invoke its document visitor exactly
   once, synchronously before returning. Never retain that visitor. Its statistics
   describe occurrence count, distinct document count and first/last docIDs.
4. Memory input supplies borrowed record spans for each document. Run input
   supplies PositionDocumentSummary. With positions enabled, consume each run
   document's exact position count using ReadPositions in document/key order,
   normally through the shared position-group builder's <=256-value callback.
   Summaries may lead position reads by one bounded posting group. Do not request
   positions when disabled, skip values, or read beyond the declared count.
5. Call EndEncoding once after complete traversal. Run input checks that all
   stored keys/statistics were consumed; positioned traversal also rejects
   trailing occurrences.

The memory implementation's corresponding bookkeeping calls are no-ops so the
same coordinator can consume either input. That does not relax the run protocol.
These helpers do not enforce every caller misuse as a state-machine error. After
an exception, discard the grouped input and partial output; reuse of the original
run store depends on whether its own scan/I/O failed. Existing typed errors and
allocator behavior are preserved.

Mapped mode retains all distinct keys and 28 bytes of statistics per term in a
file mapping. Buffered mode reads metadata in <=64KiB windows, plus current key
storage; planning has a separate block-sized buffer. Independent run cursors own
their read/key buffers. These costs do not include dictionary metadata arrays,
FST registry state, payload buffers or caller input, and are not a whole-build
memory cap.

A public-only base-library test connects both inputs to the existing positioned
posting encoder, position-group builder and FST dictionary builder. It compares
component bytes for memory, mapped runs and buffered runs, and independently
checks document IDs and duplicate position values across 256-value read blocks.
Existing streamed dictionary tests retain the production failure-path coverage.
This exposes input grouping, not a complete configurable backend factory.

## Shared term payload encoding

`extension/term_payload_builder.h` provides `TermPayloadBuilder<Input>::Append` for the existing
256-document posting and position-group formats. The production byte dictionary
builder now uses this function for sorted, inline, BlockTree and FST dictionaries;
format selection and dictionary metadata remain outside the payload encoder.
A backend can choose `TermPayloadBuilder<Input, PostingEncoder>` to reuse input
traversal and shared position encoding with a different posting representation.
The default encoder remains PostingListEncoder, preserving existing bytes.
The selected encoder implements its constructor `(BuildPayload&, DF, bool, OpContext*)`,
`AddBlock(span<const uint32_t>, optional<uint64_t>, OpContext*)` and
`Finish(OpContext*) -> ByteRange`, including the default encoder's exclusive borrowing,
ordering validation and unfinished-output abort contract. Groups remain 256 documents;
changing position grouping requires a separate composition. The backend must pair the
encoder with its matching reader and persist a distinct format ID. This template does
not introduce a runtime codec registry or change existing format IDs.

Reuse one TermPayloadBuilder serially across terms so its fixed-size scratch is
initialized once for the build. Call Append once inside the grouped input's encoding callback, after KeepKey. Pass
the same immutable stats and the document visitor supplied by that callback.
The input, key, visitor, context and two distinct appendable BuildPayload objects
are borrowed through the call. Logical key validation, document-domain validation
and position capability selection remain the builder's responsibility. The
helper checks nonempty DF and agreement with the visited count/first/last docID;
existing posting and position encoders retain their ordering/length checks.

The result contains payload-relative posting and optional position ranges. A
singleton has no posting bytes: store its document ID in dictionary metadata.
Its zero-length posting range still identifies the current append offset; it is
not a posting list to decode. Positions are encoded even for singleton terms.
The helper buffers at most 256 document IDs and 256 borrowed position spans or
summaries; run-backed position values continue to be read in bounded blocks.
It retains no whole-term document or occurrence array and does not seal outputs.

On any failure both appendable payloads are aborted and the original exception
is rethrown. Discard the grouped input and both outputs; there is no per-term
rollback or retry. Previously sealed payloads remain unchanged by Abort but are
not valid inputs to this API. Publication, final sealing, dictionary encoding
and persisted format identifiers remain the owning builder's responsibility.
