# Architecture

Avocet is an independent C++20 library under `internal/core/thirdparty/avocet`.
Milvus calls its native C++ API. The current contract is
[C++ interface design](cpp-api.md).
The former FFI proposal is historical; C handles and Stream/context bridges are
not part of this implementation.

The native `inverted_index.h` facade supports integral/float/double IN, Range and exact mixed-type
NumericRange, plus Bytes/Utf8 IN, Range, literal Prefix/Suffix/Contains, LIKE and Regex Pattern,
Utf8 Fuzzy/Match/Phrase, direct construction and cached component reopen. The old generic
lifecycle headers have been removed. Milvus's existing inverted, text, and ngram
Readers have native sealed paths gated at scalar version 6. Go advertises
current and maximum 6; the default build version follows the minimum current
version among registered QueryNodes. Existing files retain their own engine metadata.
Async source loading and ordinary old-release upgrade checks now have evidence;
complete resource accounting and unrestricted upgrade compatibility do not.
See the acceptance checklist for the remaining gates. The private
position-block codec, bounded list/group cursors, document position references
and positioned posting metadata are available. Byte directory v2 and term descriptors
persist position capability and references. The private ByteDictionary builds
positioned records and writes four components; its ordinary queries understand both
posting layouts. The public Utf8 Builder now accepts explicit token positions and
persists its build-time capability. Cached v2 reopen validates all four component
references and supports ordinary queries without reading positions. A private cached
document cursor now reads position headers and selected groups on demand. A cached
posting cursor can seek candidates and return their global ordinal and position
group without materializing the full posting. The private PhraseMatcher checks
offsets/slop with forward position seeks, including distinct positions for repeated
terms. Public Phrase queries intersect document lists before reading positions.

## Scope and dependency direction

Milvus Index uses `avocet::InvertedIndex<Key>` and its Reader uses a request View.
A registered `extension::InvertedBackend<Key>` selects a compatible combination
of build, open and query implementations. It is a factory behind the facade,
not another host index object. Resident is the built-in combination; custom backends use string IDs and
receive complete build/search Properties.

```text
Milvus family Builder / Artifact / Loader / Index / Reader
    -> avocet::InvertedIndexBuilder<Key> / IndexBuildResult
    -> avocet::InvertedIndex<Key> / InvertedIndexView<Key> / Query<Key>
        -> registered InvertedBackend<Key>
        -> query algorithms and component readers/writers
        -> library-owned range planning, cache translators and backing
            -> host-provided entry ranges backed by milvus-common streams
```

The first implementation is sealed inverted. A completed engine is immutable,
with one key type and one document coordinate domain. It does not require
internal online segments, background merge, commit/reload or writer snapshots.
Build-time temporary runs and external merging are possible budget strategies,
not query-visible index generations.

Milvus owns collection/segment/field identity, publication, visibility/deletes,
JSON path/cast routing, element-to-row mapping, tokenization, gram selection and
candidate raw verification. Engine receives keys/tokens/document IDs and returns
exact matches. NULL, NOT IN and row-level validity/exists masks remain in the
family; SQL three-valued composition stays in Milvus.

Location under `internal/core/thirdparty` does not permit dependencies on Milvus
production headers. Avocet does not include segcore, `index/contracts`, protobuf
plans, `IndexEntryReader/Writer`, or storage/manifest APIs. Host adapters translate
these into library-owned descriptions and common streams. Avocet does not manage
bucket credentials or storage publication.

## Source modules

Public headers live under `include/avocet`; private includes use full paths from
`src`, with no per-module include search paths. The base `avocet` target contains
Resident and shared components. See the [build options](../README.md).

`NumericQuerySource` and `ByteQuerySource` bind a borrowed immutable reader to a
constexpr function table at View creation. The common executors do not name
concrete readers; reader-specific bindings belong in `engine`. The dictionary
layer does not construct an executor or depend on query orchestration. These
query-source contracts are private implementation interfaces, not yet a complete
public dictionary/posting composition API. The existing posting encoder, layout and
cursor now have a [public component API](posting-component-api.md); borrowed bytes
and cache pins remain the caller's responsibility.

```text
src/
  base/          key types, byte helpers, descriptors, bitmap and memory accounting
  storage/       entry I/O, backing, cache, read planning and build payload storage
  posting/       posting codecs, lists, references and cached document cursors
  position/      position codecs, groups and cached position cursors
  dictionary/
    numeric/     sorted numeric blocks
    bytes/       sorted byte-string blocks and prefix encodings
    blocktree/   BlockTree encoding and traversal
    fst/         FST encoding and traversal
    inline/      small dictionaries stored in the directory
    matching/    key predicates and pattern automata
  build/         input ingestion, sorting, external runs and build workers
  query/         posting composition, conjunction and phrase execution
  engine/        public lifecycle, build orchestration, component binding and query dispatch
    built/       owners of complete dictionary/posting/position build results
    legacy/      old numeric BlockTree query integration
```

`dictionary` also contains common directory/term definitions and the byte dictionary
dispatcher. `ByteDictionary` and `Int64Dictionary` own complete build results, so they
belong to `engine/built`, not a leaf dictionary codec. Similarly, `CachedPostings`
executes queries and belongs to `query`; its document cursor and shared reference
remain in `posting`. `BuildPayload` owns append storage and stays in `storage`;
build runs use its explicit append checkpoint contract for rollback.

Foundation headers have narrow responsibilities, following milvus-storage's
separation of common facilities from domain types:

- `base/error.h` declares `ThrowError`; `error.cpp` constructs the existing typed
  exception without changing its code or message. Callers classify the failure.
- `base/region.h` and `base/term_descriptor.h` contain byte extents and term values;
  including them does not import codecs or error handling.
- `base/byte_codec.h` provides integer byte encodings. Cancellable string-prefix
  comparison belongs to `base/byte_prefix.h`.
- `posting/term_descriptor_codec.h` owns legacy posting descriptor encoding and
  validation; `posting/posting_descriptors.h` owns the compact column layout.

Include the facility being used directly. Do not include a domain type solely to
obtain a generic helper through its transitive dependencies. Keep file-local
helpers private and put non-template error construction in its implementation file.

`position/position_reads.h` exposes explicit position read planning, symmetric with
`posting/posting_reads.h`. Phrase composition calls these tools without placing
their declarations or implementations in the phrase matcher. Buffered cursors still
perform no implicit reads; callers decide when to prepare missing data.
`CachedStorage` uses the public `CacheBacking` enum directly and includes
`mapped_backing.h` only in its implementation, keeping the concrete mapping out of
the cache interface.

Allowed direct private dependencies (plus each module's own headers):

| Module | May include |
| --- | --- |
| base | public Avocet types and external dependencies only |
| storage | base |
| posting, position | storage, base |
| dictionary | posting, position, base |
| build | posting, position, storage, base |
| query | dictionary, posting, position, storage, base |
| engine | all private modules |

Dictionary metadata validation reads posting/position descriptions, so those are
intentional dependencies. Leaf dictionary formats may use shared definitions and
`matching`, but do not include another format or the dictionary dispatcher.
FST and BlockTree share `DictionaryTerm` values and byte helpers rather than each
other's codec headers. The validated-owner friendship used by numeric loading is
retained; it does not give a codec ownership of the engine.

Tests mirror the module directories; `support` holds fixtures, `integration` holds
cross-engine, differential and service checks, and `benchmarks` holds measurement
drivers. Existing CMake target and CTest names remain stable. The standalone Rust
Tantivy reference stays in `tests/tantivy-reference`.

Run `python3 tools/check_module_dependencies.py` or the corresponding CTest to check
direct private include directions, private/public boundaries and source placement.
The guard's negative tests inject forbidden dependencies into temporary files.
This check does not prove semantic independence or replace lifetime/ownership review.

## Objects and ownership

| Object | Responsibility |
| --- | --- |
| InvertedIndexBuilder<Key> | Accept typed document batches and finish once; no queries during construction |
| IndexBuildResult | Own completed components; write without consuming, or consume into an Index |
| InvertedIndex<Key> | Retain immutable metadata, input owner, cache and backing |
| InvertedIndexView<Key> | Retain Index; borrow request context; own scratch and execution-local pins |
| Query<Key> | Value describing a condition; spans/string_views borrow caller storage through Execute |

The built-in backend creates a View without I/O or additional pins. Views may execute concurrently with
each other; one View is used serially. The borrowed OpContext outlives the View
and dependent work. Index does not retain a request context globally. Releasing
the caller's Index reference does not invalidate existing Views.

Execute is synchronous. It releases query pins and drains work accessing borrowed
query/output memory before returning, including failure and cancellation. Pins
must also be released between bounded batches when no longer needed. Retained
scratch capacity is not a cache pin, but still needs accounting. Future public
iterators require their own cross-call lifetime contract.

## Query boundary

`View::Execute(Query<Key>, bitmap, ResultMode)` is the initial query entry.
Overwrite writes the exact match set; Intersect intersects it with the existing
candidate bitmap; Union adds matches to existing bits. Hosts can use Union with
a newly zero-filled result to avoid clearing it twice. Bitmap length equals
Engine Count; one means a match. Native
BitmapView borrows uint64_t words with a bit offset and count; the host must
provide compatible aligned storage. Avocet validates extents and preserves
outside bits without importing segcore.

Typed Query values cover In/Range and, as implemented, Pattern/Match/Phrase/Fuzzy.
Utf8 and Bytes distinguish character semantics from binary composite keys.
Query input remains borrowed; no opaque Query allocation or shared ownership is
required for each call. Duplicate clauses and analyzer positions retain their
meaning. Missing positions or illegal patterns report errors, not approximations.

Ngram family sends selected grams as an exact conjunction and verifies results
against original values outside Engine. Milvus retains JSON-path routing and
typed JSON indexes; JSON Flat physical indexing has been retired. Avocet has no
candidate-superset operation, analyzer, JSON router, or validity store.

## Components and storage

Large numeric Resident builds use sorted blocks with binary search. Bytes/Utf8 Resident defaults to
BlockTree, with FST as an explicit build choice. Old numeric BlockTree files remain readable. Numeric and byte
dictionaries whose complete encoding fits max_inline_dictionary_bytes (default
4096) instead live inside index_directory. Bool always uses an inline presence
mask and descriptors, without a key array;
The directory kind persists the posting loading policy. The build result retains the chosen format and
persists its version and dictionary kind in artifact metadata. These determine
the mode without a second persisted mode field. OpenInvertedIndex selects its
internal implementation from that metadata; IntoIndex uses the same format
information retained by IndexBuildResult. Unsupported modes and unknown formats fail
explicitly. Milvus Index/Reader types do not vary by mode.

This is an intermediate implementation, not the completed published design B.
BlockTree fuzzy traversal now rejects impossible child prefixes before reading their
blocks, then checks remaining complete terms. Partial UTF-8 scalars are conservatively
retained; multiple query terms prune only when all reject the prefix. A complete-term
filter can also exclude every extension of a prefix: BlockTree skips those keys
without reconstructing them, and drops covered active groups before reading later
floor blocks. Active frames remain ancestors of the rejected key until that
rejection is cleared, so pruning compares only the suffix after the known block
prefix. The block cursor consumes consecutive rejected suffixes without returning
each one to the dictionary cursor; real-term ordinals still advance for deferred
metadata decoding. Validated cursors decode one-byte, non-child suffix records
directly; long suffixes and child references retain the general decoder. Opening
still uses the checked decoder for every suffix. The borrowed rejection prefix
lasts only within that Next call.
Opening still
validates every block, key and metadata record. Queries over those immutable bytes
read block headers without repeating whole-block validation, and decode stats/meta
only through a selected term. Rejected terms before a selected term still contribute
to its delta state; rejected tails and wholly rejected blocks need no metadata reads.
LIKE narrows its range to the initial literal prefix before the first unescaped
`%`/`_`, including an existing binary domain prefix for JSON values. The complete
RE2 matcher still decides each candidate; leading wildcards retain the original
range. General LIKE/regex automaton subtree pruning remains unfinished. The terms index now writes v2 compact pointers
and adaptive child labels, with v1 read compatibility; see the
[wire format](block-tree-term-index-format.md). The terms index and
inline dictionaries still live in index_directory; B instead requires a metadata-only
engine_footer, dictionary contents (including Resident's terms index) in dictionary,
and an optional dictionary_index. The fixed metadata-only
[engine footer codec](engine-footer-format.md) and
[BlockTree dictionary body codec](block-tree-component-format.md) are implemented
independently. The latter writes blocks and terms index in one entry and reuses
the existing validated dictionary view. Public writing/loading still uses the old
components pending migration. See the
correction plan.
A separate [stateful Levenshtein kernel](levenshtein-automaton.md) now validates
Lucene parametric tables and UTF-8 byte transitions; Reader fuzzy traversal has
not yet switched to its per-frame states.

For Bytes/Utf8, `max_byte_block_bytes` caps encoded block assembly (default 1 MiB);
persisted block boundaries carry the resulting layout, not a second mode field.
It is not a total build-memory budget.

Runtime backing and warmup settings must respect the built format: Resident
prepares all required components before Open returns and prevents cache eviction.
Changing formats requires rebuilding. Existing Milvus manifest/index metadata
locates artifacts; Avocet adds no manifest of its own. LoadConfig options may
select only a registered backend compatible with the stored format.

All supported numeric and byte key types support Resident. Open reads metadata once,
checks its CRC, logical key type and component lengths, then selects the reader.
Component preparation pins only metadata and does not choose a payload loading policy.
The opening path calls
PrepareAll (or PrepareAllAsync) for the selected Resident reader to verify complete
component CRCs and retain a
full lease. Large numeric builds share Int64Dictionary. Sorted Resident opens into
ResidentSortedIndex, which owns only the full lease and directory and reuses
IndexDirectoryView block validation. Resident validates all blocks at Open. With at most 1024 distinct terms and
full 512-term interior blocks it binary-searches global ordinals; larger dictionaries
and legacy nonuniform blocks use first-key and block searches. Both borrow pinned
bytes directly without a query read plan. Old numeric BlockTree files
remain readable through ResidentNumericIndex/NumericBlockTreeView. Queries borrow compact bytes rather than expanded key/descriptor arrays.
The lease retains backing/slots after the temporary loading owner is released;
Resident queries perform no source I/O. Numeric L2 uses adaptive raw/base-delta
packed key columns and compact fixed-row descriptors when smaller. Its L1 keeps
first keys and block references. Nonempty numeric v2/v3 directories append
the maximum order key (8 bytes per index), allowing above-maximum IN/Range to skip
L2 and posting reads. V3 permits compact descriptors; v1/v2 remain readable with
legacy descriptors. Numeric formats do not enable positions. Small numeric dictionaries
use ResidentInlineIndex and borrow posting bytes directly from the full lease. The shared matching template binds a posting visitor without per-term virtual
dispatch, and both Resident layouts reuse the same posting decoder.
Its dictionary component is empty, including for empty or single-key indexes.
Small Bytes/Utf8 dictionaries use the same build-time byte budget, including the
52/60-byte directory header and position references. ResidentByteIndex pins all
components and reuses the existing byte query and phrase code. See the [numeric](inline-numeric-terms-format.md)
and [byte-string](inline-byte-directory-format.md) formats for compatibility.

Resident's `max_resident_bytes` limits the complete pinned component set, including
metadata and page rounding, after format discovery. `max_open_scratch_bytes` limits
transient dictionary binding/validation PMR allocations. Defaults impose no extra
private limit; common's shared admission still applies. Neither changes the stored
format. Metadata discovery
and cache administration are not covered by the opening-scratch limit.

Legacy BlockTree uses stats/meta prefix blocks, a compressed radix terms index, validated
child/floor relationships and direct exact lookup. Ordered ranges use a PMR stack
and key buffer to skip excluded subtrees/floors. Predicates run before posting
inspection. Posting/position assembly and query algorithms are shared between layouts.
Full open validates actual term count and logical keys; Utf8 validation traverses all
keys using temporary scratch. Later posting/position bodies are decoded by query
cursors. BlockTree now splits natural prefix/floor groups by both encoded bytes and entry
count, planning exact sizes before output allocation. Child pointers use conservative
widths while their future parent offset is unknown. Extremely tight caps may still
need synthetic intermediate prefixes, which are not generated. General pattern
subtree pruning, bounded external construction and production-scale performance
remain open work. The migrated sealed Milvus readers already have native paths;
Reader integration does not imply these remaining gates have passed.

IndexBuildResult writes named components through a library-owned ComponentSink;
the host owns container serialization, encryption, transport and publication.
Milvus's implementation can use V3 packed entries. EntrySource supplies metadata
and positioned component reads with their required lifetimes; Avocet must not
depend on concrete V3 reader types. Standalone use provides a local common-stream
adapter for the same component contract.

IndexBuildResult::WriteComponents is the serialization boundary. The former
whole-file Artifact::Serialize bootstrap interface has been removed.

The “Queries and Interfaces” design uses a metadata slot and a slot per sliced entry, each
with a translator. L1 Prepare combines ranges and issues independent slot loads
concurrently. L2 plans and decodes; L3 chooses rounds and composes exact results.
Neither the query API nor family adapters expose cells, pins or ReadSets.

Entry source/sink, numeric document batches and bounded cache configuration are
implemented, including positioned token batches. Host adapters use common admission
and select backing from resolved load options. Per-entry warmup and metadata-cell
organization still differ from design B. The web chapter names host types such as IndexCacheConfig;
those names do not authorize an independent library to include host headers.

Runtime resource constraints remain implementation gates: bounded batches,
scratch accounting, shared-load cancellation, independently verifiable reads,
encryption alignment and backing reclamation. Two logical rounds are not an
unconditional GET or latency bound. Supported backing and warmup combinations
must be validated for each built format before freezing it.

## Errors, cancellation and persistence

- Preserve common error categories from construction through the host adapter;
  do not stringify errors or turn read failures into empty results. No C
  error-object or numeric-code translation is required.
- Validate references, lengths, counts, versions, modes and short reads before
  exposing bytes. Later reads may discover corruption after Open succeeds.
- Use positioned common-stream reads, not shared Seek/Read state. SliceTranslator
  overrides get_cells_async and awaits EntryReader/ReadAtAsync. Async metadata Open
  and optional host scheduling for local backing writes are implemented; cipher
  callbacks and local file setup remain synchronous. A ready future from a
  blocking stream does not demonstrate asynchronous I/O or cancellation.
- Keep streams, buffers and context alive until work ends. One cancelled request
  must not invalidate shared reads needed by another request.
- WriteComponents borrows the sink, never closes or publishes it. The host
  publishes only after writes and close succeed; failed output is discarded.
  Writing does not consume IndexBuildResult. IntoIndex consumes it without a hidden
  serialize/reopen cycle; write first if both are needed.
- Failure leaves the query bitmap unusable. Destructors clean up, rather than
  commit, publish or perform fallible finalization.

## Registration and inspection

The facade is specific to inverted query semantics; other scalar indexes need
not inherit its Query or posting contracts. Backend registration is per Key and
must precede its first build/open lookup. IDs are strings; duplicate IDs, late
registration, missing backends and multiple matches for a file fail explicitly.

The inspector exposes persisted mode/count and owned dictionary/posting/position
format IDs and versions. Legacy headers map to explicit identities without
changing file bytes; built-in Supports checks the component combination instead
of mode alone. See [component identities](component-format-identity.md).
A bounded [metadata envelope](index-envelope-format.md) now lets independent
backends declare new combinations without changing the host container. Public
component contracts and adapters for existing codecs remain unfinished.
New combinations must not be inferred from current build parameters.

The facade accepts full build/search Properties. Milvus forwards complete build
parameters and an immutable request search-parameter snapshot to the migrated
readers. Unknown keys are retained for the selected backend. Field semantics,
publication and upgrade policy remain in Milvus. See the [C++ API](cpp-api.md)
for parameter ownership and validation.
