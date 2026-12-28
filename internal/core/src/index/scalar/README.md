# Scalar indexes

This directory implements the sealed scalar index families. `IArtifactBuilder`, Artifact, Loader and
Reader are responsible for building from the complete input, holding and serializing the build
result, opening persisted artifacts, and querying, respectively. Shared code is reused through
stateless helpers and family-internal templates; there is no stateful builder/reader base class
across families.

## Build, persistence and Reader

A sealed `IArtifactBuilder` accepts the complete `ScalarBuildInput<T>` in one call and returns a
completed Artifact. `ScalarBuildInput<T>` borrows stable typed batches: values are aligned with
logical rows and include null rows, an empty validity view means all rows are valid, and the backing
storage of variable-length values such as strings must stay alive until `Build` returns. The builder
may iterate the input repeatedly within the synchronous call, but neither the builder nor the
Artifact may retain the borrowed input.

The Artifact owns the build result and emits it through `Serialize`; the Loader opens an Index
independently from the persisted artifact. The Index owns resident storage or a cache slot and
creates request Readers. A single-cell Reader acquires storage on first use and retains it until
destruction; all query methods reuse that storage. Mappings, backing files, and accounting remain
owned by the storage and cache slot. `hybrid/` probes cardinality within the same `Build`, selects a
concrete family by field shape, nested state, version and the low/high-cardinality configuration,
and then hands the same complete input to that family; the Hybrid Artifact records the selector. The
platform AUTOINDEX configuration is not part of the Hybrid policy here.

`TextIndexArtifact::IntoStorage() &&` transfers the completed Tantivy engine, null state and
directory owner into `TextIndexStorage`. The caller places that storage in a cache slot or
constructs a resident `TextIndex`. Hybrid and JSON projected Artifacts only wrap the serialized
state of the selection or projection.

Numeric and string readers of the same family may share a query flow templated on the value type,
and all of them inherit `PatternMatchReaderAdapter<Derived, T>`. The adapter's primary template is
empty; only the `T = std::string_view` specialization inherits `IPatternMatchReader`, so numeric
instances do not expose that interface, and `Caps()` must match the actual inheritance. Bitmap
attaches the adapter at its final concrete reader; Inverted and Sorted attach it at their own typed
readers.

Sorted uses `SortedIndexReader<T>` for the single-cell layout. Version 7
uses `BlockedSortedReader<T>` over independently pinned slices of the same
global sorted sequence and reverse map. Both readers share the typed
storage views for numeric pairs and string dictionaries and postings. Bitmap posting
keys use `owned_t<T>`, and string lookups use transparent comparison; `Lookup` returns owned values,
and the `string_view` from `Gather` is valid only during the synchronous callback.

Persisted loads require `IndexCacheConfig` and construct an Index owning a typed cache slot.
The slot invokes the storage loader for warmup or demand loading, including format validation and
JSON existence data. Tests use the same path, with synchronous warmup when they need Load to
finish storage I/O before returning; no uncached persisted-load branch exists.

## V3 loading

V3 Artifacts write directly to `IndexEntryWriter`. Reads use `IndexEntryReader` or
`AsyncIndexEntryReader` directly; `FileSink` / `FileSource` handle only legacy files.
Each Loader's `PlanPacked` validates the directory and metadata and assigns the final memory/file
targets, and `FinishPackedStorage` creates storage from the completed targets. The synchronous and
asynchronous entry points share these two steps. `PackedIndexLoad` handles reads, CRC, draining
after cancellation, target commit and failure cleanup; asynchronous file preparation and file-backed
engine initialization run on LocalFileIOPool. Before file targets are committed, the plan is
responsible for cleaning them up; after success, the storage's mapping/directory owner keeps them
alive. Initialization without file targets stays on the async executor.

STL_SORT at scalar engine version 7 stores global row IDs in key blocks.
Predicates skip unrelated key blocks using bounds. Reverse lookup resolves
a row in its forward block and locates the key block by global ordinal.
See the [STL_SORT partial loading
design](../../../../../docs/design-docs/design_docs/20261210-row-blocked-stl-sort.md)
for the persisted layout and version checks.

## Family boundaries

- Marisa, FM, Text, Ngram and RTree own their trie, FM, full-text, candidate and spatial algorithm
  objects, respectively, and do not share a stateful concrete Reader base class.
- NGRAM's `NgramIndexBuilder<T>` accepts two kinds of complete input: scalar `string_view` and
  `JsonProjectedString`. The two instantiations share the writer core; scalar validity and the JSON
  field-null/missing/value tri-state are handled separately, and each has its own registry entry.
- A JSON projected Artifact wraps a plain scalar Artifact and serializes the path, cast, row count
  and non-exist state; after loading, `JsonPathIndexReader` routes to the inner typed Reader, and the
  outer layer does not directly expose the inner predicate/pattern/ngram mixins.
- The `JSON` cast name remains parseable for logical index definitions, but native physical build
  and load requests reject it as Unsupported. Only typed JSON-path indexes have physical artifacts.

## Parameter, storage and resource constraints

- `../ParamUtils.h` reads the nested aliases in the order `nested`, `is_nested`, `is_nested_index`
  and rejects values that conflict with each other. The schema/boundary value is authoritative and
  is written to the canonical runtime keys before entering a Loader that requires normalized
  parameters; the Loader treats a missing internal parameter as a contract violation.
- The parameter helpers handle only aliases, consistency and basic type decoding. Supported types,
  required/default values, explicit null semantics and field/element/value type relationships are
  defined by each family. Boolean parameters use `GetValueFromConfig<bool>` by default.
  For `indexoffsetcache.enabled` strings, the Bitmap loader and legacy resource estimator use
  `IsGoBoolTrue` to match Go's index parameter validation.
- Bitmap's STRING/VARCHAR check does not include TEXT. Sorted reads exactly the declared file
  length, and a premature EOF is an error; Bitmap reports posting and file size overflow at its own
  format boundary.
- Each Tantivy family defines its own reserved file names, sidecar set and per-storage-generation
  validation. The shared file enumeration explicitly distinguishes regular files from all
  non-directory entries.
- Explicit close/unlink failures on the normal path must be reported; cleanup during destruction and
  exception unwinding is best-effort. A Reader must keep file mappings, the directory owner and
  other backing resources alive for the full lifetime of its query objects, and destroy them in
  reverse dependency order.

## Reading order

1. `../ParamUtils.h`: parameter aliases, consistency checks and normalized integer `DataType`
   decoding.
2. The family's Params or Builder/Loader: supported types, defaults, null semantics and
   field/element/value type relationships.
3. `ScalarIndexUtils.h`: C++ scalar type mapping, type matching, string assignment and validity
   bitmap construction.
4. `../../storage/artifact/FileSourceUtils.h`, `LocalFileUtils.h`: file names, file enumeration,
   handles and temporary file lifetime.
5. The family's Builder/Artifact/Loader/Reader: input validation, algorithm state, sidecars,
   serialization, opening and querying.
