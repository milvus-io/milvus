# Shared numeric query execution

`avocet/extension/numeric_query.h` exposes NumericQueryExecutor, an alias of the
existing executor, constructed from `NumericQuerySource::Bind(reader)`, context
and a scratch memory resource. It reuses output validation, result modes, input/
output alias protection, empty-range handling and scratch reuse. The concrete
internal-reader constructor overloads remain for source compatibility; extension
backends use the NumericQuerySource constructor.

## Reader contract

The source borrows an immutable reader that remains alive and stationary through
all executor use. Bind stores its pointer, document count and a static operation
table, with one dispatch per query and no allocation. The reader supplies:

- `DocumentCount()` with the logical row domain.
- `Union<Key>(keys, words, context, memory)` for each NumericKey type; the existing
  three-argument form without memory is also accepted.
- `UnionRange(range, words, context, memory)`.

Union operations synchronously OR validated matches into the supplied bitmap,
without clearing it or changing outside-domain bits. They must accept an empty
key span, handle absent keys and duplicate IN keys, and check cancellation during
bounded work. Their inputs, output, context and scratch are borrowed only through
the call. Posting decoders and pin lifetimes belong to the reader. This lets a
reader bind a dictionary, posting format and backing without changing the common
executor. It does not generate that reader or select component formats itself.

IN receives native bool/int8/int16/int32/int64/float/double keys. Range bounds are
int64 *order keys*, not arbitrary numeric casts of floating values; a float reader
must agree with the facade's canonical order encoding. Logical range conversion
and field-specific key semantics remain the facade/reader's responsibility.

The old Find/Select fallback in NumericQuerySource moved unchanged into the built
Int64Dictionary's Union/UnionRange methods. The public binding no longer depends
on private numeric-key or posting traversal helpers. Other built-in readers keep
their existing Union implementations, including their optimized paths.

## Executor lifetime and results

An executor borrows reader/context/memory for its lifetime. One executor is serial;
independent executors may run concurrently when the reader and any shared context/
memory resource support concurrent use. Output bit_count
must equal DocumentCount. The output owner lives through the synchronous operation.
Overwrite, Union and Intersect preserve all bits outside the specified native view.

Aligned IN can use output directly when input does not overlap it. Other paths use
ceil(DocumentCount/64) scratch words retained for reuse. Range always uses scratch
and skips the reader for an empty interval. A failure may leave partial output;
discard it. Typed reader errors propagate unchanged. Allocator bad_alloc is not
translated by this low-level executor. Its memory resource must outlive retained
scratch. Destroying/moving the reader before the executor is a lifetime violation.

## Verification scope

A public-only consumer links base Avocet and binds compressed-posting and raw-ID
readers to the same executor. Tests cover all seven IN input types, duplicate and
absent values, bounded/empty ranges, all output modes, unaligned views, outside-bit
preservation, overlapping input/output, source errors, invalid output domains,
cancellation and scratch exhaustion. Existing numeric/floating integration tests
exercise the relocated built-dictionary traversal and other built-in readers.
Byte/text execution is described in [byte-query-extension.md](byte-query-extension.md).
These interfaces do not generate generic component registrations or establish a
production memory/performance budget.

## Typed query dispatch and order keys

`avocet/extension/query_dispatch.h` exposes the same
`ExecuteInvertedQuery<Key>(executor, query, output, mode)` used by built-in
backend views. It accepts the facade's `Query<Key>` variant and selects the
existing numeric or byte/text operation. It performs no additional allocation
or storage access of its own; the selected operation retains its existing costs
and error behavior. `InvertedQueryExecutor<Key>` names the corresponding executor.
Construct the executor from a bound source; built-in reader auto-binding remains
private. The supplied reader must represent the same logical Key type as the
Query, especially for promoted float32 versus float64 data.

`avocet/extension/numeric_order.h` publishes the existing `ToOrderKey` conversion
and mixed numeric range normalization. Integers/bool retain their signed int64
value; floating inputs are promoted to binary64 and converted to signed order
keys, canonicalizing both zero signs. This is not a numeric cast of floating
values, a byte serialization, or permission to narrow uint64/double query bounds.
The inverse `OrderedInt64ToFloat64` applies only to floating order keys.

`ToInt64Range(NumericRange)` and `ToFloat64KeyRange(NumericRange)` preserve each
literal's int64/uint64/double type during comparison. They encode empty comparisons
as reversed ranges; readers must implement empty-range semantics. NumericRange
excludes NaN keys and any NaN bound matches nothing. ToOrderKey still preserves NaN
payload bits for term identity; callers must not assume every such order key
participates in numeric range comparisons. Narrow numeric readers retain their
own logical domain validation. These are the original conversion algorithms,
not a new comparison policy or a persisted format change.

A backend can now forward its IndexView::Execute directly to this shared dispatch
instead of duplicating variant visitation, pattern-kind validation or numeric
range conversion. This does not generate a component reader or backend builder.
