# Shared byte and text query execution

`avocet/extension/byte_query.h` exposes `extension::ByteQueryExecutor` and
`ByteQuerySource`. Construct the executor from `ByteQuerySource::Bind(reader)`,
a borrowed context and a non-null scratch memory resource. The original type
identities, layouts and query implementation remain unchanged. Concrete internal
reader constructor overloads remain for compatibility; extension backends use
the source constructor.

The executor provides IN, range, prefix, literal/LIKE/regex filtering, minimum
clause matching, fuzzy matching and phrase matching. It does not tokenize text,
apply row validity, resolve MVCC or select a dictionary/posting/cache format.
`Match`, `Fuzzy` and `Phrase` are UTF-8 text operations; the caller must use them
with a UTF-8 reader. `PrefixedUtf8Pattern` is for Bytes readers whose selected
binary-prefixed keys have UTF-8 suffixes. The typed index facade supplies these
capability restrictions; this lower-level executor does not repeat all of them.

## Reader contract

Bind borrows an immutable, stationary reader, snapshots its document count, key
type and capabilities, and stores a static operation table. It does not allocate
or own the reader. The reader provides:

- `DocumentCount()`, `KeyType()` (`extension::ByteKeyType::Bytes` or `Utf8`) and
  `HasPositions()`.
- `Union(keys, bitmap, context, memory)` for arbitrary input keys, including
  duplicates, absent keys and empty input.
- `All(keys, bitmap, context, memory)` for strict intersection of sorted unique
  keys. A missing clause produces no matches. The bitmap starts zero.
- `Match(keys, bitmap, MatchCounter&, context, memory)` for weighted minimum-clause
  matching. Duplicate query terms contribute their multiplicity, not document
  term frequency; each clause contributes a document once. The shared counter
  reports when a document first reaches the threshold.
- `UnionRange(range, bitmap, context, filter, prefix_filter, memory)`. The older
  five-argument form omitting prefix_filter is also accepted. Bounds use byte
  ordering and may contain non-UTF-8 sentinels produced by prefix planning, even
  for a UTF-8 reader. Apply both bounds and the full key predicate. Reversed or
  otherwise empty intervals produce no matches; this executor calls the reader
  for them. Prefix rejection and KeyFilterResult skip hints are optional
  optimizations, not substitutes for evaluating a complete key.
- `Phrase(keys, PhraseMatcher&, bitmap, optional<BitmapView> candidates, context)`.
  Intersect candidate documents before reading their positions. A supplied
  candidate view can have a nonzero bit offset. The reader must retain position
  bytes/pins through cursor use. Multi-term queries require HasPositions();
  zero/one-term phrase queries instead use IN, as before.

All operations are synchronous and OR matches into their bitmap. Union and
Match can receive existing output bits; do not clear them. Other paths use
initially zero scratch. Only docIDs in the logical domain may be written.
Readers must check cancellation during bounded work, retain no call arguments,
and release their own pins on success and failure. Counter, matcher, filters,
automata and memory are borrowed through the call. A callback must not outlive it.

Readers can additionally provide `SupportsIntersection()` and
`Intersect(automata, bitmap, context, memory)`. Return true only when this method
exists and can union keys accepted by any of the supplied automata. Otherwise
omit the capability or return false: the executor uses filtered range traversal.
The concrete in-memory dictionary specialization retains its original optimized
cursor traversal and posting decoding in an internal translation unit; it is not
part of the generic binding.

## Fuzzy and phrase components

`extension/levenshtein_automaton.h` exposes the existing LevenshteinAutomaton.
It implements Unicode OSA distance 0..2 (including adjacent transpositions),
consuming UTF-8 bytes without normalization or scoring. It owns query scalars
using a borrowed memory resource. States belong to their automaton or its moved-to
owner; they cannot be reused with another automaton. Step/Accept/NextRanges are
bounded, allocation-free and safe for concurrent immutable access; the caller
checks cancellation between steps. Advance checks cancellation while consuming
bytes. Dead/partial UTF-8 states cannot accept. Its byte-length bound applies to
complete keys, never prefixes. Construction validates query UTF-8 and distance;
typed failures and allocator failures keep their existing behavior.

`extension/phrase_matcher.h` provides phrase evaluation over reader-owned position
cursors; see [query-collectors.md](query-collectors.md#shared-phrase-matching).
Neither component owns backing storage or pins.

## Lifetime, output and failures

The reader, context and scratch resource must outlive the executor; reader moves
invalidate a binding. One executor is serial. Separate executors can run in
parallel only if shared reader/context/resource use is safe. Query inputs and
output owners remain alive through the synchronous call. Output bit_count must
equal DocumentCount. All result modes preserve bits outside the native output
view, including unaligned offsets. IN and minimum-clause matching may borrow
aligned output when alias checks permit; other paths retain ceil(documents/64)
scratch words. Regex, fuzzy and phrase planning have additional allocations;
this interface does not impose a total query budget by itself.

Reader errors and cancellation propagate without conversion. Allocator failures
may escape as bad_alloc. A failure can leave partial output; discard that result.
This low-level API retains the original validation categories and is not a new
Milvus error-classification boundary.

## Verification scope

A public-header-only reader test links only base Avocet. It covers IN, ranges,
prefix/LIKE/regex, duplicate-clause thresholds, strict AND, phrase candidates,
fuzzy filtered scans and reader-owned automaton intersection. Tests exercise all
output modes, unaligned views and outside-bit preservation, aliased query text,
reader errors, cancellation and scratch exhaustion. Existing built-in integration
tests cover the actual dictionary, posting and cached-reader implementations.
This does not generate a backend from a component configuration or establish
production-scale cold-read/performance guarantees.

For the facade's typed `Query<Bytes>` and `Query<Utf8>` variants, use
`ExecuteInvertedQuery<Key>` from `extension/query_dispatch.h`. Built-in and
extension views share this dispatch, including the distinction between literal
prefix and other pattern kinds. It retains the existing invalid-pattern rejection
and forwards each operation to ByteQueryExecutor. See the
[typed dispatch contract](numeric-query-extension.md#typed-query-dispatch-and-order-keys).
