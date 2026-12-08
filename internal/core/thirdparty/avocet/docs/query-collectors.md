# Shared query collectors

The existing bitmap and clause collectors are available through extension headers:

- `bitmap_ops.h`: UnionDocuments, ValidateBitmap and WriteBitmap.
- `conjunction_bitmap.h`: ConjunctionBitmap for streaming strict intersection.
- `match_counter.h`: MatchCounter for weighted minimum-clause thresholds.

Public aliases retain the original type/function identities. Internal headers
forward to the public declarations; implementations and hot-loop layouts remain
unchanged. These collectors consume decoded document IDs and do not depend on a
dictionary format, posting codec, file layout or cache implementation.

## Input contracts

Backends validate posting data before passing it to collectors. Every docID must
fit the output document domain and counter domain; output words must not alias
input docIDs. The hot collectors deliberately do not repeat these bounds checks.
They do not retain docID spans, so a posting lease can be released after its batch
has been collected. Output/context/counter scratch must remain alive as documented
by each collector. Check cancellation between bounded batches for operations that
are noexcept and have no internal cancellation check.

UnionDocuments ORs IDs into existing words, accepting duplicates and unordered
IDs. ConjunctionBitmap requires an initially zero bitmap and nonempty clauses,
with increasing docIDs supplied in contiguous batches for each clause. Clause IDs
need not be ordered, but a finished clause must not recur. Finish flushes the last
word; the collector is one-shot. Resolve missing/empty clauses before collecting:
an AND with a missing term must produce no matches. Reusing this class does not
supply that dictionary-level orchestration automatically.

MatchCounter saturates at a threshold >= 2 and reports only newly reached rows.
Weight is query-clause multiplicity, not document term frequency. Collect receives
strictly increasing docIDs within a posting batch; each posting must contribute a
row at most once for that clause. A threshold of two uses two bits per document; larger
thresholds require one, two or four bytes per document. Its supplied memory resource
must outlive the counter; allocation failures can escape as bad_alloc. Add/Collect
perform no allocation or cancellation checks. Use separate counters for separate
queries and serialize operations on each counter.

WriteBitmap validates the native output view and merges a complete aligned result
into Overwrite, Union or Intersect output, preserving all outside bits including
unaligned boundaries. The result contains exactly ceil(bit_count / 64) words.
Only word-aligned Overwrite/Union permits the result to equal its destination;
other cases must not overlap. These operations can leave partial output on
cancellation: discard the current result/state after failure.

## Composition verification

A public-header-only consumer uses the same collectors with two dictionaries
(production FST metadata and a fixture sorted array) and two posting formats
(production compressed lists and fixture little-endian uint32 arrays). Distinct
batch boundaries exercise streaming rather than whole-list conversion. Independent
arithmetic predicates check OR, AND and weighted thresholds. All three result modes
are checked bit-for-bit on an unaligned output, including outside-bit preservation.
Cancellation and scratch-allocation failures are covered separately.

These are reusable query building blocks, not the complete L3 query interface.
Dictionary lookup, absent clauses, batch/lease planning, phrase/regex/fuzzy queries
and registration of complete combinations remain the owning backend's concern
until the shared orchestration interfaces are published.

## Shared phrase matching

`avocet/extension/phrase_matcher.h` exposes `extension::PhraseMatcher`, with
its existing implementation and type identity. It takes query term identities,
uint32 token offsets and a slop bound. It copies identity relationships and
normalized offsets during construction, without retaining term strings. Scratch
is O(query clauses); the non-null memory resource must outlive the matcher.
Use one matcher serially, reusing it across documents with fresh cursors.

The backend first intersects document postings and checks position capability.
For each candidate document, `Matches` consumes one fresh forward position cursor
per input clause. `Seek(target)` returns the current or next position >= target,
as an optional value or nullable pointer. Positions must be nondecreasing;
identical terms must reference the same position list. Repeated terms must use
distinct position values, even if the encoded list contains duplicates. Distinct
terms may share a position. Matching bounds the spread of position-minus-offset
by slop; it does not compute scores or tokenize input.

`HasRequiredOccurrences` can reject repeated terms using counts before loading
position lists. This is only a prefilter: duplicate position values can still
prevent a match. `MatchesSingleCursor` is available only when
`IsSingleCursorPair()` is true. Ordinary `Matches` needs only `Seek`; lazy-group
priming and buffered read callbacks are optional advanced cursor protocols used
by the existing cached reader. The backend owns their preparation and pins.
Cursors exposing `NeedsGroup` must also implement the existing group-bound and
batch-seek protocol; simply adding that method does not make a cursor compatible.

The matcher retains no position bytes or read lease. A backend must retain those
owners while its cursors use them, including through synchronous read callbacks.
Cancellation and cursor exceptions propagate unchanged; discard consumed cursors
on failure, but the plan can be reused. Allocation failures may escape as
`std::bad_alloc`; mismatched clause/offset or cursor counts are internal contract
errors. Empty queries/lists do not match.

A public-header-only, base-library consumer compares raw uint32 cursors with the
production compressed position codec against an independent pairwise oracle.
It covers exact/slop queries, duplicate terms and positions, uint32 boundaries,
plan reuse, typed read failure, cancellation and rejected scratch allocation.
The existing matcher tests continue to cover multi-clause and lazy-group paths.
This exposes the matching component, not the complete byte query executor.

## Request scratch budget

`avocet/extension/query_memory.h` exposes the existing QueryMemoryResource.
An extension View can declare this resource before its executor, initialize it
from QueryConfig.max_scratch_bytes, then pass its address to the bound executor.
Destruction must release the executor and its scratch before the resource; any
other PMR containers using it obey the same rule. The captured, non-null upstream
resource is borrowed and must outlive it. Serialize all allocations and releases.

The limit counts requested live bytes, including old and new allocations during
container growth. Only successful allocations are charged, and deallocation
subtracts the original requested size. Exceeding the limit or an upstream
bad_alloc yields InsufficientResource. Other upstream exceptions propagate.
Used() is the current charge, not cumulative bytes or an estimate of RSS. This
resource does not own outstanding allocations or free them on destruction.

The budget excludes allocator metadata, caller output, cache/pin storage, and
allocations that bypass this resource. It is not a total request-memory limit.
Retained executor capacity remains charged until released; a failed query's
partial output is discarded. Zero budget can still permit aligned IN when it
borrows output and the reader needs no allocation.

The registered envelope fixture now binds its two dictionary choices and two
posting choices to the common NumericQueryExecutor and typed query dispatch.
The same View declares QueryMemoryResource before that executor. Sync/async reopen,
Index-owner release, range/mixed-bound queries, all output modes, shifted output,
scratch rejection followed by allocation-free IN, and cancellation are checked
for all four combinations. These are tiny fixture backends with explicit component
writing; they do not replace the still-pending production composition builder.
