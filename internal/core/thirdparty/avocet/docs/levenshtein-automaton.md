# Stateful Levenshtein matching

`LevenshteinAutomaton` supplies the state kernel for Resident UTF-8 BlockTree
intersection in `ByteQueryExecutor::Fuzzy`. Inline and legacy sorted
dictionaries retain `FuzzyMatcher`. Distance zero retains exact lookup. The
storage format and Reader interfaces do not change.

## Reference and semantics

The degree-1 and degree-2 transposition tables come from Lucene 10.6.0, commit
`4ae946e5a9b99d1e22c23865c99e561b8dcc9d71`, specifically
`Lev1TParametricDescription.java`, `Lev2TParametricDescription.java`, and the
parametric-state interpretation in `LevenshteinAutomata.java`. The revision and source
hashes are recorded by the table extraction script. The Apache and generator
attributions are retained in `NOTICE`; the repository contains the Apache license.

The language is Unicode scalar optimal string alignment (OSA) distance 0..2.
An adjacent transposition costs one edit. It does not implement unrestricted
Damerau distance, Lucene scoring/maxExpansions, prefix-length restrictions or
Lucene FuzzyQuery's additional short-term policy. The existing independent dense
OSA oracle is authoritative for Milvus semantics. No normalization occurs.

## State and transitions

A state packs a 32-bit query position, 21-bit partial scalar, 6-bit parametric
shape, 2-bit remaining-byte count and 3-bit UTF-8 width into one 64-bit value.
This is an in-memory value, never a serialized bit-field layout. A compile-time
check keeps the generated shape count below the reserved dead-state value. `Start`, `Step`, `Accept` and
`NextRanges` operate on value states. A dictionary traversal can retain a state
per frame and restore it on return from a child, without comparing complete keys
to recover a shared prefix. States belong to their producing automaton or its
moved-to owner. They contain no pointers into the source query or an open context.

The packed upstream tables expand at compile time into 17,664 bytes of immutable
transition records shared by the process, avoiding per-byte packed-field decoding.
There is no per-query expanded table allocation. The parametric tables examine at most `2 * edits + 1` query scalars. A non-query
symbol in that window has characteristic vector zero; only those at most five
symbols need separate transition checks. Consequently the possible scalar labels
form at most eleven intervals. `NextRanges` projects these intervals onto the
next UTF-8 byte, excluding surrogates, overlong encodings and values above U+10FFFF.
The projection crosses at most four UTF-8/domain boundaries, so sixteen stored
byte intervals suffice. Adjacent byte intervals merge regardless of their eventual
scalar destination; `Step` computes the actual destination. These intervals are
for traversal pruning, not a serialized DFA transition table.

An incomplete UTF-8 scalar can be live but never accepting. A byte with no legal
completion enters the dead state, as do malformed encodings; the dead state is
absorbing. Query input is validated before construction and malformed native input
raises the same `UnexpectedError` as the existing matcher. Unsupported edit
limits remain `InvalidParameter`.

The constructor reuses the existing two-pass scalar decode, moved into the shared
UTF-8 module with both validation passes and cancellation checks preserved. It owns
one PMR scalar buffer, proportional to the number of query scalars. There is no
63-scalar fallback threshold. State positions are uint32; larger queries fail with
`InsufficientResource`. A null resource is `UnexpectedError`. Allocation failures
retain the supplied resource's behavior, including the existing typed query-budget
adapter. The constructor retains neither source query bytes nor context. The memory
resource must outlive the automaton.

Single-state operations perform bounded work and allocate nothing. Cancellation remains
the consuming traversal's responsibility between steps; a state step does not
retain or access an operation context. Independent states can concurrently use an
immutable automaton. Query cursors must still account their own frame storage.

`Advance` consumes a borrowed suffix, returning a state and consumed byte count.
Complete UTF-8 scalars use direct scalar transitions; partial or invalid sequences
retain byte-wise state handling. It allocates nothing and checks cancellation at
entry/exit and after at most 259 consumed bytes. The cursor may reject the consumed
prefix only when all automata are dead. `MayMatchByteLength` supplies conservative
bounds for complete UTF-8 keys; a failed length bound must never reject extensions
of that key. Partial-scalar completion checks do not construct full label ranges.

This is an on-demand interpretation of Lucene's parametric tables with byte-range
projection, not Lucene's materialized UTF-8 DFA. Whether to materialize/cache byte
transitions is a performance decision still requiring comparison. The state API
allows either implementation without reverting to complete-key callbacks.

## Reproducing the tables

Download the two unmodified Java files at the pinned commit from Apache Lucene's
`lucene/core/src/java/org/apache/lucene/util/automaton/` directory into a source
folder, then run from the Avocet directory:

```
python3 tools/generate_levenshtein_tables.py --source-dir /path/to/sources --output src/dictionary/matching/levenshtein_tables.h
python3 tools/generate_levenshtein_tables.py --source-dir /path/to/sources --output src/dictionary/matching/levenshtein_tables.h --check
```

The extractor refuses mismatched source SHA-256 or packed table dimensions before
writing anything. Generation and `--check` require clang-format 15 and use the
repository's C++ formatting configuration. It extracts data only; Java, network access and the generator
are not build/runtime dependencies. Do not hand-edit the generated header.

## BlockTree traversal and validation

The standalone test compares all 341 words of length 0..4 over a mixed ASCII,
Chinese and supplementary-character alphabet at all three edit limits against an
independent dense OSA calculation. It also tests 4,000 random/long-word mutation
cases, UTF-8 boundaries and malformed encodings, all 256 outgoing bytes for sampled
states, state restoration, concurrency, no-allocation state operations, budgets,
allocation failure and cancellation. Generated data is independently reproduced
from pinned upstream files. These tests do not prove a query-time speedup.

`BlockTreeDictionaryView::IntersectCursor` keeps each frame's automaton states
in a flat PMR buffer. A second buffer advances candidates through suffix bytes;
returning from a child restores its parent's states without comparing full keys.
The union of live next-byte intervals skips disjoint floor blocks before reading
them, rejects entries by leading byte, and ends a group past its last possible
label. An accepting prefix still visits its first floor to preserve empty suffixes.
Children continue the terms index from the parent node through `Descend`.
Only accepted terms copy their full key and decode posting metadata. Dead suffix
prefixes borrow immutable dictionary bytes and reuse `NextKey`'s prefix skipping.
Complete terms that violate every automaton's byte-length bounds are skipped
without advancing states; such a rejection does not skip later extensions.

Multiple query automata are ORed in one ordered traversal, returning each term
once. Existing posting accumulation and Overwrite/Union/Intersect bitmap handling
remain shared. Automata and dictionary views stay stationary and outlive the
cursor; query scratch and context also outlive it. Returned keys expire on the
next cursor operation. Discard the cursor after an exception. Cancellation is
checked between frames, bounded suffix chunks and batches of automata; every
frame/state/key allocation uses the supplied scratch resource.

The intersection test compares mixed Unicode dictionaries, including block prefixes
inside scalars, with the independent OSA oracle. Protected pages make access to
rejected child/floor blocks fail, including through `ByteQueryExecutor::Fuzzy`;
scratch measurements reject copying long nonmatching keys. Allocation failure,
cancellation, exact/insufficient budgets and bitmap merge modes are also checked.
Parent-node continuation covers both compact and legacy index encodings.

Actual Reader differential tests and same-round benchmarks/perf remain the basis
for judging speed. The state representation can still cost more than compiled byte
transitions, especially for UTF-8; structural pruning alone is not a speed guarantee.
