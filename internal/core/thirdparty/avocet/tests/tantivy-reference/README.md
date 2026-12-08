# Numeric, byte and UTF-8 keyword query reference

This test-only executable builds real indexes and executes queries using Tantivy
V7 revision `e52ef79b91149dddbd38d889f7a7a2ef7269cf38`, the revision locked by
Milvus's binding. Cargo.lock fixes its transitive dependencies. It is not linked
into Avocet and does not introduce a production Rust or FFI dependency.

Build separately, without overlapping a C++ build:

```sh
CARGO_BUILD_JOBS=16 CARGO_TARGET_DIR=/tmp/avocet-tantivy-reference-target \
  cargo build --locked --release --manifest-path tests/tantivy-reference/Cargo.toml
```

From the Avocet directory, with the native build's shared-library environment:

```sh
python3 tests/integration/tantivy_numeric_differential.py \
  --native /path/to/build/avocet_numeric_differential \
  --tantivy /tmp/avocet-tantivy-reference-target/release/avocet-tantivy-reference \
  --work-dir /tmp/avocet-numeric-query-corpus
```

`--work-dir` retains fixtures and results for reproduction; omitting it uses an
automatically removed temporary directory. CMake optionally registers this as a
CTest when `AVOCET_TANTIVY_REFERENCE_EXECUTABLE` points to the built reference.
CMake never downloads or builds Cargo dependencies automatically.

`phrase-reference` adds real no-score PhraseQuery checks over explicit tokens and
query offsets. Build it with the same locked Cargo command. Then run:

```sh
python3 tests/integration/tantivy_phrase_differential.py \
  --native /path/to/build/avocet_phrase_matcher_differential \
  --tantivy /tmp/avocet-tantivy-reference-target/release/phrase-reference
```

Its fixture protocol is `rows terms queries`, followed by each row's per-term
`count positions...`, then queries `slop count term_id offset ...`. Output starts
with `queries rows` and has one 0/1 row bitmap per query. DocSetCollector disables
scoring; a row fast field preserves original coordinates. Queries with at most
one term use the binding's BooleanQuery fallback. Repeated terms must use distinct
raw positions, including when the input contains duplicate coordinates.

The script checks 149,064 row/query decisions against independent Cartesian
assignments. Its native path writes public Builder components and reads cached
postings/positions with both backings before invoking the private matcher. It
does not exercise a public Avocet Phrase Query, analyzer, scoring or Milvus Reader.
The reference input domain requires raw position + largest query offset <=
UINT32_MAX-2; native uint64 intermediate arithmetic is separately boundary-tested.

The deterministic corpora cover all seven numeric types, empty/multivalue rows,
duplicate/missing keys, dictionary-block boundaries, limits, signed zeros,
infinities, NaN signs/payloads, open/closed/unbounded/reversed ranges, and both IN
paths around 10,000 terms. The reference uses individual TermQuery below that
threshold and TermSetQuery at/above it, matching the binding. An explicit fast
field maps result document addresses to fixture rows. The native executable
checks direct build, memory reopen, file reopen, and Intersect against candidates
before exporting the Overwrite bitmap. All-empty corpora check empty indexes.

This compares new V7 numeric indexes and typed IN/Range. It does not exercise the
Milvus binding itself, legacy V5 indexes, NumericRange's mixed-type bounds,
Milvus NULL/NOT IN handling, Readers, text/positions, or performance. Legacy
negative-zero terms are not present in these newly built indexes. An all-unbounded
range uses the minimum representable term because Tantivy requires a bound that
identifies the field. Rust runs in Release even when the native runner uses ASan.

## Fixture protocol

Tokens are whitespace-separated. Numeric values use unsigned decimal integers:

1. `kind rows queries`. Kinds: 1=int64, 2=bool, 3=int8, 4=int16, 5=int32,
   6=float64, 7=float32, 8=Bytes, 9=Utf8 Keyword.
2. Each row: `count bits...`. Signed integers are sign-extended two's-complement
   uint64, Boolean is 0/1, floats are their raw IEEE bits. F32 uses low 32 bits and
   is promoted to F64 by both engines, as in the binding. For Bytes/Utf8, each value
   is lowercase hexadecimal, or `-` for an empty key. Utf8 must decode strictly. Duplicate values remain.
3. Each query: `0 count bits...` for IN, or
   `1 lower_mode lower_bits upper_mode upper_bits` for Range. Mode 0 is unbounded,
   1 inclusive, 2 exclusive. Unbounded bits are ignored.
4. `2 value` executes a literal Prefix Pattern (kind 9 for the reference).

Each executable takes input and output paths. Output has one line per query,
containing `ceil(rows/64)` hexadecimal uint64 bitmap words in row order. Bit 0
is the lowest row in its word. Bits beyond the row count must be zero. The Python
driver validates dimensions and tail bits, then reports the first differing
query/row with raw input values.

## Byte coverage and a known incompatibility

The existing runner/script filenames are retained. Add `--family bytes` to run
byte fixtures, `--family utf8` for Keyword fixtures, or `--family all` for all types. CTest registers
separate numeric/byte runs and Python driver checks. Bytes are indexed through
Tantivy's `add_bytes_field(..., INDEXED)` and `Term::from_field_bytes`, without a
text analyzer or JSON encoding adapter. A Python byte-to-document model checks
both executables. IN/Range parsing retains owned bytes through synchronous query
execution; hexadecimal wire values preserve NUL and invalid UTF-8.

Four equality fixtures contain 8,793 queries covering all byte values, empty keys
and documents, multivalue/duplicate rows, prefixes, Unicode encoded as bytes,
misses, block boundaries, inclusive/exclusive/reversed/unbounded ranges,
9,999/10,000/10,001-term IN, a >4 MiB prefix dictionary and keys up to 65,530 bytes.
The native runner additionally compares direct, memory-reopened and file-reopened
engines and Intersect against candidates. Queries with neither a lower nor an upper limit
use the empty byte term as the lower anchor in Tantivy, because RangeQuery needs
a field-bearing bound; this includes indexed keys only.

A fifth fixture deliberately **does not claim equality**. Pinned Tantivy truncates
serialized keys at 65,535 bytes in `stacker/src/shared_arena_hashmap.rs`,
`SharedArenaHashMap::mutate_or_create`. `src/schema/term.rs` defines a five-byte
term metadata prefix, leaving 65,530 payload bytes. Bytes flow from
`src/indexer/segment_writer.rs` through `src/postings/postings_writer.rs` into
that map. Query terms remain complete. Distinct long inputs can collapse to the
same indexed prefix, producing both false negatives and false positives relative
to their original values.

The length fixture includes 65,529/65,530/65,531/70,002/131,073-byte keys and prefix
collisions. For its 49 queries, native output must equal the complete-key model,
while the unmodified Tantivy executable must equal a model of truncated indexed
keys with unchanged query keys. **29 query results differ** and are reported as
known incompatibilities. The separate equality fixtures still reject any result
difference. Production Avocet has not acquired truncation or a compatibility mode.
Full replacement cannot be claimed until host key encodings, accepted lengths,
legacy reading and migration policy resolve this boundary. Do not extrapolate
the Bytes-field result to Milvus text/JSON behavior without those adapter traces.

`differential_driver_test.py` checks the byte model, rejects malformed output and
verifies that flipped results (including both executables agreeing incorrectly)
are caught. An actual flipped-native-output wrapper was also rejected at its
first differing query/row. Rust still runs Release under native ASan/UBSan.

## UTF-8 Keyword coverage and token-length incompatibility

Kind 9 uses `TextFieldIndexing` with tokenizer `raw`, fieldnorms disabled and
`IndexRecordOption::Basic`, exactly as `schema_builder_add_field(Keyword)` in
Milvus's V7 binding. RawTokenizer emits one complete token per value, including
empty strings. Term/TermSet/Range queries use `Term::from_field_text`; no analyzer
is run on query input. This tests keywords, not analyzed Text, Phrase or scoring.
The reference passes the original strings unchanged to Tantivy.

Four strict corpora cover 5,118 queries: scalar boundaries, Unicode noncharacters,
NUL, whitespace/newlines, case, composed/decomposed forms, emoji/ZWJ, repeated and
missing values, empty indexes, all range modes, block boundaries, the 10,000-term
IN switch and >4 MiB of prefix keys. A separate Python model compares decoded
Unicode strings, independently of Avocet's physical byte-key ordering. Native
results also agree across direct construction, memory/file reopen and Intersect.

Tantivy's text rule differs from its Bytes rule. In the pinned revision,
`src/tokenizer/mod.rs` defines `MAX_TOKEN_LEN = 65,530` bytes.
`src/postings/postings_writer.rs::index_text` drops each token above this limit
before calling subscribe. It does not retain a shortened prefix. The reference
asserts the linked constant and exercises actual raw-tokenizer text fields.

The separate 69-query length corpus includes ASCII and multibyte strings at
65,529/65,530/65,531 bytes, long shared prefixes and up to 131,073 bytes. Native
output must match complete keys; actual Tantivy output must match removal of
oversized indexed tokens, with original query keys and row coordinates retained.
**42 results differ** and are reported as known incompatibilities, not parity.
This is distinct from the 29 Bytes results affected by truncation. No production
engine filtering or compatibility option is introduced by these tests.

The binding FFI, legacy V5, analyzed tokens/positions, host key-length acceptance,
NULL/NOT IN and Reader/migration policy remain unverified here. In particular,
engine-level NUL agreement does not prove every legacy C-string adapter preserves
NUL. Full replacement remains gated on those host contracts and long-key policy.

## Literal Keyword prefix comparison

`--family prefix` runs opcode 2 through the native Pattern API and the binding's
actual `RegexQuery::from_pattern(regex::escape(prefix) + "(.|\\n)*")` construction.
The previously transitively locked regex 1.13.1 is now an explicit test-only
dependency for identical escaping; no package version or production dependency
changes. The Python Unicode model uses startswith, independently of both native
byte-successor planning and Tantivy's automaton.

Four ordinary corpora contain 363 equal prefix queries, covering empty/NUL keys,
Unicode, case, normalization-sensitive forms, regex punctuation as literals,
newlines, prefix/block boundaries, and direct/memory/file native execution with
both bitmap modes. Separate oversized-token cases have 26 differences among
88 queries due to Tantivy's already-established token dropping.

One additional fixture characterizes a query compilation error, not a result
bitmap: Avocet matches an exact 2,048-byte prefix, but actual Tantivy rejects its
regex with `RegexQueryError` and the 1,000-state limit. The driver requires that
specific error and verifies native results against the Unicode model. Other
reference failures remain failures. Source: pinned tantivy-fst 0.5.0,
`src/regex/dfa.rs::DfaBuilder::build`, `STATE_LIMIT = 1_000`; the limit counts
automaton states, not UTF-8 characters or a universal prefix-byte threshold.
The ordinary corpus uses prefixes up to 520 bytes; long-query support is not
claimed equivalent. Native tests separately verify 131 KiB+ literal prefixes,
FF carry, invalid UTF-8/kinds, cancellation and allocation-failure recovery.

Bytes prefix semantics are tested against original byte strings; this reference
uses Keyword fields and does not establish JSON composite-key pattern behavior.
Host legacy error policy and accepted lengths must resolve both data and query
limit differences before claiming complete replacement.

## Literal suffix queries

Operation `3 <hex-literal>` executes native `PatternKind::Suffix`. The reference
uses actual Keyword RegexQuery with `[\s\S]*` plus the escaped literal. The escape
set is identical to `common/RegexQuery.cpp::is_special`; this is the composed
result of `InvertedIndexReader::PatternMatchImpl(PostfixMatch)` calling
`PatternQuery("%" + EscapeLikePattern(literal))`. Percent, underscore and a
trailing backslash in the literal remain literal characters.

`--family suffix` reverses the prefix fixture's decoded Unicode scalar strings
and adds literal LIKE punctuation cases. Independent Python endswith checks the
original rows. Empty/duplicate/multivalue documents, NUL, newline, normalization,
block boundaries and native direct/memory/file plus Intersect are covered.
Oversized indexed tokens and a 2,048-byte literal regex state-limit error are
characterized separately, not counted as parity. This does not execute Milvus's
C++ Reader or C FFI, and does not establish JSON composite-key behavior.

## Literal substring queries

Operation `4 <hex-literal>` executes native Contains. The real Tantivy Keyword
reference uses `[\s\S]*` + escaped literal + `[\s\S]*`, corresponding to Milvus
InnerMatch's LIKE `%literal%` translation. `--family contains` retains the suffix
edge corpora and adds interior and overlapping matches. Python scalar-string
membership supplies independent expected rows; it does not reuse KMP. Long-token
and 2,048-byte query state-limit cases remain explicit incompatibility fixtures.
This is engine behavior comparison, not execution of the C++ Reader or C FFI.

## LIKE queries

Operation `5 <hex-pattern>` executes native Like. The reference translates `%`
to `[\s\S]*`, `_` to `[\s\S]`, and backslash escapes to literals, using the host
regex metacharacter set, then runs actual Keyword RegexQuery. An independent
Python dynamic program over Unicode scalars supplies expected rows. Native
execution covers direct construction and memory/file reopen plus Intersect.

`--family like` has 613 ordinary queries across four corpora, covering empty and
multivalue rows, escaping, regex punctuation, NUL/newline, Unicode scalars,
normalization-sensitive strings and dictionary block boundaries. A separate
155-query oversized-token corpus has 69 known differences from Tantivy token
dropping. Three single-query fixtures require the exact reference state-limit
error: 2,048 literal ASCII characters, `%` + 128 emoji + `%`, and 512 `_`
wildcards. Native results must still match the complete-key Unicode model.
These are explicit incompatibilities, not parity or a universal length limit.
This harness does not execute the Milvus Reader, C FFI or legacy V5.

## RE2 substring regex queries

The separate `tantivy_regex_differential.py` driver uses native opcode 6. Milvus
RegexMatch uses a RE2 callback during Tantivy term enumeration, not RegexQuery.
The reference's `--dump-terms` mode exports real Keyword terms and block postings
from the built index, preserving the original row coordinate through its fast
field. Every term/bitmap is compared with the independent token-drop model.
`avocet_regex_reference`, linked only to RE2, then applies the host's UTF-8,
dot-newline, PartialMatch semantics to those actual terms and unions postings.
No Avocet matcher/options/engine implementation is linked into that executable.

An independent Python regex-search model covers the declared shared syntax:
literals/escaping, anchors, scalar dots, classes, alternation, counted repeats,
inline case/newline/multiline flags, NUL/newline and Unicode. Strict end anchors
are explicitly paired as RE2 `\z` and Python `\Z`; Python's ordinary `$` behavior
is not assumed equivalent. RE2-specific properties/byte escapes are additionally
covered by native tests, not claimed as Python cross-library syntax parity.

Six corpora contain 747 queries: 612 ordinary/long-pattern agreements and 62 known
token-drop differences among 135 oversized-token queries. The long-pattern corpus
includes 2,048 ASCII literals and 128 emoji, which work through this term/RE2 path
without Tantivy RegexQuery's 1,000-state compilation limit. Native queries execute
on built, memory-reopened and file-reopened engines, including Intersect.
This is engine-level evidence; the host Reader, C callback ABI, legacy V5 and
production necessary-literal RE2 fork remain separate verification gates.

## Private fuzzy matcher comparison

The same Cargo build also emits `fuzzy-reference`. Its explicit source path is
`src/fuzzy_reference.rs`; no production FFI is added. It uses exactly the
already-locked `levenshtein_automata = 0.2.1` dependency and `build_dfa(term)` with
transposition_cost_one=true, as the pinned Tantivy FuzzyTermQuery does. No crate
version changes. CMake finds this executable beside the configured main reference.

`fuzzy_matcher_differential.py` compares the private native matcher, that real
automaton and an independent full-width OSA dynamic program. Four corpora cover
ASCII/Unicode/NUL combinations, adjacent/overlapping edits, empty strings and
256/257-scalar lengths. All 684 queries and 68,364 threshold decisions agree.
Native unit tests additionally exercise 131,072-scalar keys and enforce no
per-key allocations. This verifies the matching primitive, not Tantivy posting
collection, analyzer behavior, public Fuzzy Query or a host Reader; those require
the subsequent query-integration tests.

## Public Fuzzy query comparison

Opcode 7 is `7 distance term_count <hex term>...`, Utf8 only. The main reference
uses the binding's BooleanQuery::new_multiterms_query at distance zero, otherwise
BooleanQuery::union of real FuzzyTermQuery::new(term, distance, true). Terms are
already analyzed; the existing raw Keyword fixture preserves their bytes.
`tantivy_fuzzy_differential.py` compares real original-document row sets with the
native built/memory/file engines and independent full-width OSA. Corpora include
empty terms versus no terms, duplicate/overlapping multi-term unions, empty rows,
Unicode/NUL, transpositions, 256/257-scalar keys, multiple dictionary blocks and
shared postings. The native driver also verifies Intersect on all three engines.
The primitive-only comparison above remains registered. This does not exercise
analyzers, the Milvus Reader, V5 or oversized-token migration policy.

## Match threshold queries

Opcode 8 is `8 minimum_should_match term_count <hex term>...`, Utf8 only.
The reference mirrors match_query_with_minimum: one Occur::Should TermQuery per
already-analyzed clause, including duplicates, and a BooleanQuery minimum of
max(1, requested). Missing terms are retained as clauses. This deliberately uses
the real query/collector path rather than deduplicating query tokens in a model.
`tantivy_match_differential.py` checks both executables against independent set
membership per clause; duplicate indexed values do not count twice. Seven
corpora cover 933 queries, including 255/256/65535/65536 repeated clauses, an
unreachable UINT32_MAX threshold, and 4,101 distinct shared postings crossing the
native batch limit. Native direct, memory/file reopened and Intersect paths run
for every query. Actual analyzers, V5, host Readers and oversized-token policy
are not covered by this test.

## Position export reference

The third explicit Cargo binary is `positions-reference`, from
`src/positions_reference.rs`. Input is a row count followed by one line per row,
`count position...`; values are already nondecreasing token positions for one
term. It builds a real WithFreqsAndPositions index using PreTokenizedString,
validates the original-row fast field, then exports term_freq and positions from
SegmentPostings. Empty rows are retained, and every exported frequency must equal
its position count. This does not run an analyzer or a PhraseQuery.

`tantivy_positions_differential.py` compares 416 rows / 322,450 positions against
the original input and a native driver that encodes/decodes 256-item blocks.
Corpora include repeated positions, block and larger boundaries through 65,536
occurrences, random gaps and no-position documents. The reference accepts only
positions <= UINT32_MAX-2, avoiding the recorder's position+1 sentinel and the
indexing end_position+gap overflow. Native fixed-byte tests separately cover the
complete uint32 domain. This is semantic position preservation, not byte-format
compatibility or a complete Engine/Phrase integration test.
