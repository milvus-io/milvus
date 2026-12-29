# Typed JSON filter paths: correctness foundation

## Scope

This first implementation adds an internal representation that distinguishes
`j["a"][1]` (array offset) from `j["a"]["1"]` (object member). Production parsers
continue to emit legacy plans. Only tests in `planparserv2` can set the unexported
visitor argument `typedJSONPaths`; there is no runtime configuration switch.

The feature covers JSON filter predicates. Whole-field null checks, ordinary
ARRAY subscripts, struct leaf IDs and MATCH scopes retain their current encoding.
Projection, function-chain inputs, grouping, search aggregation and index DDL
still use their existing JSON Pointer interfaces. `cgo_msg.proto` is unchanged.

## Wire contract

`ColumnInfo.access_path` is an optional message containing a nonempty sequence of
`PathStep` messages. Each step selects either `object_key` (string) or
`array_index` (nonnegative int64). Message/oneof presence preserves both an empty
object key and offset zero. A typed path is allowed only on JSON, cannot coexist
with nonempty `nested_path`, and cannot represent the whole field. Unknown or
unset selectors and malformed plans fail during plan construction.

Old nodes ignore unknown protobuf fields. Therefore typed plans must never be
sent to old QueryNodes. Production activation requires a separate capability or
whole-cluster-upgrade gate; this change does not supply that gate.

## Parser and expression identity

The typed scanner respects quotes, escapes, raw literals and encoding prefixes,
while preserving the existing JSON-identifier key-decoding rules. Empty string
keys remain rejected by the parser; the wire representation can express them.
The existing lexer rejects negative, signed and leading-zero array offsets.
Dynamic field names become initial object-key steps.

Shared Go helpers cover path presence, column cloning, canonical column identity,
index-path eligibility and display. Rewriter identity includes legacy/typed mode
and the kind and length of every step. EXISTS/NULL lowering clones complete column
metadata. Explain renders keys with quotes and offsets without quotes.

C++ ColumnInfo validates the wire contract, includes typed steps in equality and
ordering, and uses a versioned path identity in cache signatures. Legacy, typed
Key("1") and typed Index(1) have separate memory and disk cache entries. Nullable
metadata is included consistently in equality and signatures.

## Raw execution

The common reader checks the required container at every step. A key never
indexes an array; an index never looks up an object member. Missing keys,
out-of-bounds offsets and container/type mismatches feed each operator's existing
result/validity rules. Numeric comparison and conversion rules remain unchanged.

Supported operators are scalar comparisons, string patterns (including regex),
array equality/inequality, IN, ranges, arithmetic comparisons/array_length,
EXISTS and JSON contains/all/any. JSON-path IS NULL and IS NOT NULL lower to
NOT EXISTS and EXISTS. EXISTS retains recursive non-emptiness: null and recursively
empty containers are absent, while empty strings, zero and false exist.

Other column-bearing operators reject typed plans before evaluation, including
bloom membership, standalone column/call operands and direct typed NullExpr.
Whole-field NullExpr retains its existing behavior.

## Fast paths and compatibility

This change only adds container constraints. It does not normalize stored object
keys or change an operator's key matching: ondemand readers keep their raw-key
lookup, and existing DOM-based operators keep their DOM lookup. For example,
matching a stored key spelled "\u0061" against "a" remains an existing reader/index
behavior, not a new typed-path guarantee. A future key-normalization fix must
address writers, readers and historical indexes together in a separate change.

A typed path can reuse legacy JSON indexes only when every step is an object key
and every key is nonempty and has none of the shapes `0|[1-9][0-9]*`.
Empty keys are excluded because legacy pointer tokenization drops trailing empty
components. Noncanonical numeric keys such as `"01"` and `"+1"` rely on the
index projection also using strict JSON Pointer lookup, not just `path_exists`. This guard proves the container traversal
constraint; existing index casting, numeric precision, null and operator-specific
eligibility checks remain in force. An array step or a numeric-shaped key falls
back to raw evaluation. The result is isolated from legacy result-cache entries.

Typed stats are disabled in this phase. Current stats writers record raw JSON key
spellings, while shared BSON readers may expose decoded keys. A subsequent stats
optimization needs a writer/format coverage guarantee as well as numeric precision,
historical empty-string and validity guards; it must preserve each operator's raw
semantics and cannot infer a missing value from missing stats alone.

## Validation and subsequent phases

Tests cover parser/rewriter preservation, protobuf round trips, array versus
numeric-object-key semantics, sequential and offset evaluation, validity under
NOT, leaf emptiness, and cache identity. Additional fixtures exercise existing
JSON indexes and both cache backends. Tests and codecheck are run through the
Milvus Dev CLI; task acceptance is not a passing result.

After this foundation is validated, the next phase may add typed stats using the
object prefix before the first array step, with a typed suffix reader. Production
activation remains a separate final phase after all compatibility gates are met.
