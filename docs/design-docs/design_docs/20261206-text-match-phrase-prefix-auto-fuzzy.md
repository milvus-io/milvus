# Design: Analyzed phrase-prefix and prefix-protected AUTO fuzzy text predicates

**Issue:** #55089
**Type:** Enhancement (filtering only — not BM25 scoring, not predicate scoring, not pagination)
**Status:** Proposed

## 1. Goal

Extend the existing boolean text predicates `PHRASE_MATCH` and `TEXT_MATCH_FUZZY` with:

1. **Analyzed phrase-prefix matching** — `PHRASE_MATCH(field, query, prefix_last=true)` expands only the last analyzed token to indexed terms beginning with it, preserving positions/gaps and slop semantics.
2. **Prefix-protected AUTO fuzzy matching** — `TEXT_MATCH_FUZZY(field, query, max_edit_distance="AUTO", prefix_length=N)` protects the first `min(prefix_length, token_length)` Unicode code points of each analyzed token from edits, and automatically chooses edit distance by analyzed token length (0–2 → 0, 3–5 → 1, 6+ → 2).

Both are opt-in extensions; existing calls must keep identical behavior and results.

## 2. Scope — in

- Parser grammar (`Plan.g4`) and visitor (`parser_visitor.go`)
- Protobuf (`plan.proto`) — `UnaryRangeExpr.ExtraValues`
- C++ execution layer (`UnaryExpr.cpp`, `ITextMatchReader.h`, `TextIndexReader.*`)
- Tantivy Rust bindings (`index_reader_text.rs`, `index_reader_text_c.rs`)
- Parser, C++, and Rust tests covering acceptance examples from issue #55089

## 3. Scope — out

- BM25 scoring or arbitrary predicate scoring
- Pagination
- Raw-string `LIKE`/regex changes
- Materialized token-prefix indexes (schema changes / backfill)
- Custom AUTO thresholds
- Cross-engine equivalence with Elasticsearch/OpenSearch (controls are informed by them only)

## 4. Grammar changes (`Plan.g4`)

### New lexer tokens (case-insensitive soft keywords)

```
PREFIX_LAST: 'prefix_last' | 'PREFIX_LAST';
PREFIX_LENGTH: 'prefix_length' | 'PREFIX_LENGTH';
MAX_EDIT_DISTANCE: 'max_edit_distance' | 'MAX_EDIT_DISTANCE';
MAX_EXPANSIONS: 'max_expansions' | 'MAX_EXPANSIONS';
```

These are added to `fieldName` so a real column literally named `prefix_last`, etc. still works in scalar expressions and templates.

### `PhraseMatch` rule

Before:
```
PHRASEMATCH'('fieldName',' expr (',' expr)? ')'
```

After:
```
PHRASEMATCH'('fieldName',' expr (',' expr)? (',' phraseMatchOption)* ')'
```

`phraseMatchOption`:
```
PREFIX_LAST ASSIGN BooleanConstant
| MAX_EXPANSIONS ASSIGN IntegerConstant
```

Legacy `PHRASE_MATCH(f, "q")` and `PHRASE_MATCH(f, "q", slop)` remain valid.

### `TextMatchFuzzy` rule

Before:
```
TEXTMATCHFUZZY'('fieldName',' expr ',' Identifier ASSIGN IntegerConstant ')'
```

After:
```
TEXTMATCHFUZZY'('fieldName',' expr ',' fuzzyOption (',' fuzzyOption)* ')'
```

`fuzzyOption`:
```
MAX_EDIT_DISTANCE ASSIGN (IntegerConstant | StringLiteral)
| PREFIX_LENGTH ASSIGN IntegerConstant
| MAX_EXPANSIONS ASSIGN IntegerConstant
```

Legacy `TEXT_MATCH_FUZZY(f, "q", max_edit_distance=K)` for `K in 0..2` remains valid and uncached.

### Validation (visitor, not grammar)

- Reject duplicate option names
- Reject unknown option names
- Reject wrong types (e.g. `prefix_last=5`)
- Reject negatives and overflow
- `max_edit_distance` numeric must be in `0..2`; string must be exactly `"AUTO"`
- `max_expansions` must be positive integer within server limit
- `prefix_length` must be non-negative integer

## 5. Protobuf changes (`pkg/proto/plan.proto`)

`UnaryRangeExpr` already has:
```
repeated GenericValue extra_values = 5;
```

No new proto fields strictly required — the four options can be carried as additional `GenericValue` entries in `extra_values`, keyed by position:

| Index | Meaning | Type |
|-------|---------|------|
| 0 | slop (phrase) or max_edit_distance numeric (fuzzy) | Int64 |
| 1 | prefix_last (phrase) or prefix_length (fuzzy) | Bool / Int64 |
| 2 | max_expansions (phrase/fuzzy) | Int64 |

Regenerate Go bindings after `.proto` edit if any structural change is made.

## 6. Parser visitor changes (`parser_visitor.go`)

### `VisitTextMatchFuzzy`

- Iterate all `fuzzyOption` entries
- For each option, read option name and value
- Validate: no duplicates, no unknown names, valid types/ranges
- Build `ExtraValues` slice:
  - `max_edit_distance` → `NewInt(k)` for `0..2`, or `NewString("AUTO")` → encoded as `NewInt(-1)` for AUTO
  - `prefix_length` → `NewInt(n)`
  - `max_expansions` → `NewInt(n)`
- Preserve legacy behavior when no options present (single `NewInt(maxEditDistance)`)

### `VisitPhraseMatch`

- Read existing slop expression (unchanged)
- Iterate `phraseMatchOption` entries
- For `prefix_last` → `NewBool(true/false)`
- For `max_expansions` → `NewInt(n)`
- Append to `ExtraValues` after slop

## 7. C++ execution changes

### `ITextMatchReader.h`

- Add `PhraseMatchQueryExt(query, slop, prefix_last, max_expansions)` pure virtual method
- Add `FuzzyMatchQueryExt(query, max_edit_distance, prefix_length, max_expansions)` pure virtual method
- `max_edit_distance` uses `-1` (int64_t) to mean "AUTO"

### `TextIndexReader.h/cpp`

- Declare and implement overrides for the new Ext methods
- Forward to Tantivy wrapper extended methods

### `tantivy-wrapper.h`

- Add `phrase_match_query_ext` and `fuzzy_match_query_ext` wrapper methods
- Call Rust C bindings with new parameters

### `UnaryExpr.cpp`

- Parse `ExtraValues` encoding: size 1 = legacy, size 3 = extended
- Dispatch to `*Ext` methods when 3 extra values present

## 8. Tantivy Rust changes

### `index_reader_text.rs`

#### Phrase-prefix
- Analyze query with field analyzer
- All tokens except last → exact term match
- Last token → prefix expansion to indexed terms beginning with it
- Preserve analyzed positions/gaps and slop semantics
- `max_expansions` defaults to 50 in prefix mode; capped at documented server limit
- Deterministic expansion selection; capped query not documented as exhaustive

#### Prefix-protected AUTO fuzzy
- Per analyzed query token:
  - Protect first `min(prefix_length, token_length)` Unicode code points from edits
  - Apply edits only to remaining suffix
- `max_edit_distance="AUTO"`:
  - token length 0–2 → 0 edits
  - token length 3–5 → 1 edit
  - token length 6+ → 2 edits
- Measure Unicode code points, not UTF-8 bytes / UTF-16 units / raw-input length
- Retain OR across analyzed tokens; empty analyzed query → no matches
- `max_expansions` caps per-token dictionary expansion when provided; legacy behavior preserved when omitted

### `index_reader_text_c.rs`

- Add `tantivy_phrase_match_query_ext` and `tantivy_fuzzy_match_query_ext` extern "C" functions

## 9. Backward compatibility

| Call | Behavior |
|------|----------|
| `PHRASE_MATCH(f, "q")` | Unchanged |
| `PHRASE_MATCH(f, "q", 1)` | Unchanged |
| `TEXT_MATCH_FUZZY(f, "q", max_edit_distance=2)` | Unchanged, uncached |
| `TEXT_MATCH_FUZZY(f, "q", max_edit_distance="AUTO", ...)` | New |
| `PHRASE_MATCH(f, "q", prefix_last=true, ...)` | New |

## 10. Acceptance examples (from issue #55089)

Controlled whitespace tokenizer, lowercasing, no stemming/stop words/synonyms.

### Phrase-prefix

| Predicate | Text | Expected |
|-----------|------|----------|
| `"senior eng"`, prefix on, slop 0 | `Senior Engineer` | Match |
| `"senior eng"`, prefix on | `Senior Reengineering` | No match |
| `"senior eng"`, prefix on | `Engineer Senior` | No match |
| `"senior eng"`, prefix on, slop 0 | `Senior Software Engineer` | No match |
| `"senior eng"`, prefix on, slop 1 | `Senior Software Engineer` | Match |
| `"sen eng"`, prefix on | `Senior Engineer` | No match |
| `"eng"`, prefix on | `Software Engineer` | Match |
| Legacy `"senior eng"` | `Senior Engineer` | Existing exact behavior |

### Fuzzy

| Predicate | Text | Expected |
|-----------|------|----------|
| `"engineer"`, AUTO, prefix_length 1 | `Enginer` | Match |
| `"engineer"`, AUTO, prefix_length 1 | `Angineer` | No match |
| Either new predicate | Missing/NULL field | No match |
| Either new predicate | Empty analyzed query | No match |

### Also test
- AUTO boundaries at lengths 2/3/5/6
- Unicode lengths
- Analyzer position gaps
- Repeated/multiple tokens
- More than 50 possible expansions
- Invalid options
- Fields named after every option
- Old calls before/after (including numeric fuzzy first-character edits)
- Growing/sealed data, scalar query/count, search-filter use

## 11. Tests

- Parser unit tests for new grammar rules and rejection of invalid options
- C++ execution tests for option pass-through
- Tantivy Rust unit tests for phrase-prefix expansion and AUTO fuzzy distances
- End-to-end tests matching the acceptance table above

## 12. Related issues

- #50920: baseline fuzzy filtering
- #50921: fuzzy BM25 scoring
- #50922: shared term-dictionary infrastructure
- #50926: Elasticsearch/OpenSearch alignment epic
- #55090: gated predicate coverage scoring (companion)
- #55091: computed scores with ordinary Query (companion)

## 13. Open questions

- Whether to introduce a dedicated options wrapper message in proto vs. extending `repeated GenericValue` encoding
- Documented server limit for `max_expansions` cap
- Whether `max_expansions` cap is per segment or over wider dictionary
