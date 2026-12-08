# Build and query a text index

A search for `red` matches both sentences below. The exact phrase `red fox`
matches only the first. This example shows how a Milvus adapter can preserve
that distinction when it passes analyzer output to Avocet.

**Prerequisite.** This revision includes a recording backend for tests.
The expected bitmaps below describe a backend that executes text queries.
The C++ functions share the includes in the first snippet. They require
a registered `avocet::Utf8` backend with position support. The host supplies
the analyzer, storage callbacks and operation context. See the
[API contracts](api.md) for the lifetime of each argument.

## Map input rows to bitmap bits

Assume the analyzer emits lowercase terms with these positions.

| Row ID | Host value | Tokens | Positions |
| --- | --- | --- | --- |
| 0 | `red fox jumps` | `red`, `fox`, `jumps` | 0, 1, 2 |
| 1 | `red quick fox` | `red`, `quick`, `fox` | 0, 1, 2 |
| 2 | NULL | none | none |
| 3 | empty string | none | none |

Use the same analyzer settings for the document and the query. Preserve the
positions it reports, including gaps left by removed tokens. Renumbering tokens
can turn a gap into an exact phrase match.

Each row has a bit, even when it has no tokens. Rows 2 and 3 both produce
zero hits, but only row 2 is null. Here the adapter keeps the validity vector
`[true, true, false, true]` so Milvus can apply null semantics when combining
or negating predicates. Standalone callers can instead enable
[stored row validity](api.md#optional-row-validity).

## Build and write the index

Each Arrow list represents one row. Each element in the list pairs a term
with its position. Call `AppendNull()` for row 2 and append an empty list for
row 3. If you used [`RegisterText`](api.md#backend-registration-and-selection),
set `build_options["inverted_backend"] = "text"` before calling
`BuildTextIndex`.

```cpp
#include <arrow/api.h>
#include <array>
#include <vector>
#include <memory>
#include <string_view>
#include <utility>

#include "avocet/inverted_index.h"

arrow::Result<std::shared_ptr<arrow::Array>>
AnalyzeRows() {
    auto* pool = arrow::default_memory_pool();
    auto terms = std::make_shared<arrow::StringBuilder>(pool);
    auto positions = std::make_shared<arrow::UInt32Builder>(pool);
    auto token_type =
        arrow::struct_({arrow::field("term", arrow::utf8()),
                        arrow::field("position", arrow::uint32())});
    auto tokens = std::make_shared<arrow::StructBuilder>(
        token_type,
        pool,
        std::vector<std::shared_ptr<arrow::ArrayBuilder>>{terms, positions});
    arrow::ListBuilder rows(pool, tokens);

    ARROW_RETURN_NOT_OK(rows.Reserve(4));
    ARROW_RETURN_NOT_OK(tokens->Reserve(6));
    ARROW_RETURN_NOT_OK(terms->Reserve(6));
    ARROW_RETURN_NOT_OK(terms->ReserveData(24));
    ARROW_RETURN_NOT_OK(positions->Reserve(6));

    const std::array<std::string_view, 6> analyzed_terms{
        "red", "fox", "jumps", "red", "quick", "fox"};
    const std::array<uint32_t, 6> analyzed_positions{0, 1, 2, 0, 1, 2};
    for (int row = 0; row < 4; ++row) {
        if (row == 2) {
            ARROW_RETURN_NOT_OK(rows.AppendNull());
            continue;
        }
        ARROW_RETURN_NOT_OK(rows.Append());
        if (row == 3)
            continue;  // Valid empty text produces no tokens.
        for (int i = row * 3; i < row * 3 + 3; ++i) {
            ARROW_RETURN_NOT_OK(tokens->Append());
            ARROW_RETURN_NOT_OK(terms->Append(analyzed_terms[i]));
            ARROW_RETURN_NOT_OK(positions->Append(analyzed_positions[i]));
        }
    }

    return rows.Finish();
}

avocet::Result<std::shared_ptr<avocet::Index<avocet::Utf8>>>
BuildTextIndex(const arrow::Array& batch,
               avocet::Properties build_options,
               const avocet::ComponentWriter& writer,
               milvus::OpContext* context) {
    auto builder = avocet::InvertedIndexBuilder<avocet::Utf8>::Create(
        {.row_count = 4,
         .with_positions = true,
         .options = std::move(build_options)});
    if (!builder)
        return folly::makeUnexpected(std::move(builder).error());
    auto added = builder->AddRows(batch, context);
    if (!added)
        return folly::makeUnexpected(std::move(added).error());
    auto built = std::move(*builder).Finish(context);
    if (!built)
        return folly::makeUnexpected(std::move(built).error());
    auto written = built->WriteComponents(writer, context);
    if (!written)
        return folly::makeUnexpected(std::move(written).error());
    return std::move(*built).IntoIndex(context);
}
```

For each component, `writer` opens an unpublished entry, calls its producer
once, closes the entry and records its length and checksum. Publish the index
only after all components succeed. On failure, discard incomplete entries.
This helper returns on failure. To retry a write without rebuilding,
keep `built` alive and retry `WriteComponents` with fresh outputs.
`AnalyzeRows` reports Arrow construction errors through `arrow::Result`.
Pass its successful value to `BuildTextIndex`, which returns an `avocet::Result`.

For larger inputs, append each token to the Arrow builders as the analyzer
produces it. Call `AddRows` once per batch. Row IDs continue across batches.
For spilled input, read one Arrow IPC record batch at a time and pass
`*batch->column(0)` to `AddRows`. Slices keep their existing offsets.

## Compare a term query with a phrase query

Create one searcher for the request and run the two queries in sequence. The
analyzer gives `red` and `fox` consecutive query positions. With zero slop,
they must also be consecutive in the document.

```cpp
avocet::Result<std::array<uint64_t, 2>>
QueryText(const avocet::Index<avocet::Utf8>& index,
          const avocet::SearchConfig& config,
          milvus::OpContext* context) {
    auto searcher = index.CreateSearcher(context, config);
    if (!searcher)
        return folly::makeUnexpected(std::move(searcher).error());
    const std::array<std::string_view, 1> text_terms{"red"};
    const std::array<std::string_view, 2> phrase_terms{"red", "fox"};
    const std::array<uint32_t, 2> query_positions{0, 1};
    std::array<uint64_t, 1> text_hits{};
    std::array<uint64_t, 1> phrase_hits{};

    auto matched = searcher->Search(
        avocet::Match{text_terms, 1}, avocet::BitmapCollector{{text_hits, 4}});
    if (!matched)
        return folly::makeUnexpected(std::move(matched).error());
    auto phrase = searcher->Search(
        avocet::Phrase{phrase_terms, query_positions, 0},
        avocet::BitmapCollector{{phrase_hits, 4}});
    if (!phrase)
        return folly::makeUnexpected(std::move(phrase).error());
    return std::array{text_hits[0], phrase_hits[0]};
}
```

Read each word from the least significant bit, which corresponds to row 0.

| Predicate | Expected low four bits | Matching rows |
| --- | --- | --- |
| `TEXT_MATCH` for `red` | `0b0011` | 0 and 1 |
| `PHRASE_MATCH` for `red fox`, slop 0 | `0b0001` | 0 |

Row 1 contains both terms, but `quick` occupies the position between them.
A term query can use postings alone. The phrase query needs the positions
saved by `BuildTextIndex`.

This example queries the value returned by `IntoIndex`. See
[persistent loading](api.md#inspect-and-open-a-saved-index) for the status
of the separate reopen path.
