# Example: a Milvus text-index adapter

This is an integration example for a future production backend, not a runnable
Milvus adapter in this framework increment. Registration and facade dispatch
exist today; text indexing, persistent inspection and loading do not. The C++
functions below illustrate the public API and take host-owned resources as
arguments. See [API contracts](api.md) for ownership and error rules.

## Input and ownership

Assume an analyzer that emits these lowercase tokens and positions:

| Row ID | Host value | Tokens | Positions |
| --- | --- | --- | --- |
| 0 | `red fox jumps` | `red`, `fox`, `jumps` | 0, 1, 2 |
| 1 | `red quick fox` | `red`, `quick`, `fox` | 0, 1, 2 |
| 2 | NULL | none | none |
| 3 | empty string | none | none |

Milvus runs the field analyzer for both indexed text and query text. Avocet
receives already-analyzed tokens; it does not tokenize or normalize them. Use
actual analyzer positions rather than renumbering surviving tokens, because
removed tokens may leave gaps relevant to phrase matching.

All four rows occupy bitmap coordinates. Milvus separately retains validity
`[true, true, false, true]`; Avocet cannot distinguish NULL from empty text using
postings alone. Milvus applies its expression validity rules, including when
combining or negating predicates; it must not infer validity from a hit bitmap.

## Build and write

The application first registers a backend for `Utf8`. `build_options` below
contains the backend ID in `inverted_backend` and the other options supplied
by the host.

```cpp
#include <arrow/api.h>
#include <array>
#include <vector>
#include <memory>
#include <string_view>
#include <utility>
#include "avocet/inverted_index.h"

arrow::Result<std::shared_ptr<avocet::InvertedIndex<avocet::Utf8>>>
BuildTextIndex(const avocet::Properties& build_options,
               const avocet::inverted::ComponentWriter& writer,
               milvus::OpContext* context) {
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
    ARROW_ASSIGN_OR_RAISE(auto batch, rows.Finish());
    avocet::inverted::BuildSpec spec{.row_count = 4, .with_positions = true};
    avocet::InvertedIndexBuilder<avocet::Utf8> builder(spec, build_options);
    builder.AddRows(*batch, context);
    auto result = std::move(builder).Finish(context);
    result.WriteComponents(writer, context);
    return std::move(result).IntoIndex(context);
}
```

The Milvus adapter implements `writer`: for each component it creates an
unpublished entry, invokes the producer, closes the entry and records integrity
metadata. It publishes only after the complete operation succeeds. If any step
fails, it discards incomplete output. A write failure leaves `result` reusable;
a backend failure during `Finish` or `IntoIndex` requires rebuilding the consumed
object. This example propagates failure so the host can clean up its outputs.

`AddRows` assigns consecutive row IDs across batches, including null and empty
rows. Sliced Arrow arrays are also accepted; offsets need not be rebased.
A production adapter can append each borrowed analyzer token directly to the
Arrow builders before advancing the token stream. This copies token bytes into
owned batch storage, without an intermediate vector of owned strings. Preserve
actual analyzer positions and existing token filtering rules. Arrow construction
errors return through `arrow::Result`; Avocet exceptions propagate unchanged.

For input spill, write this array as a column in Arrow IPC RecordBatches. Read
one batch at a time and pass `*batch->column(0)` to the same `AddRows` method.
No conversion through FieldData or custom flattened batch is required.

## Load

Milvus resolves its container metadata into component streams and ranges,
including positions, and passes complete load options. It keeps file naming,
container layout and publication outside Avocet.

```cpp
std::shared_ptr<avocet::InvertedIndex<avocet::Utf8>>
LoadTextIndex(avocet::inverted::ComponentSource source,
              const avocet::inverted::LoadConfig& config,
              milvus::OpContext* context) {
    return avocet::OpenInvertedIndex<avocet::Utf8>(
        std::move(source), config, context);
}
```

An asynchronous adapter can await `OpenInvertedIndexAsync<Utf8>` instead. The
source is owned by the operation; its context must outlive completion. These
open paths are placeholders until persistent inspection and a backend arrive.

## Text and phrase queries

Here the query analyzer produces `red` for `TEXT_MATCH` and `red`, `fox` with
positions 0, 1 for `PHRASE_MATCH`. A new view receives the complete search options
for the request. Each output word has four meaningful row bits.

```cpp
std::array<uint64_t, 2>
QueryText(const std::shared_ptr<avocet::InvertedIndex<avocet::Utf8>>& index,
          const avocet::Properties& search_options,
          milvus::OpContext* context) {
    auto view = index->CreateView(context, search_options);
    const std::array<std::string_view, 1> text_terms{"red"};
    const std::array<std::string_view, 2> phrase_terms{"red", "fox"};
    const std::array<uint32_t, 2> query_positions{0, 1};
    std::array<uint64_t, 1> text_hits{};
    std::array<uint64_t, 1> phrase_hits{};
    view.Execute(avocet::inverted::Match{text_terms, 1}, {text_hits, 4});
    view.Execute(avocet::inverted::Phrase{phrase_terms, query_positions, 0},
                 {phrase_hits, 4});
    return {text_hits[0], phrase_hits[0]};
}
```

Expected results with a conforming text backend are `0b0011` (rows 0 and 1)
for text matching and `0b0001` (row 0) for the zero-slop phrase. `TEXT_MATCH`
does not need positions; the multi-token phrase does. These are expected
semantics, not runtime results from the current framework.

The view retains its index even if the host releases its external index handle.
Keep the request context alive through view destruction. Entry cancellation
checks do not replace backend checks during query evaluation or remote reads.
