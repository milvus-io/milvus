// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "common/Types.h"

// Tokenized full-text queries, exposed as a pure mixin. Text readers compose an
// engine snapshot rather than inheriting an inverted-index implementation.
// Builder/Loader handle sealed construction; growing input and publication use
// IAppendable<TextBatch> and IGrowingIndex separately.

namespace milvus::index {

enum class TextQueryKind { Match, Phrase, Fuzzy };

// Row or element coordinates. By default, match the full visible prefix.
// A mask selects slots at start + i, or offsets[i] when provided. Offsets can
// repeat and arrive in any order. Both views are borrowed, and an empty one
// counts as not provided.
struct TextMatchInput {
    int64_t covered;
    int64_t visible;
    int64_t start = 0;
    std::span<const int32_t> offsets{};
    TargetBitmapView mask{};
};

struct TextMatchResult {
    TargetBitmap hits;
    TargetBitmap valid;
};

// One tokenized query on the snapshot of the reader that prepared it. It keeps
// its place in the posting lists, so use it on one thread at a time.
class ITextMatchQuery {
 public:
    virtual ~ITextMatchQuery() = default;

    // Without a selection, return all visible bits. A selection returns one bit
    // per slot in input order, or nullopt if only the full result is available.
    // Masked slots are (false, true). Evaluated rows in [covered, visible)
    // are UNKNOWN (false, false).
    virtual std::optional<TextMatchResult>
    Match(const TextMatchInput& input) = 0;
};

class ITextMatchReader {
 public:
    virtual ~ITextMatchReader() = default;

    // The parameter is the minimum should match, the phrase slop or the maximum
    // edit distance. The query can outlive the reader.
    virtual std::unique_ptr<ITextMatchQuery>
    Prepare(TextQueryKind kind,
            std::string_view text,
            uint32_t parameter) const = 0;
};

}  // namespace milvus::index
