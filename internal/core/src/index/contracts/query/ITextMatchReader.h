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
#include <string_view>

#include "common/Types.h"

// Tokenized full-text queries, exposed as a pure mixin. Text readers compose an
// engine snapshot rather than inheriting an inverted-index implementation.
// Builder/Loader handle sealed construction; growing input and publication use
// IAppendable<TextBatch> and IGrowingIndex separately.

namespace milvus::index {

class ITextMatchReader {
 public:
    virtual ~ITextMatchReader() = default;

    // 1 = hit; output has Count() bits in the reader's coordinate domain.
    virtual TargetBitmap
    MatchQuery(std::string_view query, uint32_t min_should_match) const = 0;

    virtual TargetBitmap
    PhraseMatchQuery(std::string_view query, uint32_t slop) const = 0;

    // Extended phrase match with prefix-last expansion.
    // prefix_last=true expands only the last analyzed token to indexed terms
    // beginning with it. max_expansions caps the per-token prefix expansion
    // (0 = no cap).
    virtual TargetBitmap
    PhraseMatchQueryExt(std::string_view query,
                        uint32_t slop,
                        bool prefix_last,
                        uint32_t max_expansions) const = 0;

    virtual TargetBitmap
    FuzzyMatchQuery(std::string_view query,
                    uint32_t max_edit_distance) const = 0;

    // Extended fuzzy match with prefix protection and AUTO distance.
    // max_edit_distance: literal distance in [0, 2], or -1 to mean "AUTO"
    // (distance chosen by analyzed token length: 0-2->0, 3-5->1, 6+->2).
    // prefix_length protects the first N Unicode code points of each analyzed
    // token from edits. max_expansions caps per-token dictionary expansion
    // (0 = no cap).
    virtual TargetBitmap
    FuzzyMatchQueryExt(std::string_view query,
                       int64_t max_edit_distance,
                       uint32_t prefix_length,
                       uint32_t max_expansions) const = 0;
};

}  // namespace milvus::index
