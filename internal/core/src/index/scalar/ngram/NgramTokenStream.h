// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <optional>
#include <string_view>

namespace milvus {
struct OpContext;
}
namespace milvus::index {
/** @brief Enumerate UTF-8 grams without copying input or allocating a token table.
 * Borrows immutable text and context for its lifetime. Construction validates the
 * entire UTF-8 input; invalid text/bounds violate the internal caller contract.
 * Next returns slices ordered by starting character, then increasing gram length.
 * NUL, whitespace and punctuation are ordinary characters; no normalization.
 * Uses constant scratch and O(input characters + emitted grams) work.
 */
class NgramTokenStream {
 public:
    NgramTokenStream(std::string_view text,
                     size_t min_gram,
                     size_t max_gram,
                     const milvus::OpContext* context);
    size_t
    CharCount() const noexcept {
        return char_count_;
    }
    std::optional<std::string_view>
    Next();

 private:
    void
    CheckCancelled() const;
    std::string_view text_;
    const size_t min_gram_, max_gram_;
    const milvus::OpContext* const context_;
    size_t char_count_{0};
    size_t begin_{0}, min_end_{0}, end_{0}, length_{0};
};
}  // namespace milvus::index
