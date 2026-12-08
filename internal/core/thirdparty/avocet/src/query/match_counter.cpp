// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/match_counter.h"
#include "base/context.h"
#include <algorithm>
#include <limits>

namespace avocet::detail {
namespace {
template <class T>
std::pmr::vector<T>
Allocate(size_t documents,
         milvus::OpContext* context,
         std::pmr::memory_resource* memory) {
    std::pmr::vector<T> counts(memory);
    counts.reserve(documents);
    for (size_t i = 0; i < documents;) {
        CheckCancelled(context);
        const auto size = std::min(size_t{4096}, documents - i);
        counts.resize(i + size);
        i += size;
    }
    CheckCancelled(context);
    return counts;
}
}  // namespace

void
MatchCounter::Collect(std::span<const uint32_t> documents,
                      uint32_t weight,
                      std::span<uint64_t> bitmap) noexcept {
    if (!weight)
        return;

    if (auto* packed = std::get_if<std::pmr::vector<uint64_t>>(&counts_)) {
        for (size_t i = 0; i < documents.size();) {
            const auto word_index = documents[i] / 64;
            uint64_t mask = 0;
            do {
                mask |= uint64_t{1} << (documents[i++] % 64);
            } while (i < documents.size() && documents[i] / 64 == word_index);

            auto* const word = packed->data() + word_index * 2;
            auto& seen = word[0];
            auto& reached = word[1];
            const auto matched = (weight >= 2 ? mask : mask & seen) & ~reached;
            seen |= mask;
            reached |= matched;
            bitmap[word_index] |= matched;
        }
    } else {
        for (const auto doc : documents)
            if (Add(doc, weight))
                bitmap[doc / 64] |= uint64_t{1} << (doc % 64);
    }
}

MatchCounter::MatchCounter(size_t documents,
                           uint32_t minimum,
                           milvus::OpContext* context,
                           std::pmr::memory_resource* memory)
    : minimum_(minimum) {
    CheckCancelled(context);
    if (minimum < 2 || uint64_t(documents) > (uint64_t{1} << 32))
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet Match counter domain is invalid");

    if (minimum == 2)
        counts_.emplace<std::pmr::vector<uint64_t>>(Allocate<uint64_t>(
            (documents / 64 + (documents % 64 != 0)) * 2, context, memory));
    else if (minimum <= std::numeric_limits<uint8_t>::max())
        counts_.emplace<std::pmr::vector<uint8_t>>(
            Allocate<uint8_t>(documents, context, memory));
    else if (minimum <= std::numeric_limits<uint16_t>::max())
        counts_.emplace<std::pmr::vector<uint16_t>>(
            Allocate<uint16_t>(documents, context, memory));
    else
        counts_.emplace<std::pmr::vector<uint32_t>>(
            Allocate<uint32_t>(documents, context, memory));
}
}  // namespace avocet::detail
