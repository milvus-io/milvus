// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/phrase_matcher.h"
#include <unordered_map>

namespace avocet::detail {
PhraseMatcher::PhraseMatcher(std::span<const std::string_view> terms,
                             std::span<const uint32_t> offsets,
                             uint32_t slop,
                             milvus::OpContext* context,
                             std::pmr::memory_resource* memory)
    : slop_(slop),
      clauses_(memory),
      current_(memory),
      minimum_occurrences_(memory) {
    CheckCancelled(context);
    if (terms.size() != offsets.size())
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet phrase terms and offsets differ in length");

    clauses_.reserve(terms.size());
    uint32_t maximum = 0;
    for (size_t i = 0; i < terms.size(); ++i) {
        if (i % 1024 == 0)
            CheckCancelled(context);
        clauses_.push_back({i, SIZE_MAX, 0});
        maximum = std::max(maximum, offsets[i]);
    }

    size_t comparisons = 0;
    std::sort(clauses_.begin(),
              clauses_.end(),
              [&](const Clause& a, const Clause& b) {
                  if (++comparisons % 4096 == 0)
                      CheckCancelled(context);
                  return offsets[a.input] != offsets[b.input]
                             ? offsets[a.input] < offsets[b.input]
                             : a.input < b.input;
              });

    // At most one predecessor relation needs no temporary hash table.
    if (clauses_.size() <= 2) {
        for (auto& clause : clauses_)
            clause.shift = maximum - offsets[clause.input];
        if (clauses_.size() == 2 && terms[0] == terms[1]) {
            clauses_[1].predecessor = 0;
            minimum_occurrences_.assign(2, 2);
        }
        current_.resize(terms.size());
        CheckCancelled(context);
        return;
    }

    std::pmr::unordered_map<std::string_view, size_t> previous(memory);
    previous.reserve(terms.size());
    for (size_t i = 0; i < clauses_.size(); ++i) {
        if (i % 1024 == 0)
            CheckCancelled(context);
        auto& clause = clauses_[i];
        clause.shift = maximum - offsets[clause.input];
        const auto [it, inserted] =
            previous.try_emplace(terms[clause.input], i);
        if (!inserted) {
            clause.predecessor = it->second;
            it->second = i;
            if (minimum_occurrences_.empty())
                minimum_occurrences_.resize(terms.size(), 1);
            minimum_occurrences_[clause.input] =
                minimum_occurrences_[clauses_[clause.predecessor].input] + 1;
        }
    }

    if (!minimum_occurrences_.empty()) {
        size_t visited = 0;

        // Each predecessor chain is traversed once, even for a query of one repeated term.
        for (const auto& [term, last] : previous) {
            const auto count = minimum_occurrences_[clauses_[last].input];
            for (size_t i = last; i != SIZE_MAX; i = clauses_[i].predecessor) {
                if (visited++ % 1024 == 0)
                    CheckCancelled(context);
                minimum_occurrences_[clauses_[i].input] = count;
            }
        }
    }

    current_.resize(terms.size());
    CheckCancelled(context);
}
}  // namespace avocet::detail
