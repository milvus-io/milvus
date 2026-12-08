// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/conjunction_bitmap.h"
#include "base/context.h"
#include <algorithm>

namespace avocet::detail {
void
ConjunctionBitmap::Clear(size_t begin, size_t end) {
    while (begin < end) {
        CheckCancelled(context_);
        const auto count = std::min(size_t{4096}, end - begin);
        std::fill_n(output_.begin() + begin, count, 0);
        begin += count;
    }
}

void
ConjunctionBitmap::FlushWord() {
    if (word_ == SIZE_MAX)
        return;
    if (first_)
        output_[word_] |= mask_;
    else {
        Clear(written_, word_);
        output_[word_] &= mask_;
    }
    written_ = word_ + 1;
}

void
ConjunctionBitmap::FinishClause() {
    FlushWord();
    if (!first_)
        Clear(written_, output_.size());

    first_ = false;
    word_ = SIZE_MAX;
    written_ = 0;
    mask_ = 0;
}

void
ConjunctionBitmap::Collect(size_t clause, std::span<const uint32_t> documents) {
    CheckCancelled(context_);
    if (!clause_ || *clause_ != clause) {
        if (clause_)
            FinishClause();
        clause_ = clause;
    }

    // Independent accumulators avoid a long per-document OR dependency chain.
    size_t at = 0;
    while (at < documents.size()) {
        const size_t word = documents[at] / 64;
        uint64_t a = 0, b = 0, c = 0, d = 0;
        while (at + 4 <= documents.size() && documents[at + 3] / 64 == word) {
            a |= uint64_t{1} << (documents[at] % 64);
            b |= uint64_t{1} << (documents[at + 1] % 64);
            c |= uint64_t{1} << (documents[at + 2] % 64);
            d |= uint64_t{1} << (documents[at + 3] % 64);
            at += 4;
        }
        while (at < documents.size() && documents[at] / 64 == word)
            a |= uint64_t{1} << (documents[at++] % 64);

        if (word != word_) {
            FlushWord();
            word_ = word;
            mask_ = 0;
        }
        mask_ |= a | b | c | d;
    }
}

void
ConjunctionBitmap::Finish() {
    CheckCancelled(context_);
    if (clause_) {
        FinishClause();
        clause_.reset();
    }
}
}  // namespace avocet::detail
