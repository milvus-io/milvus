// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/matching/literal_matcher.h"
#include "base/context.h"

namespace avocet::detail {
namespace {
void
CheckWork(size_t& work, milvus::OpContext* context) {
    if ((work++ & 4095) == 0)
        CheckCancelled(context);
}
}  // namespace

LiteralMatcher::LiteralMatcher(Pattern pattern,
                               milvus::OpContext* context,
                               std::pmr::memory_resource* memory)
    : pattern_(pattern), context_(context), prefix_(memory) {
    CheckCancelled(context_);
    if (pattern.kind == PatternKind::Suffix)
        return;
    if (pattern.kind != PatternKind::Contains)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet literal filter kind is invalid");

    const auto literal = pattern.value;
    if (literal.empty())
        return;

    prefix_.reserve(literal.size());
    CheckCancelled(context_);
    prefix_.push_back(0);
    size_t work = 0;
    for (size_t i = 1; i < literal.size(); ++i) {
        CheckWork(work, context_);
        size_t matched = prefix_.back();
        while (matched && literal[i] != literal[matched]) {
            CheckWork(work, context_);
            matched = prefix_[matched - 1];
        }
        if (literal[i] == literal[matched])
            ++matched;
        prefix_.push_back(matched);
    }

    CheckCancelled(context_);
}

bool
LiteralMatcher::Matches(std::string_view key) const {
    CheckCancelled(context_);
    const auto literal = pattern_.value;
    if (pattern_.kind == PatternKind::Suffix)
        return key.ends_with(literal);
    if (literal.empty())
        return true;
    if (key.size() < literal.size())
        return false;

    size_t matched = 0, work = 0;
    for (const char byte : key) {
        CheckWork(work, context_);
        while (matched && byte != literal[matched]) {
            CheckWork(work, context_);
            matched = prefix_[matched - 1];
        }
        if (byte == literal[matched] && ++matched == literal.size())
            return true;
    }
    return false;
}
}  // namespace avocet::detail
