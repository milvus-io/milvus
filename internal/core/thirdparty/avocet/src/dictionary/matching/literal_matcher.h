// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <vector>
#include <memory_resource>
#include "avocet/pattern.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Borrows a fixed Suffix/Contains literal, context and resource for its lifetime.
class LiteralMatcher {
 public:
    LiteralMatcher(
        Pattern pattern,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    LiteralMatcher(const LiteralMatcher&) = delete;
    LiteralMatcher&
    operator=(const LiteralMatcher&) = delete;
    LiteralMatcher(LiteralMatcher&&) noexcept = default;
    bool
    Matches(std::string_view key) const;

 private:
    Pattern pattern_;
    milvus::OpContext* context_;
    std::pmr::vector<size_t> prefix_;
};
}  // namespace avocet::detail
